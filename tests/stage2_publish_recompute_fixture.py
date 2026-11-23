"""부모가 별도로 승인한 native 시험의 fixture 수명과 프로필을 관리한다."""

import os
from types import SimpleNamespace
from uuid import uuid4

from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.pq import TransactionStatus

from ingest.pg_load import load_silver_rows
from ingest.pg_publish import _INSERT_ORDER, publish_fixture_candidate
from ingest.publish_candidate import _dbt, build_publish_candidate
from stage2_publish_fixture import (
    _OWNER_MARK, _PG_OPTIONS, _RELATIONS, _SCHEMA_IDENTITY, PublishFixture,
)

_SOURCE = "current_d"
_PRIOR = "session_index_previous"


class RecomputeFixture(PublishFixture):
    """같은 호출에서 생성한 스키마 및 예정한 관계만 추적한다."""

    def __init__(self, connection, profiles_dir):
        super().__init__(connection)
        self.profiles_dir = profiles_dir
        self.runs = {}
        self.target = None

        # connect_fixture가 같은 설정과 역할의 접속을 확인한 뒤 기존 프로필 형식을 쓴다.
        settings = conninfo_to_dict(os.environ["ELP_STAGE2_PG_CONNINFO"])
        self.dbt_env = {
            "LANG": "C.UTF-8",
            "TMPDIR": str(profiles_dir),
            "PGOPTIONS": _PG_OPTIONS,
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DO_NOT_TRACK": "1",
            "DBT_STAGE2_PROFILE": "stage2_fixture",
            "DBT_STAGE2_FIXTURE_PORT": settings.get("port", "5432"),
            "DBT_STAGE2_FIXTURE_SSLMODE": settings.get("sslmode", "prefer"),
            "DBT_ENV_SECRET_STAGE2_HOST": settings["host"],
            "DBT_ENV_SECRET_STAGE2_DB": settings["dbname"],
            "DBT_ENV_SECRET_STAGE2_ROLE": settings["user"],
            "DBT_ENV_SECRET_STAGE2_PASSWORD": settings["password"],
        }
        (profiles_dir / "profiles.yml").write_text(
            """stage2_fixture:
  target: fixture
  outputs:
    fixture:
      type: postgres
      host: "{{ env_var('DBT_ENV_SECRET_STAGE2_HOST') }}"
      dbname: "{{ env_var('DBT_ENV_SECRET_STAGE2_DB') }}"
      user: "{{ env_var('DBT_ENV_SECRET_STAGE2_ROLE') }}"
      password: "{{ env_var('DBT_ENV_SECRET_STAGE2_PASSWORD') }}"
      port: "{{ env_var('DBT_STAGE2_FIXTURE_PORT') | int }}"
      sslmode: "{{ env_var('DBT_STAGE2_FIXTURE_SSLMODE') }}"
      schema: "{{ env_var('DBT_STAGE2_FIXTURE_SCHEMA') }}"
      threads: 1
      connect_timeout: 5
      retries: 0
""",
            encoding="utf-8",
        )
        with connection.transaction():
            # psycopg가 날짜를 읽을 수 있도록 이 시험 연결의 표시 형식만 지정한다.
            connection.execute("SET DateStyle TO ISO, YMD")

    def _expect(self, schema, tables, kind="r"):
        self._expected_relations[schema].update(dict.fromkeys(tables, kind))

    def _load_day(self, schema, rows):
        self._expect(schema, (_SOURCE,))
        with self.connection.transaction():
            assert load_silver_rows(self.connection, rows, schema=schema, table=_SOURCE) == len(rows)

    def prepare_empty_target(self, day, end, rows):
        """기존 입력 경로로 첫날 결과를 구하고 같은 형식의 빈 게시본을 만든다."""
        baseline = self._create_schema("baseline")
        self._load_day(baseline, rows)
        self._expect(baseline, (_PRIOR,))
        with self.connection.transaction():
            self.connection.execute(sql.SQL("""
                CREATE TABLE {} (
                    session_key TEXT, session_start_date DATE, first_event_ts TIMESTAMPTZ,
                    last_event_ts TIMESTAMPTZ, last_event_date DATE, status TEXT
                )
            """).format(sql.Identifier(baseline, _PRIOR)))

        scope = SimpleNamespace(
            work_schema=baseline, context_table=_SOURCE, processed_date=day, range_end_date=end,
        )
        self._expect(baseline, _INSERT_ORDER)
        _dbt("run", scope, baseline, uuid4().hex, self.profiles_dir, self.dbt_env)
        self.target = self._create_schema("target")
        self._expect(self.target, _INSERT_ORDER)
        with self.connection.transaction():
            for table in _INSERT_ORDER:
                self.connection.execute(sql.SQL("CREATE TABLE {} AS SELECT * FROM {} WITH NO DATA")
                                        .format(sql.Identifier(self.target, table),
                                                sql.Identifier(baseline, table)))
        return baseline

    def build(self, label, day, end, rows):
        """현재 D를 적재하고 A의 범위와 B의 전체 합성 검사를 순서대로 실행한다."""
        from ingest.publish_scope import prepare_publish_scope

        work = self._create_schema(f"{label}.work")
        candidate = self._create_schema(f"{label}.candidate")
        composite = self._create_schema(f"{label}.composite")
        previous = self._create_schema(f"{label}.previous")
        self._load_day(work, rows)
        scope = prepare_publish_scope(
            self.connection, target_schema=self.target, work_schema=work, source_table=_SOURCE,
            processed_date=day, range_end_date=end, created_schemas=self.created_schemas,
        )
        self._expect(work, (
            _PRIOR, scope.context_table, scope.replace_keys_table, scope.affected_products_table,
            scope.affected_dates_table, scope.affected_sessions_table,
            scope.date_sessions_table, scope.context_users_table, scope.context_sessions_table,
        ))
        self._expect(work, _INSERT_ORDER)
        self._expect(candidate, ("replace_keys", *_INSERT_ORDER))
        self._expect(composite, _INSERT_ORDER, "v")
        build_publish_candidate(
            self.connection, scope, target_schema=self.target, candidate_schema=candidate,
            composite_schema=composite, created_schemas=self.created_schemas,
            run_id=uuid4().hex, profiles_dir=self.profiles_dir, dbt_env=self.dbt_env,
        )
        return scope, candidate, composite, previous

    def publish_run(self, label, candidate, previous):
        """전체 합성 검사를 마친 후보를 기존 커널로 게시하고 HOLD를 보존한다."""
        result = self.publish(publish_fixture_candidate, candidate, self.target, previous)
        self.runs[label] = result
        assert result["status"] == "published"
        assert "post_commit_error_type" not in result

    def rows(self, schema, table, columns="*"):
        """고정 fixture 열을 조회해 다중집합으로 대조한다."""
        with self.connection.transaction():
            return self.connection.execute(sql.SQL("SELECT {} FROM {}").format(
                sql.SQL(columns), sql.Identifier(schema, table),
            )).fetchall()

    def snapshot(self, schema):
        """모델 14개의 모든 열과 행의 다중집합을 고정 형식으로 읽는다."""
        with self.connection.transaction():
            return {
                table: self.connection.execute(sql.SQL("""
                    SELECT pg_catalog.to_jsonb(r)::text AS row_text FROM {} AS r
                    ORDER BY (pg_catalog.to_jsonb(r)::text) COLLATE pg_catalog."C"
                """).format(sql.Identifier(schema, table))).fetchall()
                for table in _INSERT_ORDER
            }

    def cleanup(self):
        """OID·소유자·표식과 관계 집합이 확인된 경우에만 정확한 이름을 RESTRICT로 지운다."""
        connection = self.connection
        if not self.can_cleanup or connection.info.transaction_status != TransactionStatus.IDLE:
            raise RuntimeError("fixture 정리 상태가 확인되지 않았습니다")
        with connection.transaction():
            for schema, oid in self.created_schemas.items():
                identity = connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone()
                if identity != (oid, connection.info.user, _OWNER_MARK):
                    raise RuntimeError("정리할 fixture 스키마의 식별자가 일치하지 않습니다")
                relations = connection.execute(_RELATIONS, (oid,)).fetchall()
                if any(owner != connection.info.user for _, _, owner in relations):
                    raise RuntimeError("정리할 fixture 관계의 소유자가 일치하지 않습니다")
                # 인덱스는 그 테이블의 RESTRICT 삭제에 종속되어 함께 제거된다.
                if {name: kind for name, kind, _ in relations if kind != "i"} != self._expected_relations[schema]:
                    raise RuntimeError("정리할 fixture 관계 집합이 일치하지 않습니다")
                # 새 키 helper는 소속 인덱스까지 정확히 확인한 뒤에만 표와 함께 정리한다.
                from ingest.publish_scope import _KEY_HELPERS
                if _KEY_HELPERS.keys() & self._expected_relations[schema].keys():
                    from ingest.registered_candidate import _work_index_oids
                    from ingest.stage2_day_run import _relations
                    expected = dict(self._expected_relations[schema])
                    expected.update((index, "i") for index, _ in _KEY_HELPERS.values())
                    expected["replace_keys_pkey"] = "i"
                    if {name: kind for name, kind, _ in relations} != expected:
                        raise RuntimeError("정리할 fixture 키 인덱스 집합이 일치하지 않습니다")
                    with connection.cursor() as cursor:
                        _work_index_oids(cursor, _relations(cursor, oid), connection.info.user)
            # 합성 뷰가 게시본과 후보를 참조하므로 먼저 지운다.
            for kind, object_type in (("v", "VIEW"), ("r", "TABLE")):
                for schema, expected in self._expected_relations.items():
                    for name in reversed(tuple(expected)):
                        if expected[name] == kind:
                            connection.execute(sql.SQL("DROP {} {} RESTRICT").format(
                                sql.SQL(object_type), sql.Identifier(schema, name),
                            ))
            for schema in self.created_schemas:
                connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(schema)))
        with connection.transaction():
            for schema in self.created_schemas:
                if connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone() is not None:
                    raise RuntimeError("정리한 fixture 스키마가 남아 있습니다")

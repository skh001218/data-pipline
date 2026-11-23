"""세 등록 역할을 사용하는 단일 합성 게시 시험의 객체 수명을 관리한다."""

from types import SimpleNamespace
from uuid import uuid4

from psycopg import sql
from psycopg.pq import TransactionStatus

from ingest.pg_first_publish import _REGISTRY, _TABLES_BY_ROLE, publish_first_candidate
from ingest.pg_publish import _INSERT_ORDER, _SCHEMA_NAME
from ingest.publish_candidate import _dbt
from ingest.registered_candidate import (
    _work_names, build_registered_candidate, prepare_registered_scope, publish_tested_candidate,
)
from stage2_publish_fixture import _OWNER_MARK, _SCHEMA_IDENTITY, connect_fixture
from stage2_publish_recompute_fixture import _PRIOR, _SOURCE, RecomputeFixture


class GateFailure(RuntimeError):
    """합성 게시본의 dbt 검사 호출에 주입하는 오류다."""


class IncrementalFixture(RecomputeFixture):
    """직접 생성이 확인된 t2 객체의 이름, OID와 종류를 추적한다."""

    def __init__(self, connection, tmp_path, receipt):
        super().__init__(connection, tmp_path)
        self.receipt = receipt
        self.targets = {role: self.new_name(role) for role in _TABLES_BY_ROLE}
        self.relations = {}

    def new_name(self, role):
        schema = f"t2_{uuid4().hex}"
        self.attempted_schemas[schema] = role
        return schema

    def _create_schema(self, role):
        schema = super()._create_schema(role)
        self.relations[schema] = {}
        return schema

    def _catalog(self, schema, oid):
        connection = self.connection
        assert _SCHEMA_NAME.fullmatch(schema)
        assert connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone() == (
            oid, connection.info.user, _OWNER_MARK,
        )
        rows = connection.execute(
            """
            SELECT relname, oid, relkind, pg_catalog.pg_get_userbyid(relowner)
            FROM pg_catalog.pg_class WHERE relnamespace = %s::oid
            """,
            (oid,),
        ).fetchall()
        assert all(owner == connection.info.user for _, _, _, owner in rows)
        return {name: (rel_oid, kind) for name, rel_oid, kind, _ in rows}

    def _capture(self, schema, oid, expected, relation_oids=None):
        with self.connection.transaction():
            actual = self._catalog(schema, oid)
        assert {name: kind for name, (_, kind) in actual.items()} == expected
        if relation_oids is not None:
            assert {name: rel_oid for name, (rel_oid, kind) in actual.items() if kind != "i"} == relation_oids
        self.relations[schema] = actual

    def _load_day(self, schema, rows):
        self.can_cleanup = False
        super()._load_day(schema, rows)
        self._capture(schema, self.created_schemas[schema], {_SOURCE: "r"})
        self.can_cleanup = True

    def baseline(self, first_day, end, rows):
        work = self._create_schema("첫날 모델")
        candidate = self._create_schema("첫날 후보")
        self._load_day(work, rows)
        self.can_cleanup = False
        with self.connection.transaction():
            self.connection.execute(sql.SQL("""
                CREATE TABLE {} (
                    session_key TEXT, session_start_date DATE, first_event_ts TIMESTAMPTZ,
                    last_event_ts TIMESTAMPTZ, last_event_date DATE, status TEXT
                )
            """).format(sql.Identifier(work, _PRIOR)))
        scope = SimpleNamespace(
            work_schema=work, context_table=_SOURCE, processed_date=first_day, range_end_date=end,
        )
        run_id = uuid4().hex
        _dbt("run", scope, work, run_id, self.profiles_dir, self.dbt_env)
        self._capture(work, self.created_schemas[work], dict.fromkeys((_SOURCE, _PRIOR, *_INSERT_ORDER), "r"))
        with self.connection.transaction():
            for table in _INSERT_ORDER:
                self.connection.execute(sql.SQL("CREATE TABLE {} AS SELECT * FROM ONLY {}").format(
                    sql.Identifier(candidate, table), sql.Identifier(work, table),
                ))
        self._capture(candidate, self.created_schemas[candidate], dict.fromkeys(_INSERT_ORDER, "r"))
        _dbt("test", scope, candidate, run_id, self.profiles_dir, self.dbt_env)
        before = self.snapshot(candidate)
        result = publish_first_candidate(
            self.connection, candidate_schema=candidate, created_schemas=self.created_schemas,
            expected_owner=self.connection.info.user, run_id=run_id, target_aliases=self.targets,
        )
        self.receipt["첫 게시"] = result
        assert result["status"] == "published" and "post_commit_error_type" not in result
        assert result["target_schema_oids"].keys() == set(self.targets.values())
        assert result["target_relation_oids"].keys() == result["target_schema_oids"].keys()
        for role, schema in self.targets.items():
            expected = dict.fromkeys(_TABLES_BY_ROLE[role], "r")
            if role == "ops":
                expected.update({_REGISTRY: "r", f"{_REGISTRY}_pkey": "i"})
            oid = result["target_schema_oids"][schema]
            self._capture(schema, oid, expected, result["target_relation_oids"][schema])
            self.created_schemas[schema] = oid
        assert self.target_snapshot() == before
        assert self.registry().keys() == set(self.targets.values())
        assert set(self.registry().values()) == {run_id}
        self.can_cleanup = True

    def build_registered(self, label, day, end, rows, *, fail_gate=False):
        source = self._create_schema(f"{label} silver D")
        work = self._create_schema(f"{label} 작업")
        candidate = self._create_schema(f"{label} 후보")
        composite = self._create_schema(f"{label} 합성 뷰")
        self._load_day(source, rows)
        self.can_cleanup = False
        scope = prepare_registered_scope(
            self.connection, source_schema=source, source_table=_SOURCE, work_schema=work,
            processed_date=day, range_end_date=end, created_schemas=self.created_schemas,
            expected_owner=self.connection.info.user, target_aliases=self.targets,
        )
        evidence = self.receipt[label] = {
            "source": source, "work": work, "candidate": candidate, "composite": composite,
            "영향일": self.rows(work, scope.affected_dates_table),
        }
        assert len(evidence["영향일"]) == 2

        def run(command, prepared, schema, run_id, profiles_dir, dbt_env):
            if command == "test" and fail_gate:
                evidence["주입한 검사 오류"] = True
                raise GateFailure("합성 검사를 중단합니다.")
            _dbt(command, prepared, schema, run_id, profiles_dir, dbt_env)

        tested = None
        try:
            tested = build_registered_candidate(
                self.connection, scope, candidate_schema=candidate, composite_schema=composite,
                created_schemas=self.created_schemas, expected_owner=self.connection.info.user,
                run_id=uuid4().hex, profiles_dir=self.profiles_dir, dbt_env=self.dbt_env,
                dbt_runner=run, target_aliases=self.targets,
            )
        except GateFailure:
            if not fail_gate:
                raise
        work_types = dict.fromkeys((*_work_names(scope).values(), *_INSERT_ORDER), "r")
        # 세 키 인덱스도 정확 객체 목록과 scope 생성 OID에 포함한다.
        work_types["replace_keys_pkey"] = "i"
        work_types.update(dict.fromkeys(scope.work_indexes, "i"))
        self._capture(work, scope.work_oid, work_types, {
            **scope.work_relations, **scope.work_indexes,
        })
        self._capture(candidate, self.created_schemas[candidate], {
            **dict.fromkeys((*_INSERT_ORDER, "replace_keys"), "r"), "replace_keys_pkey": "i",
        }, tested.candidate if tested else None)
        self._capture(composite, self.created_schemas[composite], dict.fromkeys(_INSERT_ORDER, "v"),
                      tested.composite if tested else None)
        assert (tested is None) == fail_gate
        self.can_cleanup = True
        return tested

    def publish(self, tested, previous, run_id):
        self.can_cleanup = False
        result = publish_tested_candidate(
            self.connection, tested, previous_schema=previous, created_schemas=self.created_schemas,
            expected_owner=self.connection.info.user, run_id=run_id, target_aliases=self.targets,
        )
        self.receipt.setdefault("증분 게시", {})[previous] = result
        if result["status"] == "published":
            assert result["previous_schema"] == previous and result["previous_identity_confirmed"] is True
            oid, relations = result["previous_schema_oid"], result["previous_relation_oids"]
            assert type(oid) is int and oid > 0
            assert previous in self.attempted_schemas and previous not in self.created_schemas
            self._capture(previous, oid, dict.fromkeys(_INSERT_ORDER, "r"), relations)
            self.created_schemas[previous] = oid
        if result["status"] in {"published", "unpublished"}:
            self.can_cleanup = (
                not self.connection.closed and self.connection.info.transaction_status == TransactionStatus.IDLE
            )
        return result

    def registry(self):
        rows = self.rows(self.targets["ops"], _REGISTRY, "schema_name, created_by_run_id, created_at")
        assert all(created is not None for _, _, created in rows)
        return {name: run_id for name, run_id, _ in rows}

    def target_snapshot(self):
        with self.connection.transaction():
            return {
                table: self.connection.execute(sql.SQL("""
                    SELECT pg_catalog.to_jsonb(r)::text FROM ONLY {} AS r
                    ORDER BY (pg_catalog.to_jsonb(r)::text) COLLATE pg_catalog."C"
                """).format(sql.Identifier(schema, table))).fetchall()
                for role, schema in self.targets.items() for table in _TABLES_BY_ROLE[role]
            }

    def assert_absent(self, schema):
        assert schema in self.attempted_schemas and _SCHEMA_NAME.fullmatch(schema)
        with self.connection.transaction():
            assert self.connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone() is None

    def cleanup(self):
        """합성 t2만 정리하고 별개의 읽기 전용 연결로 정확한 부재를 확인한다."""
        connection = self.connection
        assert self.can_cleanup and connection.info.transaction_status == TransactionStatus.IDLE
        assert self.created_schemas.keys() == self.relations.keys()

        with connection.transaction():
            for schema, oid in self.created_schemas.items():
                assert self._catalog(schema, oid) == self.relations[schema]
            for schema, relations in sorted(self.relations.items()):
                for name, (_, kind) in sorted(relations.items()):
                    identifier = sql.Identifier(schema, name)
                    if kind == "r":
                        connection.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(identifier))
                    elif kind == "v":
                        connection.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(identifier))
            for schema, oid in self.created_schemas.items():
                assert self._catalog(schema, oid) == self.relations[schema]
            # 뷰가 참조하는 후보 및 대상 테이블보다 뷰를 먼저 정리한다.
            for kind, object_type in (("v", "VIEW"), ("r", "TABLE")):
                for schema, relations in self.relations.items():
                    for name, (_, observed_kind) in relations.items():
                        if observed_kind == kind:
                            connection.execute(sql.SQL("DROP {} {} RESTRICT").format(
                                sql.SQL(object_type), sql.Identifier(schema, name),
                            ))
            for schema in self.created_schemas:
                connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(schema)))

        names = sorted(self.attempted_schemas)
        with connect_fixture() as readback:
            readback.read_only = True
            with readback.transaction():
                assert readback.execute("SHOW transaction_read_only").fetchone() == ("on",)
                remaining = [name for name in names if readback.execute(_SCHEMA_IDENTITY, (name,)).fetchone()]
                relations = [
                    sql.Identifier(schema, table).as_string()
                    for schema, recorded in self.relations.items() for table in recorded
                ]
                present_relations = [
                    name for name in relations
                    if readback.execute("SELECT pg_catalog.to_regclass(%s)", (name,)).fetchone()[0] is not None
                ]
                self.receipt["별도 읽기 전용 부재 확인"] = {
                    "확인한 스키마": names, "남은 스키마": remaining,
                    "확인한 관계": relations, "남은 관계": present_relations,
                }
                assert not remaining and not present_relations

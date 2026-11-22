"""승인된 native SCD2 시험의 합성 입력, 스키마와 dbt 호출을 관리한다."""

from datetime import datetime
import json
import os
from pathlib import Path

from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from ingest.scd2_fixture import load_scd2_snapshots
from ingest.scd2_lab import as_of_sql, run_dbt, versions_sql
from stage2_publish_fixture import (
    PublishFixture, _OWNER_MARK, _PG_OPTIONS, _RELATIONS, _SCHEMA_IDENTITY, connect_fixture,
)


_DATA = Path(__file__).resolve().parent / "fixtures" / "stage2_scd2"
_SOURCE_COLUMNS = (
    "product_id", "price", "brand", "category_id", "is_deleted", "updated_at", "snapshot_ts",
)
_SOURCES = ("current_rows", "all_changes")
_OUTPUTS = {"snapshot": "dim_product_scd2_a", "run": "dim_product_scd2_b"}
_PROFILE = """stage2_fixture:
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
"""


def connect_scd2_fixture(profiles_dir):
    """호출자가 제공한 기존 루프백 설정과 역할로만 시험 연결을 연다."""
    settings = conninfo_to_dict(os.environ["ELP_STAGE2_PG_CONNINFO"])
    if settings.get("host") != "127.0.0.1" or settings.get("port") != "55432":
        raise ValueError("계약에 지정한 루프백 fixture 주소가 필요합니다")
    dbt_env = {
        "LANG": "C.UTF-8",
        "TMPDIR": str(profiles_dir),
        "PGOPTIONS": _PG_OPTIONS,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DO_NOT_TRACK": "1",
        "DBT_STAGE2_PROFILE": "stage2_fixture",
        "DBT_STAGE2_FIXTURE_PORT": settings["port"],
        "DBT_STAGE2_FIXTURE_SSLMODE": settings.get("sslmode", "prefer"),
        "DBT_ENV_SECRET_STAGE2_HOST": settings["host"],
        "DBT_ENV_SECRET_STAGE2_DB": settings["dbname"],
        "DBT_ENV_SECRET_STAGE2_ROLE": settings["user"],
        "DBT_ENV_SECRET_STAGE2_PASSWORD": settings["password"],
    }
    with (profiles_dir / "profiles.yml").open("x", encoding="utf-8") as profile:
        profile.write(_PROFILE)
    return connect_fixture(), dbt_env


def inputs():
    """A 소유 합성 관측과 이벤트 파일을 시나리오에 연결한다."""
    normal = load_scd2_snapshots(_DATA / "normal_snapshots.json")
    late, = load_scd2_snapshots(_DATA / "late_snapshot.json")
    raw_events = json.loads((_DATA / "events.json").read_text(encoding="utf-8"))
    events = [(e["event_id"], e["product_id"], datetime.fromisoformat(e["event_ts"])) for e in raw_events]
    return normal, late, events


class SCD2Fixture(PublishFixture):
    """직접 생성한 두 t2 스키마에 한정해 입력·출력과 정리 상태를 기록한다."""

    def __init__(self, connection, profiles_dir, dbt_env):
        super().__init__(connection)
        self.profiles_dir = profiles_dir
        self.dbt_env = dbt_env
        self.stages = []
        self.work = self.target = None

    def prepare(self, events):
        """공통 행 스키마의 두 입력 표와 이벤트 표를 생성한다."""
        self.work = self._create_schema("work")
        self.target = self._create_schema("lab")
        with self.connection.transaction():
            self.connection.execute("SET DateStyle TO ISO, YMD")
            for table in _SOURCES:
                self.connection.execute(sql.SQL("""
                    create table {} (
                        product_id text not null, price numeric, brand text, category_id text,
                        is_deleted boolean not null, updated_at timestamptz not null,
                        snapshot_ts timestamptz not null
                    )
                """).format(sql.Identifier(self.work, table)))
            event_table = sql.Identifier(self.work, "events")
            self.connection.execute(sql.SQL("""
                create table {} (event_id text not null, product_id text not null, event_ts timestamptz not null)
            """).format(event_table))
            with self.connection.cursor() as cursor:
                cursor.executemany(sql.SQL("insert into {} values (%s, %s, %s)").format(event_table), events)
        self._expected_relations[self.work].update(dict.fromkeys((*_SOURCES, "events"), "r"))

    def _verify_relations(self, schema):
        """실행이 만든 OID, 소유자, 표식과 정확한 관계 목록을 대조한다."""
        owner = self.connection.info.user
        oid = self.created_schemas[schema]
        identity = self.connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone()
        if identity != (oid, owner, _OWNER_MARK):
            self.can_cleanup = False
            raise RuntimeError("SCD2 fixture 스키마 식별자가 일치하지 않습니다")
        actual = set(self.connection.execute(_RELATIONS, (oid,)).fetchall())
        expected = {(name, kind, owner) for name, kind in self._expected_relations[schema].items()}
        if actual != expected:
            self.can_cleanup = False
            raise RuntimeError("SCD2 fixture 관계 목록이 달라 해당 스키마를 보존합니다")

    def replace_source(self, table, rows):
        """한 트랜잭션에서 지정된 입력 표의 행을 교체한다."""
        if table not in _SOURCES:
            raise ValueError("알 수 없는 SCD2 입력 표입니다")
        relation = sql.Identifier(self.work, table)
        values = [tuple(row[name] for name in _SOURCE_COLUMNS) for row in rows]
        with self.connection.transaction(), self.connection.cursor() as cursor:
            self._verify_relations(self.work)
            cursor.execute(sql.SQL("delete from {}").format(relation))
            cursor.executemany(
                sql.SQL("insert into {} values (%s, %s, %s, %s, %s, %s, %s)").format(relation), values,
            )

    def dbt(self, command, stage, table):
        """알려진 관계 집합을 확인하고 dbt 이상이 있으면 객체를 보존한다."""
        with self.connection.transaction():
            self._verify_relations(self.work)
            self._verify_relations(self.target)
        self.stages.append(stage)
        try:
            run_dbt(command, stage, self.work, table, self.target, self.profiles_dir, self.dbt_env)
            if command in _OUTPUTS:
                self._expected_relations[self.target][_OUTPUTS[command]] = "r"
            with self.connection.transaction():
                self._verify_relations(self.target)
        except BaseException:
            self.can_cleanup = False
            raise

    def versions(self, method):
        """비교용으로 정규화한 버전을 일정한 순서로 반환한다."""
        query = versions_sql(self.target, method) + sql.SQL("order by product_id, valid_from")
        with self.connection.transaction():
            return self.connection.execute(query).fetchall()

    def events(self, method):
        """방법별 반개구간 시점 조인 결과를 반환한다."""
        with self.connection.transaction():
            return self.connection.execute(as_of_sql(self.target, self.work, method)).fetchall()

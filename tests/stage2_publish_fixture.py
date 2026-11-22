"""준비된 합성 행과 교체 키로 PostgreSQL 원자 게시 시험을 구성한다."""

import os
from datetime import date
from uuid import uuid4

from psycopg import connect, sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.pq import TransactionStatus

_OWNER_MARK = "elp-stage2-owned"
_PG_OPTIONS = (
    "-c statement_timeout=5000 -c lock_timeout=2000 -c search_path=pg_catalog "
    "-c DateStyle=SQL,DMY"
)
_SCHEMA_IDENTITY = """
    SELECT oid, pg_get_userbyid(nspowner), obj_description(oid, 'pg_namespace')
    FROM pg_namespace WHERE nspname = %s
"""
_RELATIONS = """
    SELECT relname, relkind, pg_get_userbyid(relowner)
    FROM pg_class WHERE relnamespace = %s
"""
_DAY = date(2025, 1, 2)
_OTHER_DAY = date(2025, 1, 1)
_SESSION = "003|A"
_OTHER_SESSION = "003|B"
_DELETED_ORDER = "003|C"
_MINUTES = [(key, key // 60, key % 60) for key in range(1440)]

# 교체 키가 있는 각 표의 열 이름, SQL 형과 교체값을 고정한다.
_KEYS = {
    "dim_date": ("date", "date", _DAY),
    "dim_category": ("category_id", "text", " 002 "),
    "dim_product": ("product_id", "text", "0001"),
    "dim_product_attr_combo": ("attr_combo_sk", "text", "combo-01"),
    "dim_user": ("user_id", "text", "003"),
    "fct_events": ("event_date", "date", _DAY),
    "fct_sessions": ("session_key", "text", _SESSION),
    "fct_orders": ("session_key", "text", _SESSION),
    "fct_order_items": ("session_key", "text", _SESSION),
    "mart_daily_kpi": ("session_start_date", "date", _DAY),
    "mart_funnel_reach": ("session_start_date", "date", _DAY),
    "mart_funnel_ordered": ("session_start_date", "date", _DAY),
    "session_index": ("session_key", "text", _SESSION),
}
_ORIGIN_TABLES = {
    "fct_events", "fct_sessions", "fct_orders", "fct_order_items",
    "mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered",
}
_SESSION_DATES = {"fct_sessions", "session_index"}
_TABLES = ("dim_time", *_KEYS)


def connect_fixture():
    """부모가 주입한 전용 접속 정보만 v1 fixture와 같은 기준으로 확인한다."""
    expected_role = os.environ["ELP_STAGE2_PG_EXPECTED_ROLE"]
    settings = conninfo_to_dict(os.environ["ELP_STAGE2_PG_CONNINFO"])
    required = {"host", "dbname", "user", "password"}
    if (
        not all(settings.get(key) for key in required)
        or settings.keys() - required - {"port", "sslmode", "connect_timeout"}
        or "," in settings["host"]
        or settings["user"] != expected_role
        or any(os.environ.get(key) for key in ("PGHOSTADDR", "PGSERVICE"))
    ):
        raise ValueError("전용 fixture 접속 설정이 올바르지 않습니다")
    settings.setdefault("port", "5432")
    settings.setdefault("sslmode", "prefer")
    settings["connect_timeout"] = "5"
    if not 1 <= int(settings["port"]) <= 65535:
        raise ValueError("전용 fixture 포트가 올바르지 않습니다")

    connection = connect(**settings, options=_PG_OPTIONS)
    try:
        with connection.transaction():
            identity = connection.execute("SELECT current_user, current_database()").fetchone()
            if identity != (expected_role, settings["dbname"]) or connection.info.user != expected_role:
                raise RuntimeError("전용 fixture 접속 식별자가 일치하지 않습니다")
    except BaseException:
        connection.close()
        raise
    return connection


def _columns(table):
    if table == "dim_time":
        return (("time_key", "integer"), ("hour", "integer"), ("minute", "integer"))
    key, kind, _ = _KEYS[table]
    columns = [(key, kind), ("payload", "text")]
    if table in _SESSION_DATES:
        columns.append(("session_start_date", "date"))
    if table in _ORIGIN_TABLES:
        columns.append(("data_origin", "text"))
    return columns


def _row(table, key, payload):
    row = [key, payload]
    if table in _SESSION_DATES:
        row.append(_DAY)
    if table in _ORIGIN_TABLES:
        row.append("real")
    return tuple(row)


def _replacement(payload):
    return {
        "dim_time": list(_MINUTES),
        **{table: [_row(table, key, payload)] for table, (_, _, key) in _KEYS.items()},
    }


def _with_unaffected(rows):
    result = {table: list(values) for table, values in rows.items()}
    result["fct_events"].append(_row("fct_events", _OTHER_DAY, "unaffected"))
    for table in ("fct_sessions", "session_index"):
        result[table].append(_row(table, _OTHER_SESSION, "unaffected"))
        result[table].append(_row(table, _DELETED_ORDER, "retained-session"))
    return result


def _normalize(rows):
    return {
        table: sorted(tuple(value.isoformat() if isinstance(value, date) else value for value in row)
                      for row in values)
        for table, values in rows.items()
    }


class PublishFixture:
    """이 시험에서 생성 및 커밋을 확인한 스키마만 추적한다."""

    def __init__(self, connection):
        self.connection = connection
        self.created_schemas = {}
        self.attempted_schemas = {}
        self._expected_relations = {}
        self.can_cleanup = True

    def _create_schema(self, role):
        connection = self.connection
        name = f"t2_{uuid4().hex}"
        self.attempted_schemas[name] = role
        identifier = sql.Identifier(name)
        self.can_cleanup = False
        with connection.transaction():
            connection.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
            connection.execute(sql.SQL("COMMENT ON SCHEMA {} IS {}").format(
                identifier, sql.Literal(_OWNER_MARK),
            ))
            oid, owner, mark = connection.execute(_SCHEMA_IDENTITY, (name,)).fetchone()
            if (owner, mark) != (connection.info.user, _OWNER_MARK):
                raise RuntimeError("새 fixture 스키마 식별자가 일치하지 않습니다")
        self.created_schemas[name] = oid
        self._expected_relations[name] = {}
        self.can_cleanup = True
        return name

    def _load(self, schema, rows, *, candidate):
        connection = self.connection
        self.can_cleanup = False
        with connection.transaction():
            with connection.cursor() as cursor:
                for table, values in rows.items():
                    columns = _columns(table)
                    relation = sql.Identifier(schema, table)
                    fields = sql.SQL(", ").join(
                        sql.SQL("{} {} NOT NULL").format(sql.Identifier(name), sql.SQL(kind))
                        for name, kind in columns
                    )
                    cursor.execute(sql.SQL("CREATE TABLE {} ({})").format(relation, fields))
                    cursor.executemany(sql.SQL("INSERT INTO {} VALUES ({})").format(
                        relation, sql.SQL(", ").join(sql.Placeholder() for _ in columns),
                    ), values)
                if candidate:
                    relation = sql.Identifier(schema, "replace_keys")
                    cursor.execute(sql.SQL("""
                        CREATE TABLE {} (
                            table_name TEXT NOT NULL, key TEXT NOT NULL,
                            PRIMARY KEY (table_name, key)
                        )
                    """).format(relation))
                    keys = [(table, key.isoformat() if isinstance(key, date) else str(key))
                            for table, (_, _, key) in _KEYS.items()]
                    # 삭제 대상 주문은 후보 행이 없어도 교체 키에 남긴다.
                    keys.append(("fct_orders", _DELETED_ORDER))
                    cursor.executemany(
                        sql.SQL("INSERT INTO {} VALUES (%s, %s)").format(relation), keys,
                    )
        expected = dict.fromkeys(rows, "r")
        if candidate:
            expected.update(replace_keys="r", replace_keys_pkey="i")
        self._expected_relations[schema] = expected
        self.can_cleanup = True

    def prepare_target(self):
        target = self._create_schema("target")
        initial = _with_unaffected(_replacement("initial"))
        initial["fct_orders"].append(_row("fct_orders", _DELETED_ORDER, "delete-only"))
        self._load(target, initial, candidate=False)
        return target

    def prepare_run(self, payload):
        candidate = self._create_schema("candidate")
        previous = self._create_schema("previous")
        self._load(candidate, _replacement(payload), candidate=True)
        return candidate, previous

    def expected_rows(self):
        first_backup = _replacement("initial")
        first_backup["fct_orders"].append(_row("fct_orders", _DELETED_ORDER, "delete-only"))
        replay_backup = _replacement("candidate")
        return tuple(map(_normalize, (
            _with_unaffected(first_backup), _with_unaffected(replay_backup),
            first_backup, replay_backup,
        )))

    def read_rows(self, schema, tables=_TABLES):
        """이미 시작된 트랜잭션에서 fixture 행을 읽는다."""
        rows = {}
        for table in tables:
            # ISO 이외의 DateStyle에서도 날짜는 같은 형식으로 읽어 비교한다.
            fields = sql.SQL(", ").join(
                sql.SQL("to_char({}, 'YYYY-MM-DD')").format(sql.Identifier(name))
                if kind == "date" else sql.Identifier(name)
                for name, kind in _columns(table)
            )
            rows[table] = sorted(self.connection.execute(sql.SQL("SELECT {} FROM {}").format(
                fields, sql.Identifier(schema, table),
            )).fetchall())
        return rows

    def snapshot(self, schema):
        with self.connection.transaction():
            return self.read_rows(schema)

    def relation_names(self, schema):
        with self.connection.transaction():
            return {name for name, _, _ in self.connection.execute(
                _RELATIONS, (self.created_schemas[schema],),
            ).fetchall()}

    def publish(self, publisher, candidate, target, previous):
        self.can_cleanup = False
        result = publisher(
            self.connection, candidate_schema=candidate, target_schema=target,
            previous_schema=previous, created_schemas=self.created_schemas,
        )
        status = result["status"]
        if status == "published":
            self._expected_relations[previous] = dict.fromkeys(_TABLES, "r")
        if status in {"published", "unpublished"} and not self.connection.closed:
            self.can_cleanup = self.connection.info.transaction_status == TransactionStatus.IDLE
        return {key: result[key] for key in ("status", "phase", "error_type", "post_commit_error_type")
                if key in result}

    def cleanup(self):
        """직접 생성한 스키마의 식별자와 관계 목록을 대조한 후 RESTRICT로 정리한다."""
        connection = self.connection
        if not self.can_cleanup or connection.info.transaction_status != TransactionStatus.IDLE:
            raise RuntimeError("fixture 정리 상태가 확인되지 않았습니다")
        with connection.transaction():
            for schema, oid in self.created_schemas.items():
                identity = connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone()
                if identity != (oid, connection.info.user, _OWNER_MARK):
                    raise RuntimeError("정리할 fixture 스키마 식별자가 일치하지 않습니다")
                relations = set(connection.execute(_RELATIONS, (oid,)).fetchall())
                expected = {(name, kind, connection.info.user)
                            for name, kind in self._expected_relations[schema].items()}
                if relations != expected:
                    raise RuntimeError("정리할 fixture 관계 목록이 일치하지 않습니다")
            for schema, relations in self._expected_relations.items():
                for table, kind in reversed(tuple(relations.items())):
                    if kind == "r":
                        connection.execute(sql.SQL("DROP TABLE {} RESTRICT").format(
                            sql.Identifier(schema, table),
                        ))
                connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(schema)))
        with connection.transaction():
            for schema in self.created_schemas:
                if connection.execute(_SCHEMA_IDENTITY, (schema,)).fetchone() is not None:
                    raise RuntimeError("정리한 fixture 스키마가 남아 있습니다")

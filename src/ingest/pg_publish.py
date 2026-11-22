"""검증을 마친 합성 후보의 교체 범위를 한 PostgreSQL 트랜잭션으로 게시한다."""

import re
from collections.abc import Mapping
from datetime import date

from psycopg import sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row


_SCHEMA_NAME = re.compile(r"t2_[0-9a-f]{32}")
_MARKER = "elp-stage2-owned"
_TEXT = 25
_DATE = 1082
_INTEGER_LIMITS = {21: 2**15, 23: 2**31, 20: 2**63}

# 삽입은 차원부터 시작하고 세션 인덱스는 마지막에 갱신한다.
_INSERT_ORDER = (
    "dim_date", "dim_time", "dim_category", "dim_user", "dim_product",
    "dim_product_attr_combo", "fct_sessions", "fct_events", "fct_orders",
    "fct_order_items", "mart_daily_kpi", "mart_funnel_reach",
    "mart_funnel_ordered", "session_index",
)
_KEY_COLUMNS = {
    "dim_date": "date",
    "dim_category": "category_id",
    "dim_user": "user_id",
    "dim_product": "product_id",
    "dim_product_attr_combo": "attr_combo_sk",
    "fct_events": "event_date",
    "fct_sessions": "session_key",
    "fct_orders": "session_key",
    "fct_order_items": "session_key",
    "mart_daily_kpi": "session_start_date",
    "mart_funnel_reach": "session_start_date",
    "mart_funnel_ordered": "session_start_date",
    "session_index": "session_key",
}
_ORIGIN_TABLES = (
    "fct_events", "fct_sessions", "fct_orders", "fct_order_items",
    "mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered",
)
_DATE_TABLES = ("dim_date", "fct_events", "mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered")


class _FixtureValidationError(ValueError):
    """시험 대상이나 교체 범위가 게시 계약에 맞지 않는다."""


def _before_commit(connection):
    """시험에서 COMMIT 전 실패를 주입할 때 바꾸는 내부 훅이다."""


def _after_commit(connection):
    """시험에서 COMMIT 확인 후 실패를 주입할 때 바꾸는 내부 훅이다."""


def _creation_oids(schemas, created_schemas):
    if any(not isinstance(name, str) or not _SCHEMA_NAME.fullmatch(name) for name in schemas):
        raise _FixtureValidationError
    if len(set(schemas)) != len(schemas) or not isinstance(created_schemas, Mapping):
        raise _FixtureValidationError
    oids = {name: created_schemas.get(name) for name in schemas}
    if any(type(oid) is not int or not 0 < oid < 2**32 for oid in oids.values()):
        raise _FixtureValidationError
    if len(set(oids.values())) != len(schemas):
        raise _FixtureValidationError
    return oids


def _schema_identities(cursor, oids, owner, previous):
    cursor.execute(
        """
        SELECT n.nspname, n.oid, pg_catalog.pg_get_userbyid(n.nspowner),
               pg_catalog.obj_description(n.oid, 'pg_namespace')
        FROM pg_catalog.pg_namespace AS n
        WHERE n.nspname::text = ANY(%s) AND current_user = %s
          AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
          AND (n.nspname <> %s OR pg_catalog.has_schema_privilege(n.oid, 'CREATE'))
        """,
        (list(oids), owner, previous),
    )
    if set(cursor.fetchall()) != {(name, oid, owner, _MARKER) for name, oid in oids.items()}:
        raise _FixtureValidationError


def _relation_oids(cursor, oids, owner, candidate, target):
    cursor.execute(
        """
        SELECT n.nspname, c.relname, c.oid,
               c.relkind = 'r' AND c.relpersistence = 'p'
               AND pg_catalog.pg_get_userbyid(c.relowner) = %s
               AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
               AND (n.nspname <> %s OR (
                   pg_catalog.has_table_privilege(c.oid, 'INSERT')
                   AND pg_catalog.has_table_privilege(c.oid, 'DELETE')
               ))
               AND NOT c.relrowsecurity AND NOT c.relhasrules
               AND NOT EXISTS (
                   SELECT 1 FROM pg_catalog.pg_inherits AS i
                   WHERE i.inhrelid = c.oid OR i.inhparent = c.oid
               )
               AND NOT EXISTS (
                   SELECT 1 FROM pg_catalog.pg_trigger AS t
                   WHERE t.tgrelid = c.oid AND NOT t.tgisinternal
               )
        FROM pg_catalog.pg_class AS c
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE c.relnamespace = ANY(%s::oid[]) AND c.relkind NOT IN ('i', 'I')
        """,
        (owner, target, list(oids.values())),
    )
    rows = cursor.fetchall()
    actual = {(schema, table): oid for schema, table, oid, _ in rows}
    expected = {(schema, table) for schema in (candidate, target) for table in _INSERT_ORDER}
    expected.add((candidate, "replace_keys"))
    if actual.keys() != expected or any(not allowed for _, _, _, allowed in rows):
        raise _FixtureValidationError
    return actual


def _lock_and_check_relations(cursor, oids, owner, schemas):
    candidate, target, previous = schemas
    _schema_identities(cursor, oids, owner, previous)
    relations = _relation_oids(cursor, oids, owner, candidate, target)
    names = sql.SQL(", ").join(
        sql.SQL("ONLY {}").format(sql.Identifier(*name)) for name in sorted(relations)
    )
    # 모든 관계를 같은 순서로 잠그고, 잠금을 기다리는 동안 객체가 바뀌었는지 다시 확인한다.
    cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(names))
    _schema_identities(cursor, oids, owner, previous)
    if _relation_oids(cursor, oids, owner, candidate, target) != relations:
        raise _FixtureValidationError
    return relations


def _columns(cursor, relations, candidate, target):
    cursor.execute(
        """
        SELECT a.attrelid, a.attname, a.atttypid, a.atttypmod, a.attcollation,
               a.attgenerated, a.attidentity
        FROM pg_catalog.pg_attribute AS a
        WHERE a.attrelid = ANY(%s::oid[]) AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
        """,
        (list(relations.values()),),
    )
    by_oid = {oid: {} for oid in relations.values()}
    for oid, name, type_oid, modifier, collation, generated, identity in cursor.fetchall():
        if generated or identity:
            raise _FixtureValidationError
        by_oid[oid][name] = (type_oid, modifier, collation)

    replace_keys = by_oid[relations[candidate, "replace_keys"]]
    if {name: info[0] for name, info in replace_keys.items()} != {"table_name": _TEXT, "key": _TEXT}:
        raise _FixtureValidationError

    columns = {}
    key_types = {}
    for table in _INSERT_ORDER:
        source = by_oid[relations[candidate, table]]
        destination = by_oid[relations[target, table]]
        if source != destination:
            raise _FixtureValidationError
        # 후보가 지정하는 열 이름은 받지 않는다. 잠긴 target의 열 목록을 양쪽에 동일하게 쓴다.
        columns[table] = sql.SQL(", ").join(map(sql.Identifier, destination))
        types = {name: info[0] for name, info in destination.items()}
        if table in _ORIGIN_TABLES and types.get("data_origin") != _TEXT:
            raise _FixtureValidationError
        if table == "dim_time":
            if any(types.get(name) not in _INTEGER_LIMITS for name in ("time_key", "hour", "minute")):
                raise _FixtureValidationError
            continue
        allowed_types = {_DATE} if table in _DATE_TABLES else {_TEXT, *_INTEGER_LIMITS}
        key_type = types.get(_KEY_COLUMNS[table])
        if key_type not in allowed_types:
            raise _FixtureValidationError
        key_types[table] = key_type
    return columns, key_types


def _check_foreign_keys(cursor, relations, target):
    targets = [relations[target, table] for table in _INSERT_ORDER]
    # 외부 관계를 건드리거나 삭제 범위를 넘겨 연쇄 변경하는 참조를 거부한다.
    cursor.execute(
        """
        SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_constraint AS f
            WHERE f.contype = 'f'
              AND (f.conrelid = ANY(%(targets)s::oid[]) OR f.confrelid = ANY(%(targets)s::oid[]))
              AND NOT (
                  f.conrelid = ANY(%(targets)s::oid[]) AND f.confrelid = ANY(%(targets)s::oid[])
                  AND f.confdeltype IN ('a', 'r')
              )
        )
        """,
        {"targets": targets},
    )
    if cursor.fetchone()[0]:
        raise _FixtureValidationError


def _valid_key(value, key_type):
    if not isinstance(value, str):
        return False
    if key_type == _TEXT:
        return True
    if key_type == _DATE:
        try:
            return date.fromisoformat(value).isoformat() == value
        except ValueError:
            return False
    if not re.fullmatch(r"0|-?[1-9][0-9]{0,18}", value):
        return False
    limit = _INTEGER_LIMITS[key_type]
    return -limit <= int(value) < limit


def _key_match(replace_keys, table, key_type):
    column = sql.SQL("r.{}").format(sql.Identifier(_KEY_COLUMNS[table]))
    if key_type == _DATE:
        column = sql.SQL("pg_catalog.to_char({}::timestamp, 'YYYY-MM-DD')").format(column)
    elif key_type in _INTEGER_LIMITS:
        column = sql.SQL("{}::text").format(column)

    # 비결정적 데이터베이스 정렬 규칙이 원문 ID의 비교에 끼어들지 않게 한다.
    return sql.SQL(
        'EXISTS (SELECT 1 FROM {} AS k WHERE k."table_name" COLLATE pg_catalog."C" = %s '
        'AND {} COLLATE pg_catalog."C" = k."key")'
    ).format(replace_keys, column)


def _validate_rows(cursor, candidate, key_types):
    replace_keys = sql.Identifier(candidate, "replace_keys")
    cursor.execute(sql.SQL('SELECT "table_name", "key" FROM {}').format(replace_keys))
    pairs = cursor.fetchall()
    if any(table not in key_types or not _valid_key(key, key_types[table]) for table, key in pairs):
        raise _FixtureValidationError
    if len(pairs) != len(set(pairs)):
        raise _FixtureValidationError

    dim_time = sql.Identifier(candidate, "dim_time")
    cursor.execute(
        sql.SQL(
            """
            SELECT count(*) = 1440 AND count(DISTINCT time_key) = 1440
                   AND count(*) FILTER (
                       WHERE time_key BETWEEN 0 AND 1439
                         AND hour = time_key / 60 AND minute = time_key % 60
                   ) = 1440
            FROM {}
            """
        ).format(dim_time)
    )
    if not cursor.fetchone()[0]:
        raise _FixtureValidationError

    for table in _ORIGIN_TABLES:
        cursor.execute(
            sql.SQL('SELECT EXISTS (SELECT 1 FROM {} WHERE "data_origin" COLLATE pg_catalog."C" IS DISTINCT FROM %s)')
            .format(sql.Identifier(candidate, table)),
            ("real",),
        )
        if cursor.fetchone()[0]:
            raise _FixtureValidationError

    matches = {}
    for table, key_type in key_types.items():
        match = _key_match(replace_keys, table, key_type)
        cursor.execute(
            sql.SQL("SELECT EXISTS (SELECT 1 FROM {} AS r WHERE NOT {})")
            .format(sql.Identifier(candidate, table), match),
            (table,),
        )
        if cursor.fetchone()[0]:
            raise _FixtureValidationError
        matches[table] = (sql.SQL(" WHERE {}").format(match), (table,))
    matches["dim_time"] = (sql.SQL(""), None)
    return matches


def _write_rows(cursor, schemas, columns, matches):
    candidate, target, previous = schemas
    for table in _INSERT_ORDER:
        where, params = matches[table]
        cursor.execute(
            sql.SQL("CREATE TABLE {} AS SELECT {} FROM {} AS r{}").format(
                sql.Identifier(previous, table), columns[table], sql.Identifier(target, table), where,
            ),
            params,
        )
    for table in reversed(_INSERT_ORDER):
        where, params = matches[table]
        cursor.execute(
            sql.SQL("DELETE FROM {} AS r{}").format(sql.Identifier(target, table), where),
            params,
        )
    for table in _INSERT_ORDER:
        cursor.execute(
            sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {}").format(
                sql.Identifier(target, table), columns[table], columns[table],
                sql.Identifier(candidate, table),
            )
        )


def _pre_commit_failure(connection, phase, error):
    result = {"status": "unpublished", "phase": phase, "error_type": type(error).__name__}
    try:
        connection.rollback()
        if connection.info.transaction_status != TransactionStatus.IDLE:
            raise _FixtureValidationError
    except BaseException:
        # 물리 연결을 끊어 상위 연결 컨텍스트에서도 추가 COMMIT을 막는다.
        connection.pgconn.finish()
        result["status"] = "hold"
    return result


def publish_fixture_candidate(
    connection, *, candidate_schema, target_schema, previous_schema, created_schemas,
) -> dict:
    """직접 생성하고 커밋한 시험 스키마 세 곳을 사용해 검증된 후보를 게시한다.

    생성 기록은 호출자가 보관한 스키마 이름과 OID의 매핑이다. 별도로 사용하는
    유휴 psycopg 연결을 전달한다. HOLD 결과는 연결을 닫아 소비한다. 호출자는
    HOLD의 세 스키마를 보존하고 새 읽기 전용 연결에서 결과를 확인한다.
    """
    schemas = (candidate_schema, target_schema, previous_schema)
    try:
        oids = _creation_oids(schemas, created_schemas)
        if (connection.closed or connection.info.transaction_status != TransactionStatus.IDLE
                or connection.info.pipeline_status != PipelineStatus.OFF):
            raise _FixtureValidationError
        owner = connection.info.user
    except Exception as error:
        return {"status": "unpublished", "phase": "input", "error_type": type(error).__name__}

    phase = "validation"
    try:
        with connection.cursor(row_factory=tuple_row) as cursor:
            if connection.autocommit:
                cursor.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            else:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
            cursor.execute("SET LOCAL statement_timeout TO '5s'")
            cursor.execute("SET LOCAL lock_timeout TO '2s'")
            relations = _lock_and_check_relations(cursor, oids, owner, schemas)
            columns, key_types = _columns(cursor, relations, candidate_schema, target_schema)
            _check_foreign_keys(cursor, relations, target_schema)
            matches = _validate_rows(cursor, candidate_schema, key_types)

            phase = "write"
            _write_rows(cursor, schemas, columns, matches)
            phase = "before_commit"
            _before_commit(connection)
            if connection.info.transaction_status != TransactionStatus.INTRANS:
                raise _FixtureValidationError

            phase = "commit"
            # COMMIT 응답 태그와 연결 상태를 모두 확인하고 후처리로 넘어간다.
            cursor.execute("COMMIT", prepare=False)
            if cursor.statusmessage != "COMMIT" or connection.info.transaction_status != TransactionStatus.IDLE:
                raise _FixtureValidationError
            phase = "after_commit"
        _after_commit(connection)
    except BaseException as error:
        if phase == "commit":
            connection.pgconn.finish()
            return {"status": "hold", "phase": phase, "error_type": type(error).__name__}
        if phase == "after_commit":
            return {
                "status": "published", "phase": phase, "post_commit_error_type": type(error).__name__,
            }
        return _pre_commit_failure(connection, phase, error)
    return {"status": "published"}

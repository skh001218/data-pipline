"""검증을 마친 준비 후보를 비어 있는 Stage 2 이름 공간에 처음 게시한다."""

from collections.abc import Mapping

from psycopg import ClientCursor, sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row

from .pg_publish import (
    _creation_oids, _MARKER, _ORIGIN_TABLES, _SCHEMA_NAME, _schema_identities, _TEXT,
)


_TABLES_BY_ROLE = {
    "ops": ("session_index",),
    "core": (
        "dim_date", "dim_time", "dim_category", "dim_user", "dim_product",
        "dim_product_attr_combo", "fct_sessions", "fct_events", "fct_orders", "fct_order_items",
    ),
    "marts": ("mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered"),
}
_REGISTRY = "stage2_schema_registry"
STATEMENT_TIMEOUT_MS = 120_000
LOCK_TIMEOUT_MS = 5_000


class _FirstPublishValidationError(ValueError):
    """첫 게시에 필요한 연결이나 객체 상태를 확인할 수 없다."""


def _candidate_relations(cursor, schema_oid, owner):
    cursor.execute(
        """
        SELECT c.relname, c.oid,
               c.relkind = 'r' AND c.relpersistence = 'p'
               AND pg_catalog.pg_get_userbyid(c.relowner) = %s
               AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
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
        WHERE c.relnamespace = %s::oid AND c.relkind NOT IN ('i', 'I')
        """,
        (owner, schema_oid),
    )
    rows = cursor.fetchall()
    relations = {name: oid for name, oid, _ in rows}
    required = {table for tables in _TABLES_BY_ROLE.values() for table in tables}
    if relations.keys() - {"replace_keys"} != required or not all(allowed for _, _, allowed in rows):
        raise _FirstPublishValidationError
    return relations


def _lock_candidate(cursor, schema, schema_oids, owner):
    _schema_identities(cursor, schema_oids, owner, "")
    schema_oid = schema_oids[schema]
    relations = _candidate_relations(cursor, schema_oid, owner)
    names = sql.SQL(", ").join(
        sql.SQL("ONLY {}").format(sql.Identifier(schema, name)) for name in sorted(relations)
    )
    # 잠금을 기다리는 동안 이름이나 관계가 교체됐는지 확인한 뒤 후보를 읽는다.
    cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(names))
    _schema_identities(cursor, schema_oids, owner, "")
    if _candidate_relations(cursor, schema_oid, owner) != relations:
        raise _FirstPublishValidationError

    cursor.execute(
        """
        SELECT a.attrelid FROM pg_catalog.pg_attribute AS a
        WHERE a.attrelid = ANY(%s::oid[]) AND a.attnum > 0 AND NOT a.attisdropped
          AND a.attname = %s AND a.atttypid = %s
        """,
        ([relations[table] for table in _ORIGIN_TABLES], "data_origin", _TEXT),
    )
    if {oid for (oid,) in cursor.fetchall()} != {relations[table] for table in _ORIGIN_TABLES}:
        raise _FirstPublishValidationError
    for table in _ORIGIN_TABLES:
        cursor.execute(
            sql.SQL("""
                SELECT EXISTS (
                    SELECT 1 FROM ONLY {}
                    WHERE {} COLLATE pg_catalog."C" IS DISTINCT FROM %s
                )
                """).format(sql.Identifier(schema, table), sql.Identifier("data_origin")),
            ("real",),
        )
        if cursor.fetchone()[0]:
            raise _FirstPublishValidationError
    return relations


def _create_and_copy(connection, cursor, candidate, targets, run_id, owner,
                     schema_oids, relation_oids):
    registry = sql.Identifier(targets["ops"], _REGISTRY)
    for role, schema in targets.items():
        namespace = sql.Identifier(schema)
        cursor.execute(sql.SQL("CREATE SCHEMA {}").format(namespace))
        # COMMENT는 바인딩을 지원하는 클라이언트 커서를 사용한다.
        with ClientCursor(connection) as comments:
            comments.execute(sql.SQL("COMMENT ON SCHEMA {} IS %s").format(namespace), (_MARKER,))
        if role == "ops":
            cursor.execute(sql.SQL("""
                CREATE TABLE {} (
                    schema_name text PRIMARY KEY,
                    created_by_run_id text NOT NULL,
                    created_at timestamptz NOT NULL
                )
                """).format(registry))
        cursor.execute(
            sql.SQL("INSERT INTO {} VALUES (%s, %s, pg_catalog.transaction_timestamp())")
            .format(registry),
            (schema, run_id),
        )
        cursor.execute(
            """
            SELECT n.oid FROM pg_catalog.pg_namespace AS n
            WHERE n.nspname = %s AND pg_catalog.pg_get_userbyid(n.nspowner) = %s
              AND pg_catalog.obj_description(n.oid, 'pg_namespace') = %s
            """,
            (schema, owner, _MARKER),
        )
        row = cursor.fetchone()
        if row is None:
            raise _FirstPublishValidationError
        schema_oids[schema] = row[0]

    for role, tables in _TABLES_BY_ROLE.items():
        schema = targets[role]
        for table in tables:
            source = sql.Identifier(candidate, table)
            target = sql.Identifier(schema, table)
            # LIKE로 열의 타입, 타입 수식과 정렬 규칙을 유지한 뒤 값을 그대로 적재한다.
            cursor.execute(sql.SQL("CREATE TABLE {} (LIKE {})").format(target, source))
            cursor.execute(sql.SQL("INSERT INTO {} SELECT * FROM ONLY {}").format(target, source))

        cursor.execute(
            """
            SELECT c.relname, c.oid FROM pg_catalog.pg_class AS c
            WHERE c.relnamespace = %s::oid AND c.relkind = 'r'
              AND pg_catalog.pg_get_userbyid(c.relowner) = %s
            """,
            (schema_oids[schema], owner),
        )
        observed = dict(cursor.fetchall())
        expected = {*tables, _REGISTRY} if role == "ops" else set(tables)
        if observed.keys() != expected:
            raise _FirstPublishValidationError
        relation_oids[schema] = observed


def _before_commit(connection):
    """시험에서 COMMIT 전 오류를 주입하는 내부 훅이다."""


def _after_commit(connection):
    """시험에서 COMMIT 확인 뒤 오류를 주입하는 내부 훅이다."""


def _hold(connection, result):
    # 상위 연결 문맥이 재사용하거나 자동 COMMIT하지 않도록 물리 연결을 먼저 차단한다.
    result["status"] = "hold"
    try:
        connection.pgconn.finish()
    except BaseException as error:
        result["disconnect_error_type"] = type(error).__name__
        try:
            connection.close()
        except BaseException as fallback_error:
            result["close_error_type"] = type(fallback_error).__name__
    return result


def _failure(phase, error):
    return {"status": "unpublished", "phase": phase, "error_type": type(error).__name__}


def publish_first_candidate(
    connection, *, candidate_schema, created_schemas, expected_owner, run_id, target_aliases=None,
) -> dict:
    """dbt 검증을 마친 t2 후보를 전용 유휴 연결에서 한 트랜잭션으로 게시한다.

    created_schemas에는 호출자가 직접 CREATE하고 커밋한 이름과 OID를 넘긴다.
    기본 대상은 ops/core/marts이고, 합성 시험은 세 역할에 별개의 t2 별칭을 넘긴다.
    반환된 OID는 published 상태에서만 생성 확인으로 쓸 수 있다. HOLD에서는
    연결을 폐기하고 관측 OID와 객체를 보존한 채 별도 읽기 전용 확인을 기다린다.
    """
    try:
        source_oids = _creation_oids((candidate_schema,), created_schemas)
        if target_aliases is None:
            targets = {role: role for role in _TABLES_BY_ROLE}
        else:
            if not isinstance(target_aliases, Mapping) or target_aliases.keys() != _TABLES_BY_ROLE.keys():
                raise _FirstPublishValidationError
            targets = {role: target_aliases[role] for role in _TABLES_BY_ROLE}
            names = (candidate_schema, *targets.values())
            if (any(not isinstance(name, str) or not _SCHEMA_NAME.fullmatch(name) for name in names)
                    or len(set(names)) != len(names)):
                raise _FirstPublishValidationError
        if not isinstance(expected_owner, str) or not expected_owner:
            raise _FirstPublishValidationError
        if not isinstance(run_id, str) or not run_id.strip():
            raise _FirstPublishValidationError
    except BaseException as error:
        return _failure("input", error)

    try:
        status = connection.info.transaction_status
        if connection.closed or status == TransactionStatus.UNKNOWN:
            raise _FirstPublishValidationError
        pipeline_status = connection.info.pipeline_status
    except BaseException as error:
        return _hold(connection, _failure("input", error))
    if status != TransactionStatus.IDLE or pipeline_status != PipelineStatus.OFF:
        return _failure("input", _FirstPublishValidationError())

    schema_oids = {}
    relation_oids = {}
    phase = "validation"
    try:
        with connection.cursor(row_factory=tuple_row) as cursor:
            if connection.autocommit:
                cursor.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            else:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
            cursor.execute(
                "SELECT pg_catalog.set_config('statement_timeout', %s, true), "
                "pg_catalog.set_config('lock_timeout', %s, true)",
                (str(STATEMENT_TIMEOUT_MS), str(LOCK_TIMEOUT_MS)),
            )
            source = _lock_candidate(cursor, candidate_schema, source_oids, expected_owner)

            phase = "write"
            _create_and_copy(
                connection, cursor, candidate_schema, targets, run_id, expected_owner,
                schema_oids, relation_oids,
            )
            _schema_identities(cursor, source_oids, expected_owner, "")
            if _candidate_relations(cursor, source_oids[candidate_schema], expected_owner) != source:
                raise _FirstPublishValidationError

            phase = "before_commit"
            _before_commit(connection)
            if connection.info.transaction_status != TransactionStatus.INTRANS:
                raise _FirstPublishValidationError

            phase = "commit"
            cursor.execute("COMMIT", prepare=False)
            if cursor.statusmessage != "COMMIT" or connection.info.transaction_status != TransactionStatus.IDLE:
                raise _FirstPublishValidationError
            phase = "after_commit"
        _after_commit(connection)
    except BaseException as error:
        result = _failure(phase, error)
        if phase == "after_commit":
            result["status"] = "published"
            result["post_commit_error_type"] = result.pop("error_type")
        elif phase == "commit":
            _hold(connection, result)
        else:
            try:
                connection.rollback()
                if connection.closed or connection.info.transaction_status != TransactionStatus.IDLE:
                    raise _FirstPublishValidationError
            except BaseException as rollback_error:
                result["rollback_error_type"] = type(rollback_error).__name__
                _hold(connection, result)
    else:
        result = {"status": "published"}

    if result["status"] in {"published", "hold"}:
        result["target_schema_oids"] = schema_oids
        result["target_relation_oids"] = relation_oids
    return result

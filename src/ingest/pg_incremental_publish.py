"""등록된 Stage 2 게시본의 교체 범위를 한 트랜잭션으로 증분 게시한다."""

from collections.abc import Mapping

from psycopg import ClientCursor, Error, sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row

from .pg_first_publish import (
    LOCK_TIMEOUT_MS, STATEMENT_TIMEOUT_MS, _REGISTRY, _TABLES_BY_ROLE, _candidate_relations,
    _failure, _hold,
)
from .pg_publish import (
    _DATE, _DATE_TABLES, _INSERT_ORDER, _INTEGER_LIMITS, _KEY_COLUMNS, _MARKER, _ORIGIN_TABLES,
    _SCHEMA_NAME, _TEXT, _check_foreign_keys, _columns, _creation_oids, _schema_identities,
    _validate_rows,
)


# 기존 메타데이터 함수에만 쓰는 논리 대상이며 SQL 식별자로 쓰지 않는다.
_TARGET = object()
_TIMESTAMPTZ = 1184
_REGISTRY_TYPES = {"schema_name": _TEXT, "created_by_run_id": _TEXT, "created_at": _TIMESTAMPTZ}


class _RegisteredPublishValidationError(ValueError):
    """등록된 게시 대상 또는 이번 트랜잭션의 증거를 확인할 수 없다."""


def _target_schemas(target_aliases):
    if target_aliases is None:
        return {role: role for role in _TABLES_BY_ROLE}
    if not isinstance(target_aliases, Mapping) or target_aliases.keys() != _TABLES_BY_ROLE.keys():
        raise _RegisteredPublishValidationError
    schemas = {role: target_aliases[role] for role in _TABLES_BY_ROLE}
    if (any(not isinstance(name, str) or not _SCHEMA_NAME.fullmatch(name) for name in schemas.values())
            or len(set(schemas.values())) != len(schemas)):
        raise _RegisteredPublishValidationError
    return schemas


def _nonblank(value):
    return isinstance(value, str) and bool(value.strip()) and "\x00" not in value


def _valid_previous(name, *, synthetic):
    if not _nonblank(name) or name != name.strip() or len(name.encode("utf-8")) > 63:
        return False
    return (name.startswith("prev_") and len(name) > len("prev_")
            or synthetic and bool(_SCHEMA_NAME.fullmatch(name)))


def _registered_objects(cursor, schemas, owner):
    """고정된 역할별 이름을 카탈로그에서 현재 역할의 객체에 결속한다."""
    cursor.execute(
        """
        SELECT n.nspname, n.oid
        FROM pg_catalog.pg_namespace AS n
        WHERE n.nspname::text COLLATE pg_catalog."C" = ANY(%s)
          AND current_user = %s
          AND pg_catalog.pg_get_userbyid(n.nspowner) = %s
          AND pg_catalog.obj_description(n.oid, 'pg_namespace') = %s
          AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
          AND n.oid = pg_catalog.to_regnamespace(pg_catalog.quote_ident(n.nspname))
        ORDER BY n.nspname::text COLLATE pg_catalog."C"
        """,
        (sorted(schemas.values()), owner, owner, _MARKER),
    )
    oids = dict(cursor.fetchall())
    if oids.keys() != set(schemas.values()):
        raise _RegisteredPublishValidationError

    expected = {(schemas[role], table) for role, tables in _TABLES_BY_ROLE.items() for table in tables}
    registry = (schemas["ops"], _REGISTRY)
    expected.add(registry)
    ordered = sorted(expected)
    cursor.execute(
        """
        SELECT n.nspname, c.relname, c.oid,
               c.relkind = 'r' AND c.relpersistence = 'p'
               AND pg_catalog.pg_get_userbyid(c.relowner) = %s
               AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
               AND c.oid = pg_catalog.to_regclass(pg_catalog.format('%%I.%%I', n.nspname, c.relname))
               AND NOT c.relrowsecurity AND NOT c.relhasrules
               AND NOT EXISTS (
                   SELECT 1 FROM pg_catalog.pg_inherits AS i
                   WHERE i.inhrelid = c.oid OR i.inhparent = c.oid
               )
               AND NOT EXISTS (
                   SELECT 1 FROM pg_catalog.pg_trigger AS t
                   WHERE t.tgrelid = c.oid AND NOT t.tgisinternal
               )
               AND (c.relname <> %s OR NOT EXISTS (
                   SELECT 1 FROM pg_catalog.pg_constraint AS f
                   WHERE f.contype = 'f' AND (f.conrelid = c.oid OR f.confrelid = c.oid)
               ))
        FROM pg_catalog.pg_class AS c
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        JOIN ROWS FROM (pg_catalog.unnest(%s::oid[]), pg_catalog.unnest(%s::text[]))
          AS expected(schema_oid, table_name)
          ON c.relnamespace = expected.schema_oid
          AND c.relname::text COLLATE pg_catalog."C" = expected.table_name
        ORDER BY n.nspname::text COLLATE pg_catalog."C", c.relname::text COLLATE pg_catalog."C"
        """,
        (owner, _REGISTRY, [oids[schema] for schema, _ in ordered], [table for _, table in ordered]),
    )
    rows = cursor.fetchall()
    relations = {(schema, table): oid for schema, table, oid, _ in rows}
    if relations.keys() != expected or any(not allowed for _, _, _, allowed in rows):
        raise _RegisteredPublishValidationError
    return oids, relations


def _lock_relations(cursor, relations, mode):
    names = sql.SQL(", ").join(
        sql.SQL("ONLY {}").format(sql.Identifier(*name)) for name in sorted(relations)
    )
    cursor.execute(sql.SQL("LOCK TABLE {} IN {} MODE").format(names, mode))


def _registered_layout(cursor, schemas, oids, relations):
    """잠긴 관계에서 교체 키, 필수 열 및 최초 생성 기록의 증거를 읽는다."""
    registry_name = (schemas["ops"], _REGISTRY)
    registry_oid = relations[registry_name]
    cursor.execute(
        """
        SELECT a.attrelid, a.attname, a.atttypid, a.atttypmod, a.attcollation,
               a.attgenerated, a.attidentity
        FROM pg_catalog.pg_attribute AS a
        WHERE a.attrelid = ANY(%s::oid[]) AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attrelid, a.attnum
        """,
        (list(relations.values()),),
    )
    types = {oid: {} for oid in relations.values()}
    for oid, name, kind, _, _, generated, identity in cursor.fetchall():
        if generated or identity:
            raise _RegisteredPublishValidationError
        types[oid][name] = kind
    if types[registry_oid] != _REGISTRY_TYPES:
        raise _RegisteredPublishValidationError

    data_relations = {table: oid for (_, table), oid in relations.items() if table != _REGISTRY}
    for table, oid in data_relations.items():
        columns = types[oid]
        if table in _ORIGIN_TABLES and columns.get("data_origin") != _TEXT:
            raise _RegisteredPublishValidationError
        if table == "dim_time":
            if any(columns.get(name) not in _INTEGER_LIMITS for name in ("time_key", "hour", "minute")):
                raise _RegisteredPublishValidationError
            continue
        key_types = {_DATE} if table in _DATE_TABLES else {_TEXT, *_INTEGER_LIMITS}
        if columns.get(_KEY_COLUMNS[table]) not in key_types:
            raise _RegisteredPublishValidationError
    if any(types[data_relations["fct_events"]].get(name) != _TEXT for name in ("brand", "category_code")):
        raise _RegisteredPublishValidationError

    cursor.execute(
        sql.SQL("""
            SELECT "schema_name", "created_by_run_id", pg_catalog.isfinite("created_at")
            FROM ONLY {}
            WHERE "schema_name" COLLATE pg_catalog."C" = ANY(%s)
            ORDER BY "schema_name" COLLATE pg_catalog."C"
        """).format(sql.Identifier(*registry_name)),
        (sorted(oids),),
    )
    rows = cursor.fetchall()
    births = {name: run for name, run, _ in rows}
    if (births.keys() != oids.keys() or len(rows) != len(oids)
            or any(not _nonblank(run) or not finite for _, run, finite in rows)):
        raise _RegisteredPublishValidationError
    return {
        "schemas": schemas, "schema_oids": oids,
        "relations": data_relations, "registry_birth_runs": births,
    }


def read_registered_layout(cursor, *, expected_owner, target_aliases=None) -> dict:
    """호출자의 트랜잭션에서 등록된 세 역할을 읽고 관계를 공유 잠금으로 고정한다.

    행과 객체는 읽기만 한다. 반환하는 registry 값은 각 스키마의 최초 생성 run이다.
    커서는 튜플 행을 사용하고 호출자가 트랜잭션 종료와 제한 시간을 관리한다.
    """
    schemas = _target_schemas(target_aliases)
    if not _nonblank(expected_owner):
        raise _RegisteredPublishValidationError
    try:
        oids, relations = _registered_objects(cursor, schemas, expected_owner)
        _lock_relations(cursor, relations, sql.SQL("ACCESS SHARE"))
        if _registered_objects(cursor, schemas, expected_owner) != (oids, relations):
            raise _RegisteredPublishValidationError
        return _registered_layout(cursor, schemas, oids, relations)
    except Error:
        raise _RegisteredPublishValidationError from None


def _read_candidate(cursor, source_oids, candidate, owner):
    _schema_identities(cursor, source_oids, owner, "")
    relations = _candidate_relations(cursor, source_oids[candidate], owner)
    if "replace_keys" not in relations:
        raise _RegisteredPublishValidationError
    return relations


def _record_previous(connection, cursor, previous, registry, owner, run_id, evidence):
    """이번 트랜잭션이 새로 만든 이전본의 OID와 생성 기록을 남긴다."""
    namespace = sql.Identifier(previous)
    cursor.execute(sql.SQL("CREATE SCHEMA {}").format(namespace))
    cursor.execute(
        """
        SELECT n.oid FROM pg_catalog.pg_namespace AS n
        WHERE n.nspname = %s AND pg_catalog.pg_get_userbyid(n.nspowner) = %s
        """,
        (previous, owner),
    )
    row = cursor.fetchone()
    if row is None:
        raise _RegisteredPublishValidationError
    evidence["previous_schema_oid"] = row[0]
    with ClientCursor(connection) as comments:
        comments.execute(sql.SQL("COMMENT ON SCHEMA {} IS %s").format(namespace), (_MARKER,))
    _schema_identities(cursor, {previous: row[0]}, owner, previous)
    cursor.execute(
        sql.SQL("""
            INSERT INTO {} ("schema_name", "created_by_run_id", "created_at")
            SELECT %s, %s, pg_catalog.transaction_timestamp()
            WHERE NOT EXISTS (
                SELECT 1 FROM ONLY {} WHERE "schema_name" COLLATE pg_catalog."C" = %s
            )
        """.lstrip()).format(registry, registry),
        (previous, run_id, previous),
    )
    if cursor.rowcount != 1:
        raise _RegisteredPublishValidationError


def _replace_rows(cursor, candidate, targets, previous, columns, matches, relation_oids):
    # 백업은 이전 교체 범위만 남긴다. 후보가 0행인 키도 WHERE 조건에 남는다.
    for table in _INSERT_ORDER:
        where, params = matches[table]
        backup = sql.Identifier(previous, table)
        cursor.execute(
            sql.SQL("CREATE TABLE {} AS SELECT {} FROM ONLY {} AS r{}").format(
                backup, columns[table], targets[table], where,
            ),
            params,
        )
        cursor.execute("SELECT pg_catalog.to_regclass(%s)::oid", (backup.as_string(cursor),))
        oid = cursor.fetchone()[0]
        if oid is None:
            raise _RegisteredPublishValidationError
        relation_oids[table] = oid
    for table in reversed(_INSERT_ORDER):
        where, params = matches[table]
        cursor.execute(
            sql.SQL("DELETE FROM ONLY {} AS r{}").format(targets[table], where), params,
        )
    for table in _INSERT_ORDER:
        cursor.execute(
            sql.SQL("INSERT INTO {} ({}) SELECT {} FROM ONLY {}").format(
                targets[table], columns[table], columns[table], sql.Identifier(candidate, table),
            )
        )


def _before_commit(connection):
    """시험에서 실제 교체문 이후 COMMIT 직전 실패를 주입하는 내부 훅이다."""


def _after_commit(connection):
    """시험에서 COMMIT 확인 직후 실패를 주입하는 내부 훅이다."""


def publish_registered_candidate(
    connection, *, candidate_schema, previous_schema, created_schemas, expected_owner,
    run_id, target_aliases=None,
) -> dict:
    """전용 유휴 연결에서 등록된 게시본과 이번 이전본을 원자적으로 기록한다.

    created_schemas는 호출자가 직접 생성하고 커밋한 후보의 이름과 OID 기록이다.
    previous_identity_confirmed가 참인 경우만 반환 OID를 생성 증거로 채택한다.
    HOLD에서는 관측한 OID와 관계 목록을 돌려주고 연결을 폐기한다.
    """
    try:
        schemas = _target_schemas(target_aliases)
        source_oids = _creation_oids((candidate_schema,), created_schemas)
        if (not _valid_previous(previous_schema, synthetic=target_aliases is not None)
                or len({candidate_schema, previous_schema, *schemas.values()}) != 5
                or not _nonblank(expected_owner) or not _nonblank(run_id)):
            raise _RegisteredPublishValidationError
    except Exception as error:
        return _failure("input", error)

    try:
        status = connection.info.transaction_status
        if connection.closed or status == TransactionStatus.UNKNOWN:
            raise _RegisteredPublishValidationError
        pipeline_status = connection.info.pipeline_status
    except BaseException as error:
        return _hold(connection, _failure("input", error))
    if status != TransactionStatus.IDLE or pipeline_status != PipelineStatus.OFF:
        return _failure("input", _RegisteredPublishValidationError())

    evidence = {
        "previous_schema": previous_schema, "previous_schema_oid": None,
        "previous_relation_oids": {}, "previous_identity_confirmed": False,
    }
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
            oids, registered = _registered_objects(cursor, schemas, expected_owner)
            candidate = _read_candidate(cursor, source_oids, candidate_schema, expected_owner)
            _lock_relations(
                cursor, (*registered, *((candidate_schema, table) for table in candidate)),
                sql.SQL("SHARE ROW EXCLUSIVE"),
            )
            if (_registered_objects(cursor, schemas, expected_owner) != (oids, registered)
                    or _read_candidate(cursor, source_oids, candidate_schema, expected_owner) != candidate):
                raise _RegisteredPublishValidationError
            layout = _registered_layout(cursor, schemas, oids, registered)

            metadata = {(candidate_schema, table): oid for table, oid in candidate.items()}
            metadata.update({(_TARGET, table): oid for table, oid in layout["relations"].items()})
            columns, key_types = _columns(cursor, metadata, candidate_schema, _TARGET)
            _check_foreign_keys(cursor, metadata, _TARGET)
            matches = _validate_rows(cursor, candidate_schema, key_types)
            targets = {
                table: sql.Identifier(schemas[role], table)
                for role, tables in _TABLES_BY_ROLE.items() for table in tables
            }

            phase = "write"
            _record_previous(
                connection, cursor, previous_schema, sql.Identifier(schemas["ops"], _REGISTRY),
                expected_owner, run_id, evidence,
            )
            _replace_rows(
                cursor, candidate_schema, targets, previous_schema, columns, matches,
                evidence["previous_relation_oids"],
            )
            if (_registered_objects(cursor, schemas, expected_owner) != (oids, registered)
                    or _read_candidate(cursor, source_oids, candidate_schema, expected_owner) != candidate):
                raise _RegisteredPublishValidationError

            phase = "before_commit"
            _before_commit(connection)
            if connection.info.transaction_status != TransactionStatus.INTRANS:
                raise _RegisteredPublishValidationError

            phase = "commit"
            cursor.execute("COMMIT", prepare=False)
            if cursor.statusmessage != "COMMIT" or connection.info.transaction_status != TransactionStatus.IDLE:
                raise _RegisteredPublishValidationError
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
                    raise _RegisteredPublishValidationError
            except BaseException as rollback_error:
                result["rollback_error_type"] = type(rollback_error).__name__
                _hold(connection, result)
    else:
        result = {"status": "published"}

    if result["status"] in {"published", "hold"}:
        evidence["previous_identity_confirmed"] = result["status"] == "published"
        result.update(evidence)
    return result

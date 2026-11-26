"""등록된 세 이름 공간의 이력으로 증분 게시 범위와 검증 후보를 준비한다."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from types import MappingProxyType

from psycopg import ClientCursor, sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row

from .pg_first_publish import _REGISTRY, _TABLES_BY_ROLE, _candidate_relations
from .pg_publish import (
    _creation_oids, _DATE, _DATE_TABLES, _INSERT_ORDER, _key_match, _SCHEMA_NAME,
    _schema_identities,
)
from .publish_scope import PreparedPublishScope, _build_relations, _KEY_HELPERS, _model_rules, _work_names
from .stage2_day_run import _relations


_TABLE_ROLE = {table: role for role, tables in _TABLES_BY_ROLE.items() for table in tables}


@dataclass(frozen=True)
class _RegisteredLayout:
    schemas: Mapping[str, str]
    schema_oids: Mapping[str, int]
    relations: Mapping[str, int]
    registry_birth_runs: Mapping[str, str]

    @property
    def names(self):
        return {table: sql.Identifier(self.schemas[role], table) for table, role in _TABLE_ROLE.items()}


@dataclass(frozen=True, kw_only=True)
class RegisteredPublishScope(PreparedPublishScope):
    """등록 대상과 준비된 작업 관계의 식별자를 함께 보관한다."""

    layout: _RegisteredLayout
    work_oid: int
    work_relations: Mapping[str, int]
    work_indexes: Mapping[str, int]


@dataclass(frozen=True)
class _TestedCandidate:
    schema: str
    schema_oid: int
    run_id: str
    candidate: Mapping[str, int]
    composite_schema: str
    composite_oid: int
    composite: Mapping[str, int]
    layout: _RegisteredLayout


def _registry_reader():
    from .pg_incremental_publish import read_registered_layout

    return read_registered_layout


def _read_layout(cursor, owner, aliases, scratch_oids):
    roles = dict.fromkeys(_TABLES_BY_ROLE)
    if aliases is None:
        expected_names = {role: role for role in roles}
    elif (
        isinstance(aliases, Mapping) and aliases.keys() == roles.keys()
        and all(isinstance(name, str) and _SCHEMA_NAME.fullmatch(name) for name in aliases.values())
        and len(set(aliases.values())) == len(roles)
    ):
        expected_names = dict(aliases)
    else:
        raise ValueError("등록 대상 별칭에는 세 개의 서로 다른 t2 이름이 필요합니다.")
    if set(expected_names.values()) & scratch_oids.keys():
        raise ValueError("등록 대상과 준비 스키마는 서로 달라야 합니다.")

    raw = _registry_reader()(cursor, expected_owner=owner, target_aliases=aliases)
    if (
        raw["schemas"] != expected_names
        or raw["schema_oids"].keys() != set(expected_names.values())
        or raw["registry_birth_runs"].keys() != raw["schema_oids"].keys()
        or raw["relations"].keys() != _TABLE_ROLE.keys()
        or set(raw["schema_oids"].values()) & set(scratch_oids.values())
    ):
        raise ValueError("등록 대상의 역할과 객체 식별자가 일치하지 않습니다.")
    return _RegisteredLayout(**{key: MappingProxyType(dict(raw[key])) for key in (
        "schemas", "schema_oids", "relations", "registry_birth_runs",
    )})


def _require_idle(connection):
    if (connection.closed or connection.info.transaction_status != TransactionStatus.IDLE
            or connection.info.pipeline_status != PipelineStatus.OFF):
        raise ValueError("등록 게시 준비에는 별도의 유휴 연결이 필요합니다.")


def _object_oids(cursor, schema_oid, owner, tables, kind="r", *, exact=True):
    """기대 관계를 실제 스키마 OID, 관계 종류, 소유 역할에 결속한다."""
    cursor.execute(
        """
        SELECT c.relname, c.oid,
               c.relkind = %s AND c.relpersistence = 'p'
               AND pg_catalog.pg_get_userbyid(c.relowner) = %s
               AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
               AND c.oid = pg_catalog.to_regclass(pg_catalog.format('%%I.%%I', n.nspname, c.relname))
               AND NOT c.relrowsecurity
               AND (c.relkind = 'v' OR NOT c.relhasrules)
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
        WHERE n.oid = %s::oid AND c.relkind NOT IN ('i', 'I')
          AND (%s OR c.relname::text = ANY(%s))
        """,
        (kind, owner, schema_oid, exact, list(tables)),
    )
    rows = cursor.fetchall()
    observed = {name: oid for name, oid, _ in rows}
    if observed.keys() != set(tables) or not all(valid for _, _, valid in rows):
        raise ValueError("준비 관계의 이름, 종류 또는 소유권이 일치하지 않습니다.")
    return observed


def _work_index_oids(cursor, objects, owner):
    """작업 키 인덱스의 OID를 해당 helper의 실제 키 열에 결속한다."""
    indexes = {}
    for table, (index, column) in _KEY_HELPERS.items():
        table_entry = objects.get(table)
        index_entry = objects.get(index)
        if (table_entry is None or (table_entry[0], table_entry[2], table_entry[3]) != ("r", owner, "p")
                or index_entry is None or (index_entry[0], index_entry[2], index_entry[3]) != ("i", owner, "p")):
            raise ValueError(f"게시 키 인덱스 {index} 또는 소속 표의 이름·종류·소유자가 일치하지 않습니다.")
        index_oid = index_entry[1]
        cursor.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_index AS i
                JOIN pg_catalog.pg_attribute AS a
                  ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                WHERE i.indexrelid = %s::oid AND i.indrelid = %s::oid
                  AND a.attname = %s AND NOT a.attisdropped
                  AND i.indisvalid AND i.indisready AND i.indisunique AND i.indnullsnotdistinct
                  AND i.indnkeyatts = 1 AND i.indnatts = 1
                  AND i.indpred IS NULL AND i.indexprs IS NULL
            )
        """, (index_oid, table_entry[1], column))
        if cursor.fetchone() != (True,):
            raise ValueError(f"게시 키 인덱스 {index}의 소속 관계 또는 고유 키가 일치하지 않습니다.")
        indexes[index] = index_oid
    return indexes


def _lock_tables(cursor, names):
    # 실제 psycopg Identifier의 공개 API로 순서를 고정하고 존재하지 않는 strings 속성은 쓰지 않는다.
    qualified = sql.SQL(", ").join(
        sql.SQL("ONLY {}").format(name) for name in sorted(names, key=lambda name: name.as_string())
    )
    cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE MODE").format(qualified))


def _bind_layout(cursor, owner, aliases, scratch_oids, expected=None):
    layout = _read_layout(cursor, owner, aliases, scratch_oids)
    if expected is not None and layout != expected:
        raise ValueError("준비 이후 등록 대상 식별자가 바뀌었습니다.")
    _lock_tables(cursor, (*layout.names.values(), sql.Identifier(layout.schemas["ops"], _REGISTRY)))
    if _read_layout(cursor, owner, aliases, scratch_oids) != layout:
        raise ValueError("잠금을 얻는 동안 등록 대상 식별자가 바뀌었습니다.")
    for role, schema in layout.schemas.items():
        tables = _TABLES_BY_ROLE[role]
        if _object_oids(cursor, layout.schema_oids[schema], owner, tables, exact=False) != {
            table: layout.relations[table] for table in tables
        }:
            raise ValueError("등록 관계 OID가 지정된 역할의 실제 관계와 일치하지 않습니다.")
    return layout


def _prepare_scope_tables(cursor, scope, source_schema, source_table, layout):
    names = {key: sql.Identifier(scope.work_schema, table) for key, table in _work_names(scope).items()}
    old = layout.names
    names.update(
        source=sql.Identifier(source_schema, source_table),
        old_events=old["fct_events"],
        old_sessions=old["fct_sessions"],
        old_combos=old["dim_product_attr_combo"],
        old_index=old["session_index"],
    )
    nullable, status = _model_rules(scope.processed_date, scope.range_end_date)
    # 등록된 게시 경로에서만 문맥 CTAS의 한 문장 실행 예산을 명시적으로 선택한다.
    _build_relations(
        cursor, names, scope.processed_date, nullable, status,
        registered_publish_context_execution=True,
        registered_context_sessions_execution=True,
    )


def prepare_registered_scope(
    connection, *, source_schema, source_table, work_schema, processed_date, range_end_date,
    created_schemas, expected_owner, target_aliases=None,
) -> RegisteredPublishScope:
    """직접 생성한 t2 silver D와 등록 DW를 읽어 기존 dbt 준비 관계를 커밋한다."""
    if type(processed_date) is not date or type(range_end_date) is not date or processed_date > range_end_date:
        raise ValueError("처리일과 범위 종료일은 순서가 맞는 date 객체여야 합니다.")
    if (not isinstance(source_table, str) or not source_table or source_table != source_table.strip()
            or "\x00" in source_table or len(source_table.encode("utf-8")) > 63):
        raise ValueError("유효한 silver D 테이블 이름이 필요합니다.")
    if not isinstance(expected_owner, str) or not expected_owner:
        raise ValueError("기대 소유 역할이 필요합니다.")
    oids = _creation_oids((source_schema, work_schema), created_schemas)
    _require_idle(connection)
    scope = PreparedPublishScope(work_schema, processed_date, range_end_date)
    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
        _schema_identities(cursor, oids, expected_owner, work_schema)
        source = _object_oids(cursor, oids[source_schema], expected_owner, (source_table,))
        layout = _bind_layout(cursor, expected_owner, target_aliases, oids)
        _lock_tables(cursor, (sql.Identifier(source_schema, source_table),))
        _schema_identities(cursor, oids, expected_owner, work_schema)
        if _object_oids(cursor, oids[source_schema], expected_owner, (source_table,)) != source:
            raise ValueError("잠금을 얻는 동안 silver D 관계가 바뀌었습니다.")
        _object_oids(cursor, oids[work_schema], expected_owner, ())
        _prepare_scope_tables(cursor, scope, source_schema, source_table, layout)
        work = _object_oids(cursor, oids[work_schema], expected_owner, _work_names(scope).values())
        indexes = _work_index_oids(cursor, _relations(cursor, oids[work_schema]), expected_owner)
    return RegisteredPublishScope(
        work_schema, processed_date, range_end_date,
        layout=layout, work_oid=oids[work_schema], work_relations=MappingProxyType(work),
        work_indexes=MappingProxyType(indexes),
    )


def _cut_and_compose(cursor, scope, old_relations, candidate_schema, composite_schema):
    """기존 후보 절단과 합성 투영을 역할별 기존 관계에 적용한다."""
    work_keys = sql.Identifier(scope.work_schema, scope.replace_keys_table)
    keys = sql.Identifier(candidate_schema, "replace_keys")
    cursor.execute(sql.SQL("""
        INSERT INTO {} (table_name, key)
        SELECT DISTINCT 'dim_product_attr_combo', c.attr_combo_sk
        FROM {} AS c
        JOIN {} AS p ON c.product_id COLLATE pg_catalog."C" = p.product_id
        ON CONFLICT (table_name, key) DO NOTHING
    """).format(
        work_keys, sql.Identifier(scope.work_schema, "dim_product_attr_combo"),
        sql.Identifier(scope.work_schema, scope.affected_products_table),
    ))
    cursor.execute(sql.SQL("""
        CREATE TABLE {} (
            table_name TEXT COLLATE pg_catalog."C",
            key TEXT COLLATE pg_catalog."C",
            PRIMARY KEY (table_name, key)
        )
    """).format(keys))
    cursor.execute(sql.SQL("INSERT INTO {} SELECT table_name, key FROM {}").format(keys, work_keys))

    for table in _INSERT_ORDER:
        work = sql.Identifier(scope.work_schema, table)
        candidate = sql.Identifier(candidate_schema, table)
        composite = sql.Identifier(composite_schema, table)
        if table == "dim_time":
            cursor.execute(sql.SQL("CREATE TABLE {} AS SELECT * FROM {}").format(candidate, work))
            cursor.execute(sql.SQL("CREATE VIEW {} AS SELECT * FROM {}").format(composite, candidate))
            continue

        match = _key_match(keys, table, _DATE if table in _DATE_TABLES else None)
        cursor.execute(sql.SQL("CREATE TABLE {} AS SELECT r.* FROM {} AS r WHERE {}").format(
            candidate, work, match,
        ), (table,))
        if table == "mart_daily_kpi":
            # 기존 모델에서 빠지는 빈 영향일에도 두 KPI 범위 행을 남긴다.
            cursor.execute(sql.SQL("""
                INSERT INTO {} (
                    session_start_date, session_scope, active_users, sessions, view_sessions,
                    cart_sessions, purchase_sessions, orders, approx_revenue,
                    purchase_session_rate_numerator, purchase_session_rate_denominator,
                    purchase_session_rate, metrics_rule_version, data_origin
                )
                SELECT d.date, s.session_scope, 0, 0, 0, 0, 0, 0, NULL, 0, 0, NULL, 'v1', 'real'
                FROM {} AS d
                CROSS JOIN (VALUES ('final'), ('all_states')) AS s(session_scope)
                WHERE NOT EXISTS (
                    SELECT 1 FROM {} AS m WHERE m.session_start_date = d.date
                )
            """).format(candidate, sql.Identifier(scope.work_schema, scope.affected_dates_table), candidate))
        cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(candidate))
        fields = sql.SQL(", ").join(sql.Identifier(column.name) for column in cursor.description)
        cursor.execute(sql.SQL("""
            CREATE VIEW {} AS
            SELECT {} FROM {} AS r WHERE NOT {}
            UNION ALL SELECT {} FROM {}
        """).format(composite, fields, old_relations[table], match, fields, candidate), (table,))


def _test_bound_candidate(inspect, dbt_runner, scope, gate, profiles_dir, dbt_env):
    if inspect() != gate:
        raise RuntimeError("검사 전에 후보 관계가 교체되었습니다.")
    # runner는 고정 노드가 성공하면 반환하고 실패하면 예외를 발생시킨다.
    dbt_runner("test", scope, gate.composite_schema, gate.run_id, profiles_dir, dbt_env)
    if inspect() != gate:
        raise RuntimeError("검사 중 관계 교체가 관측되었습니다.")
    return gate


def build_registered_candidate(
    connection, scope, *, candidate_schema, composite_schema, created_schemas, expected_owner,
    run_id, profiles_dir, dbt_env, dbt_runner, target_aliases=None,
) -> _TestedCandidate:
    """고정 dbt 모델과 합성 뷰 검사에 결속된 후보 식별자를 반환한다."""
    if not isinstance(scope, RegisteredPublishScope):
        raise ValueError("등록 대상에서 준비한 게시 범위가 필요합니다.")
    if not isinstance(run_id, str) or not run_id.strip() or "\x00" in run_id:
        raise ValueError("유효한 실행 ID가 필요합니다.")
    _require_idle(connection)
    work_schema = scope.work_schema
    oids = _creation_oids((work_schema, candidate_schema, composite_schema), created_schemas)
    if oids[work_schema] != scope.work_oid:
        raise ValueError("준비한 작업 스키마 OID가 바뀌었습니다.")
    profiles_dir = Path(profiles_dir).resolve()

    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
        _schema_identities(cursor, oids, expected_owner, work_schema)
        if _read_layout(cursor, expected_owner, target_aliases, oids) != scope.layout:
            raise ValueError("준비 이후 등록 대상 식별자가 바뀌었습니다.")
        work = _object_oids(cursor, oids[work_schema], expected_owner, scope.work_relations)
        if work != scope.work_relations:
            raise ValueError("준비한 작업 관계 OID가 바뀌었습니다.")
        _object_oids(cursor, oids[candidate_schema], expected_owner, ())
        _object_oids(cursor, oids[composite_schema], expected_owner, ())
        _lock_tables(cursor, (sql.Identifier(work_schema, table) for table in work))
        if _object_oids(cursor, oids[work_schema], expected_owner, work) != work:
            raise ValueError("잠금을 얻는 동안 작업 관계가 바뀌었습니다.")
        indexes = _work_index_oids(cursor, _relations(cursor, oids[work_schema]), expected_owner)
        if indexes != scope.work_indexes:
            raise ValueError("게시 키 인덱스 OID가 범위 준비 이후 바뀌었습니다.")
        dbt_runner("run", scope, work_schema, run_id, profiles_dir, dbt_env)

    # ClientCursor는 고정 모델 이름을 뷰 정의의 리터럴로 남긴다.
    with connection.transaction(), ClientCursor(connection, row_factory=tuple_row) as cursor:
        cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
        _schema_identities(cursor, oids, expected_owner, candidate_schema)
        layout = _bind_layout(cursor, expected_owner, target_aliases, oids, scope.layout)
        work = _object_oids(cursor, oids[work_schema], expected_owner, (*scope.work_relations, *_INSERT_ORDER))
        _lock_tables(cursor, (sql.Identifier(work_schema, table) for table in work))
        if (_object_oids(cursor, oids[work_schema], expected_owner, work) != work
                or any(work[table] != oid for table, oid in scope.work_relations.items())):
            raise ValueError("범위 준비와 dbt 모델의 관계 OID가 일치하지 않습니다.")
        indexes = _work_index_oids(cursor, _relations(cursor, oids[work_schema]), expected_owner)
        if indexes != scope.work_indexes:
            raise ValueError("게시 키 인덱스 OID가 범위 준비 이후 바뀌었습니다.")
        _object_oids(cursor, oids[candidate_schema], expected_owner, ())
        _object_oids(cursor, oids[composite_schema], expected_owner, ())
        _cut_and_compose(cursor, scope, layout.names, candidate_schema, composite_schema)
        gate = _candidate_witness(cursor, oids, expected_owner, candidate_schema, composite_schema, layout, run_id)

    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
        layout = _bind_layout(cursor, expected_owner, target_aliases, oids, scope.layout)
        _schema_identities(cursor, oids, expected_owner, "")
        _lock_tables(cursor, (sql.Identifier(candidate_schema, table) for table in gate.candidate))
        for table in gate.composite:
            cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(sql.Identifier(composite_schema, table)))

        def inspect():
            return _candidate_witness(
                cursor, oids, expected_owner, candidate_schema, composite_schema, layout, run_id,
            )

        return _test_bound_candidate(inspect, dbt_runner, scope, gate, profiles_dir, dbt_env)


def _candidate_witness(cursor, oids, owner, candidate, composite, layout, run_id):
    _schema_identities(cursor, oids, owner, "")
    tables = _candidate_relations(cursor, oids[candidate], owner)
    if tables.keys() != {*_INSERT_ORDER, "replace_keys"}:
        raise ValueError("증분 후보에는 고정 모델과 replace_keys가 필요합니다.")
    views = _object_oids(cursor, oids[composite], owner, _INSERT_ORDER, "v")
    return _TestedCandidate(
        candidate, oids[candidate], run_id, MappingProxyType(tables),
        composite, oids[composite], MappingProxyType(views), layout,
    )


def publish_tested_candidate(
    connection, tested, *, previous_schema, created_schemas, expected_owner, run_id, target_aliases=None,
):
    """검사를 마친 후보의 OID를 다시 대조한 뒤 등록 증분 커널을 한 번 호출한다.

    호출자가 준비부터 게시까지 해당 DW와 t2 객체를 독점 관리한다. 게시
    커널은 자체 트랜잭션으로 쓰며 HOLD를 호출자에게 그대로 돌려준다.
    """
    if not isinstance(tested, _TestedCandidate):
        raise ValueError("dbt 합성 검사를 마친 후보가 필요합니다.")
    from .pg_incremental_publish import publish_registered_candidate
    _require_idle(connection)
    oids = _creation_oids((tested.schema, tested.composite_schema), created_schemas)
    if (oids[tested.schema], oids[tested.composite_schema]) != (tested.schema_oid, tested.composite_oid):
        raise ValueError("dbt 검사를 마친 스키마 OID가 바뀌었습니다.")
    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
        layout = _bind_layout(cursor, expected_owner, target_aliases, oids, tested.layout)
        _schema_identities(cursor, oids, expected_owner, "")
        _lock_tables(cursor, (sql.Identifier(tested.schema, table) for table in tested.candidate))
        actual = _candidate_witness(
            cursor, oids, expected_owner, tested.schema, tested.composite_schema, layout, tested.run_id,
        )
        if actual != tested:
            raise ValueError("dbt 검사를 마친 후보 관계 OID가 바뀌었습니다.")
    return publish_registered_candidate(
        connection, candidate_schema=tested.schema, previous_schema=previous_schema,
        created_schemas=created_schemas, expected_owner=expected_owner, run_id=run_id,
        target_aliases=target_aliases,
    )

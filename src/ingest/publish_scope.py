"""하루 교체에 필요한 DW 이력과 게시 키를 소유한 작업 스키마에 준비한다."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from jinja2 import Environment, StrictUndefined
from psycopg import sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row

from .pg_publish import _creation_oids, _schema_identities


_DBT = Path(__file__).resolve().parents[2] / "dbt" / "stage2"
_TARGET_TABLES = ("fct_events", "fct_sessions", "session_index", "dim_product_attr_combo")
_PREVIOUS_INDEX = "session_index_previous"
_KEY_HELPERS = {
    "date_sessions": ("date_sessions_session_key_uidx", "session_key"),
    "context_users": ("context_users_key_uidx", "key"),
    "context_sessions": ("context_sessions_session_key_uidx", "session_key"),
}
_INDEX_COLUMNS = sql.SQL(
    "session_key, session_start_date, first_event_ts, last_event_ts, last_event_date, status"
)


@dataclass(frozen=True)
class PreparedPublishScope:
    """작업 스키마에 커밋된 dbt 원천과 교체 범위의 테이블 이름이다."""

    work_schema: str
    processed_date: date
    range_end_date: date
    context_table: str = "publish_context"
    replace_keys_table: str = "replace_keys"
    affected_products_table: str = "affected_products"
    affected_dates_table: str = "affected_dates"
    affected_sessions_table: str = "affected_sessions"
    date_sessions_table: str = "date_sessions"
    context_users_table: str = "context_users"
    context_sessions_table: str = "context_sessions"


def _work_names(scope):
    return {
        "context": scope.context_table, "replace_keys": scope.replace_keys_table,
        "affected_products": scope.affected_products_table, "affected_dates": scope.affected_dates_table,
        "affected_sessions": scope.affected_sessions_table, "previous_index": _PREVIOUS_INDEX,
        "date_sessions": scope.date_sessions_table, "context_users": scope.context_users_table,
        "context_sessions": scope.context_sessions_table,
    }


def _read_relations(cursor, oids, owner, target, work, source_table):
    """읽을 일반 테이블의 소유권과 OID를 확인한다."""
    cursor.execute(
        """
        SELECT n.nspname, c.relname, c.oid,
               c.relkind = 'r' AND c.relpersistence = 'p'
               AND pg_catalog.pg_get_userbyid(c.relowner) = %(owner)s
               AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
               AND n.oid = pg_catalog.to_regnamespace(pg_catalog.quote_ident(n.nspname))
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
        FROM pg_catalog.pg_class AS c
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE (n.oid = %(target_oid)s::oid AND c.relname::text = ANY(%(target_tables)s))
           OR (n.oid = %(work_oid)s::oid AND c.relname = %(source)s)
        """,
        {
            "owner": owner, "target_oid": oids[target], "target_tables": list(_TARGET_TABLES),
            "work_oid": oids[work], "source": source_table,
        },
    )
    rows = cursor.fetchall()
    actual = {(schema, table): oid for schema, table, oid, _ in rows}
    expected = {(target, table) for table in _TARGET_TABLES} | {(work, source_table)}
    if actual.keys() != expected or any(not allowed for _, _, _, allowed in rows):
        raise ValueError("게시 범위의 원천 관계 소유권을 확인할 수 없습니다.")
    return actual


def _model_rules(processed_date, range_end_date):
    """동결된 dbt의 결측 파생 매크로와 세션 상태 식을 그대로 렌더링한다."""
    env = Environment(undefined=StrictUndefined)
    nullable = env.from_string(
        (_DBT / "macros" / "stage2_derived_value.sql").read_text(encoding="utf-8")
    ).module.stage2_nullable
    session_model = (_DBT / "models" / "fct_sessions.sql").read_text(encoding="utf-8")
    # 현재 모델은 상태를 인라인으로 선언하므로 해당 투영만 사용한다.
    status = re.search(r"^    (case\b.*?^    end) as session_status,", session_model, re.M | re.S)
    if status is None:
        raise ValueError("dbt 세션 상태 식을 확인할 수 없습니다.")
    rendered = env.from_string(status[1]).render(
        session_context={"processed_date": processed_date, "range_end_date": range_end_date},
    )
    return nullable, sql.SQL(rendered)


def _build_relations(
    cursor, names, day, nullable, status, *, registered_publish_context_execution=False,
    registered_context_sessions_execution=False,
):
    """영향 키를 먼저 만든 뒤 완전한 세션 단위로 dbt 문맥을 만든다."""
    # 등록 경로의 명시적 bool 선택만 허용하고 잘못된 값은 SQL 실행 전에 거부한다.
    if type(registered_publish_context_execution) is not bool:
        raise ValueError("등록 게시 문맥 실행 선택은 bool이어야 합니다.")

    if type(registered_context_sessions_execution) is not bool:
        raise ValueError("등록 문맥 세션 실행 선택은 bool이어야 합니다.")

    def execute(query, params=None):
        cursor.execute(sql.SQL(query).format(**names), params)

    def index_and_analyze(helper):
        # DISTINCT/UNION의 단일 NULL을 보존하고 다음 소비 전에 이 관계만 분석한다.
        index, column = _KEY_HELPERS[helper]
        cursor.execute(sql.SQL("CREATE UNIQUE INDEX {} ON {} ({}) NULLS NOT DISTINCT").format(
            sql.Identifier(index), names[helper], sql.Identifier(column),
        ))
        cursor.execute(sql.SQL("ANALYZE {}").format(names[helper]))

    execute("""
        SELECT EXISTS (
            SELECT 1 FROM {source}
            WHERE event_date IS DISTINCT FROM %s
               OR data_origin COLLATE pg_catalog."C" IS DISTINCT FROM 'real'
        )
    """, (day,))
    if cursor.fetchone()[0]:
        raise ValueError("staging은 처리일의 real 행만 포함해야 합니다.")

    names["index_columns"] = _INDEX_COLUMNS
    names["status"] = status
    names["product_id"] = sql.SQL(nullable("s.product_id"))
    names["category_id"] = sql.SQL(nullable("s.category_id"))
    names["brand"] = sql.SQL(nullable("s.brand"))
    names["category_code"] = sql.SQL(nullable("s.category_code"))

    execute("""
        CREATE TABLE {previous_index} AS
        SELECT {index_columns} FROM {old_index}
    """)
    execute("""
        CREATE TABLE {affected_sessions} AS
        WITH previous_dates AS (
            SELECT session_key, status, last_event_date::timestamp AT TIME ZONE 'UTC' AS last_event_ts
            FROM {previous_index}
        )
        SELECT session_key COLLATE pg_catalog."C" AS session_key FROM {old_events} WHERE event_date = %(day)s
        UNION
        SELECT session_key COLLATE pg_catalog."C" FROM {source}
        UNION
        SELECT session_key COLLATE pg_catalog."C" FROM previous_dates
        WHERE status COLLATE pg_catalog."C" IS DISTINCT FROM ({status})
    """, {"day": day})

    # 차원 교체에는 영향 세션의 다른 날짜 상품이 섞이지 않도록 D 양쪽만 읽는다.
    names["day_attributes"] = sql.SQL("""
        SELECT ({product_id}) COLLATE pg_catalog."C" AS product_id,
               ({category_id}) COLLATE pg_catalog."C" AS category_id
        FROM (
            SELECT product_id, category_id FROM {old_events} WHERE event_date = %(day)s
            UNION ALL
            SELECT product_id, category_id FROM {source}
        ) AS s
    """).format(**names)
    execute("""
        CREATE TABLE {affected_products} AS
        SELECT DISTINCT product_id FROM ({day_attributes}) AS changed WHERE product_id IS NOT NULL
    """, {"day": day})

    execute("""
        CREATE TABLE {affected_dates} AS
        WITH new_times AS (
            SELECT e.session_key COLLATE pg_catalog."C" AS session_key, e.event_ts_utc
            FROM {old_events} AS e JOIN {affected_sessions} AS a USING (session_key)
            WHERE e.event_date <> %(day)s
            UNION ALL
            SELECT session_key, event_ts_utc FROM {source}
        )
        SELECT %(day)s::date AS date
        UNION
        SELECT p.session_start_date FROM {previous_index} AS p JOIN {affected_sessions} AS a USING (session_key)
        UNION
        SELECT (min(event_ts_utc) AT TIME ZONE 'UTC')::date FROM new_times GROUP BY session_key
    """, {"day": day})

    execute("""
        CREATE TABLE {replace_keys} (
            table_name text COLLATE pg_catalog."C",
            key text COLLATE pg_catalog."C",
            PRIMARY KEY (table_name, key)
        )
    """)
    execute("""
        INSERT INTO {replace_keys} (table_name, key)
        SELECT names.table_name, pg_catalog.to_char(%(day)s::date::timestamp, 'YYYY-MM-DD')
        FROM (VALUES ('dim_date'), ('fct_events')) AS names(table_name)
        UNION ALL
        SELECT names.table_name, pg_catalog.to_char(d.date::timestamp, 'YYYY-MM-DD')
        FROM {affected_dates} AS d
        CROSS JOIN (VALUES ('mart_daily_kpi'), ('mart_funnel_reach'), ('mart_funnel_ordered')) AS names(table_name)
        UNION ALL
        SELECT names.table_name, a.session_key::text
        FROM {affected_sessions} AS a
        CROSS JOIN (VALUES ('fct_sessions'), ('fct_orders'), ('fct_order_items'), ('session_index')) AS names(table_name)
        UNION ALL
        SELECT 'dim_product', product_id::text FROM {affected_products}
        UNION ALL
        SELECT DISTINCT 'dim_product_attr_combo', c.attr_combo_sk::text COLLATE pg_catalog."C"
        FROM {old_combos} AS c JOIN {affected_products} AS p USING (product_id)
        UNION ALL
        SELECT DISTINCT 'dim_category', category_id::text
        FROM ({day_attributes}) AS changed WHERE category_id IS NOT NULL
        UNION ALL
        SELECT 'dim_user', u.user_id::text FROM (
            SELECT e.user_id COLLATE pg_catalog."C" AS user_id
            FROM {old_events} AS e JOIN {affected_sessions} AS a USING (session_key)
            UNION
            SELECT user_id COLLATE pg_catalog."C" FROM {source}
        ) AS u
    """, {"day": day})

    # 날짜 교체와 유효 이벤트 투영을 기존 식으로 재사용한다.
    names["effective"] = sql.SQL("""
            SELECT s.source_event_id, s.event_ts_utc, s.event_date,
                   s.session_key COLLATE pg_catalog."C" AS session_key,
                   s.user_id COLLATE pg_catalog."C" AS user_id,
                   ({product_id}) COLLATE pg_catalog."C" AS product_id,
                   ({category_id}) COLLATE pg_catalog."C" AS category_id,
                   {brand} AS brand, {category_code} AS category_code,
                   s.event_type, s.price, s.quality_flags, s.data_origin, s.user_session
            FROM (
                SELECT source_event_id, event_ts_utc, event_date, session_key, user_id,
                       product_id, category_id, brand, category_code, event_type,
                       price_at_event AS price, quality_flags, data_origin, NULL::text AS user_session
                FROM {old_events} WHERE event_date <> %(day)s
                UNION ALL
                SELECT source_event_id, event_ts_utc, event_date, session_key, user_id,
                       product_id, category_id, brand, category_code, event_type,
                       price, quality_flags, data_origin, user_session
                FROM {source}
            ) AS s
    """).format(**names)

    # 영향일에 시작한 비영향 세션은 이전 인덱스의 귀속이 유지된다.
    execute("""
        CREATE TABLE {date_sessions} AS
        SELECT DISTINCT i.session_key COLLATE pg_catalog."C" AS session_key
        FROM {previous_index} AS i JOIN {affected_dates} AS d ON d.date = i.session_start_date
    """)
    index_and_analyze("date_sessions")

    # 해당 세션 사용자의 전체 이력도 포함해야 첫 주문과 최초 구매를 계산할 수 있다.
    execute("""
        CREATE TABLE {context_users} AS
        WITH effective AS NOT MATERIALIZED ({effective})
        SELECT key FROM {replace_keys} WHERE table_name = 'dim_user'
        UNION
        SELECT e.user_id FROM effective AS e JOIN {date_sessions} AS s USING (session_key)
    """, {"day": day})
    index_and_analyze("context_users")

    if registered_context_sessions_execution:
        # 등록 경로의 context_sessions CTAS 한 문장에만 예산을 적용한다.
        cursor.execute("SELECT pg_catalog.current_setting('statement_timeout')")
        original_context_sessions_statement_timeout = cursor.fetchone()[0]
        cursor.execute("SET LOCAL statement_timeout = '240000ms'")
        cursor.execute(
            "SELECT pg_catalog.current_setting('statement_timeout')::interval = interval '240 seconds'"
        )
        if cursor.fetchone() != (True,):
            raise ValueError("등록 문맥 세션 CTAS의 실행 시간 한도를 확인할 수 없습니다.")

    execute("""
        CREATE TABLE {context_sessions} AS
        WITH effective AS NOT MATERIALIZED ({effective})
        -- 세 조건에서 재사용할 네 키만 한 번 구체화하고 원래 행과 정렬 규칙을 보존한다.
        , effective_keys AS MATERIALIZED (
            SELECT session_key, user_id, product_id, category_id FROM effective
        )
        -- 각 IN 조건을 세미 조인 후보로 두고 UNION으로 중복 세션 키를 제거한다.
        SELECT session_key FROM {affected_sessions}
        UNION
        SELECT session_key FROM {date_sessions}
        UNION
        SELECT e.session_key FROM effective_keys AS e
        WHERE e.user_id IN (SELECT key FROM {context_users})
        UNION
        SELECT e.session_key FROM effective_keys AS e
        WHERE e.product_id IN (SELECT product_id FROM {affected_products})
        UNION
        SELECT e.session_key FROM effective_keys AS e
        WHERE e.category_id IN (SELECT key FROM {replace_keys} WHERE table_name = 'dim_category')
    """, {"day": day})
    if registered_context_sessions_execution:
        # 기존 인덱스/분석 전에 원래 한도를 복원·확인한다. 실패는 기존 롤백으로 전파한다.
        cursor.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(
            sql.Literal(original_context_sessions_statement_timeout),
        ))
        cursor.execute("SELECT pg_catalog.current_setting('statement_timeout')")
        if cursor.fetchone() != (original_context_sessions_statement_timeout,):
            raise ValueError("문맥 세션 CTAS 이후 원래 실행 시간 한도가 복원되지 않았습니다.")
    index_and_analyze("context_sessions")

    # dbt에 넘기는 텍스트 열에는 staging의 기본 정렬 규칙을 보존한다.
    # 처리일은 staging의 원문을 쓰고, 이전 이벤트의 원문은 게시 세션의 고유 키로 붙인다.
    # 게시 세션이 없으면 NULL을 남겨 아래 검사가 거부하도록 한다.
    if registered_publish_context_execution:
        # 등록 게시 문맥 CTAS 한 문장에만 예산을 적용하고 실효 시간을 확인한다.
        cursor.execute("SELECT pg_catalog.current_setting('statement_timeout')")
        original_statement_timeout = cursor.fetchone()[0]
        cursor.execute("SET LOCAL statement_timeout = '240000ms'")
        cursor.execute(
            "SELECT pg_catalog.current_setting('statement_timeout')::interval = interval '240 seconds'"
        )
        if cursor.fetchone() != (True,):
            raise ValueError("등록 게시 문맥 CTAS의 실행 시간 한도를 확인할 수 없습니다.")

    execute("""
        CREATE TABLE {context} AS
        WITH effective AS NOT MATERIALIZED ({effective})
        SELECT e.source_event_id, e.event_ts_utc, e.event_date,
               e.session_key COLLATE pg_catalog."default" AS session_key,
               e.user_id COLLATE pg_catalog."default" AS user_id,
               e.product_id COLLATE pg_catalog."default" AS product_id,
               e.category_id COLLATE pg_catalog."default" AS category_id,
               e.brand, e.category_code, e.event_type,
               e.price, e.quality_flags, e.data_origin,
               CASE WHEN e.event_date = %(day)s THEN e.user_session
                    ELSE published_session.user_session END AS user_session
        FROM effective AS e JOIN {context_sessions} AS s ON s.session_key = e.session_key
        LEFT JOIN {old_sessions} AS published_session
          ON e.event_date IS DISTINCT FROM %(day)s
         AND published_session.session_key COLLATE pg_catalog."C" = e.session_key
    """, {"day": day})
    if registered_publish_context_execution:
        # CTAS 성공 뒤 원래 한도를 복원·확인한 다음 기존 원문 세션 검사를 실행한다.
        # 실패는 그대로 전파하여 기존 트랜잭션의 롤백에 맡긴다.
        cursor.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(
            sql.Literal(original_statement_timeout),
        ))
        cursor.execute("SELECT pg_catalog.current_setting('statement_timeout')")
        if cursor.fetchone() != (original_statement_timeout,):
            raise ValueError("게시 문맥 CTAS 이후 원래 실행 시간 한도가 복원되지 않았습니다.")

    execute("""
        SELECT EXISTS (
            SELECT 1 FROM {context}
            WHERE user_session IS NULL OR data_origin COLLATE pg_catalog."C" IS DISTINCT FROM 'real'
        )
    """)
    if cursor.fetchone()[0]:
        raise ValueError("게시 문맥에 원문 세션 또는 real 출처가 없는 이벤트가 있습니다.")


def prepare_publish_scope(
    connection, *, target_schema: str, work_schema: str, source_table: str,
    processed_date: date, range_end_date: date, created_schemas: Mapping[str, int],
) -> PreparedPublishScope:
    """호출자가 만들고 커밋한 합성 스키마의 게시 범위를 유휴 연결에서 준비한다.

    별도 dbt 연결이 읽을 수 있게 준비 관계를 함께 커밋한다. 호출자는 준비부터
    게시까지 같은 fixture 스키마의 수명을 관리한다.
    """
    if type(processed_date) is not date or type(range_end_date) is not date or processed_date > range_end_date:
        raise ValueError("처리일과 범위 종료일은 순서가 맞는 date 객체여야 합니다.")
    oids = _creation_oids((target_schema, work_schema), created_schemas)
    scope = PreparedPublishScope(work_schema, processed_date, range_end_date)
    work_names = _work_names(scope)
    index_names = {index for index, _ in _KEY_HELPERS.values()}
    if (not isinstance(source_table, str) or not source_table or source_table != source_table.strip()
            or "\x00" in source_table or len(source_table.encode("utf-8")) > 63
            or source_table in work_names.values() or source_table in index_names):
        raise ValueError("유효한 기존 staging 테이블 이름이 필요합니다.")
    if (connection.closed or connection.info.transaction_status != TransactionStatus.IDLE
            or connection.info.pipeline_status != PipelineStatus.OFF):
        raise ValueError("게시 범위 준비에는 별도의 유휴 연결이 필요합니다.")

    nullable, status = _model_rules(processed_date, range_end_date)
    names = {key: sql.Identifier(work_schema, table) for key, table in work_names.items()}
    names.update(
        source=sql.Identifier(work_schema, source_table),
        old_events=sql.Identifier(target_schema, "fct_events"),
        old_sessions=sql.Identifier(target_schema, "fct_sessions"),
        old_index=sql.Identifier(target_schema, "session_index"),
        old_combos=sql.Identifier(target_schema, "dim_product_attr_combo"),
    )
    owner = connection.info.user
    committing = False
    try:
        with connection.cursor(row_factory=tuple_row) as cursor:
            # 여러 준비 쿼리가 같은 시점의 게시 이력을 읽도록 한다.
            if connection.autocommit:
                cursor.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            else:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cursor.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
            _schema_identities(cursor, oids, owner, work_schema)
            relations = _read_relations(cursor, oids, owner, target_schema, work_schema, source_table)
            qualified = sql.SQL(", ").join(
                sql.SQL("ONLY {}").format(sql.Identifier(*name)) for name in sorted(relations)
            )
            cursor.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(qualified))
            _schema_identities(cursor, oids, owner, work_schema)
            if _read_relations(cursor, oids, owner, target_schema, work_schema, source_table) != relations:
                raise ValueError("잠금을 얻는 동안 게시 범위 원천이 바뀌었습니다.")
            _build_relations(cursor, names, processed_date, nullable, status)

            if connection.info.transaction_status != TransactionStatus.INTRANS:
                raise ValueError("작업 관계를 준비한 트랜잭션이 유효하지 않습니다.")
            committing = True
            cursor.execute("COMMIT", prepare=False)
            if cursor.statusmessage != "COMMIT" or connection.info.transaction_status != TransactionStatus.IDLE:
                raise ValueError("작업 관계 준비의 커밋을 확인할 수 없습니다.")
    except BaseException:
        if committing:
            connection.pgconn.finish()
        else:
            try:
                connection.rollback()
                if connection.info.transaction_status != TransactionStatus.IDLE:
                    connection.pgconn.finish()
            except BaseException:
                connection.pgconn.finish()
        raise
    return scope

"""게시 문맥 SQL의 구조와 고정 fixture에서의 의미를 확인한다."""
import re
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal

import duckdb
import pytest
from psycopg import sql

from ingest import publish_scope


DAY = date(2019, 10, 2)
PREVIOUS_DAY = date(2019, 10, 1)
HISTORY_DAY = date(2019, 9, 30)
KEY_HELPERS = ("date_sessions", "context_users", "context_sessions")


def context_ctas_name(query):
    match = re.search(r'CREATE TABLE "t2_fixture_work"\."([^"]+)" AS', query)
    if match and match[1] in (*KEY_HELPERS, "publish_context"):
        return match[1]


class Capture:
    """실제 SQL 조립 함수를 사용하고 네트워크 cursor만 대역으로 둔다."""

    def __init__(self, context_check=None):
        self.queries = []
        self.context_check = context_check

    def execute(self, statement, params=None):
        self.queries.append(statement.as_string())

    def fetchone(self):
        query = self.queries[-1]
        if self.context_check and '"publish_context"' in query:
            return self.context_check(query)
        return (False,)


def build_relations(cursor):
    names = {key: sql.Identifier('t2_fixture_work', value) for key, value in {
        'context':'publish_context', 'replace_keys':'replace_keys',
        'affected_products':'affected_products', 'affected_dates':'affected_dates',
        'affected_sessions':'affected_sessions', 'previous_index':'session_index_previous',
        **{name: name for name in KEY_HELPERS},
    }.items()}
    names.update({
        'source':sql.Identifier('t2_fixture_source','current_d'),
        'old_events':sql.Identifier('t2_fixture_core','fct_events'),
        'old_sessions':sql.Identifier('t2_fixture_core','fct_sessions'),
        'old_combos':sql.Identifier('t2_fixture_core','dim_product_attr_combo'),
        'old_index':sql.Identifier('t2_fixture_ops','session_index'),
    })
    nullable, status = publish_scope._model_rules(DAY, date(2019, 10, 31))
    publish_scope._build_relations(cursor, names, DAY, nullable, status)


def generated_context_queries():
    cursor = Capture()
    build_relations(cursor)
    return {
        name: query for query in cursor.queries if (name := context_ctas_name(query))
    }


def test_context_has_no_correlated_session_lookup():
    text = generated_context_queries()["publish_context"]
    assert not re.search(r'ELSE\s*\(\s*SELECT\s+\w+\.user_session', text, re.I)
    assert 'LEFT JOIN "t2_fixture_core"."fct_sessions"' in text


# 렌더링 기준 SQL을 파일 의존 없이 보존한다. \x20은 원본 행 끝 공백이다.
ORIGINAL_CONTEXT_SQL = """
        CREATE TABLE "t2_fixture_work"."publish_context" AS
        WITH effective AS NOT MATERIALIZED (
            SELECT s.source_event_id, s.event_ts_utc, s.event_date,
                   s.session_key COLLATE pg_catalog."C" AS session_key,
                   s.user_id COLLATE pg_catalog."C" AS user_id,
                   (
    case when (s.product_id) ~ '^[[:space:]]*$' then null else s.product_id end) COLLATE pg_catalog."C" AS product_id,
                   (
    case when (s.category_id) ~ '^[[:space:]]*$' then null else s.category_id end) COLLATE pg_catalog."C" AS category_id,
\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20\x20
    case when (s.brand) ~ '^[[:space:]]*$' then null else s.brand end AS brand,\x20
    case when (s.category_code) ~ '^[[:space:]]*$' then null else s.category_code end AS category_code,
                   s.event_type, s.price, s.quality_flags, s.data_origin, s.user_session
            FROM (
                SELECT source_event_id, event_ts_utc, event_date, session_key, user_id,
                       product_id, category_id, brand, category_code, event_type,
                       price_at_event AS price, quality_flags, data_origin, NULL::text AS user_session
                FROM "t2_fixture_core"."fct_events" WHERE event_date <> %(day)s
                UNION ALL
                SELECT source_event_id, event_ts_utc, event_date, session_key, user_id,
                       product_id, category_id, brand, category_code, event_type,
                       price, quality_flags, data_origin, user_session
                FROM "t2_fixture_source"."current_d"
            ) AS s
        ), date_sessions AS (
            SELECT i.session_key COLLATE pg_catalog."C" AS session_key
            FROM "t2_fixture_work"."session_index_previous" AS i JOIN "t2_fixture_work"."affected_dates" AS d ON d.date = i.session_start_date
        ), context_users AS (
            SELECT key FROM "t2_fixture_work"."replace_keys" WHERE table_name = 'dim_user'
            UNION
            SELECT e.user_id FROM effective AS e JOIN date_sessions AS s USING (session_key)
        ), context_sessions AS (
            SELECT session_key FROM "t2_fixture_work"."affected_sessions"
            UNION
            SELECT session_key FROM date_sessions
            UNION
            SELECT e.session_key FROM effective AS e
            WHERE e.user_id IN (SELECT key FROM context_users)
               OR e.product_id IN (SELECT product_id FROM "t2_fixture_work"."affected_products")
               OR e.category_id IN (SELECT key FROM "t2_fixture_work"."replace_keys" WHERE table_name = 'dim_category')
        )
        SELECT e.source_event_id, e.event_ts_utc, e.event_date,
               e.session_key COLLATE pg_catalog."default" AS session_key,
               e.user_id COLLATE pg_catalog."default" AS user_id,
               e.product_id COLLATE pg_catalog."default" AS product_id,
               e.category_id COLLATE pg_catalog."default" AS category_id,
               e.brand, e.category_code, e.event_type,
               e.price, e.quality_flags, e.data_origin,
               CASE WHEN e.event_date = %(day)s THEN e.user_session ELSE (
                   SELECT s.user_session FROM "t2_fixture_core"."fct_sessions" AS s WHERE s.session_key = e.session_key
               ) END AS user_session
        FROM effective AS e JOIN context_sessions AS s USING (session_key)
\x20\x20\x20\x20
"""


def event(event_id, day, session_key, user_id, product_id, category_id, *,
          brand="브랜드", category_code="electronics.phone", event_type="view",
          price=Decimal("12.34"), quality_flags=None):
    return (
        event_id, datetime(day.year, day.month, day.day, 12, tzinfo=timezone.utc), day,
        session_key, user_id, product_id, category_id, brand, category_code, event_type,
        price, quality_flags, "real",
    )


OLD_EVENTS = (
    event("prior-raw", PREVIOUS_DAY, "affected", "u-affected", "old-p", "old-c"),
    event("replaced", DAY, "affected", "u-affected", "stale-p", "stale-c"),
    event("removed", DAY, "removed", "u-removed", "stale-p", "stale-c"),
    event("date-anchor", PREVIOUS_DAY, "date-anchor", "u-date", "date-p", "date-c"),
    event("date-user-history", HISTORY_DAY, "date-history", "u-date", "history-p", "history-c"),
    event("user-history", HISTORY_DAY, "user-history", "u-affected", "user-p", "user-c"),
    event("product-match", HISTORY_DAY, "product-history", "u-product", "p-hit", "product-c"),
    event("product-companion", PREVIOUS_DAY, "product-history", "u-product", "other-p", "other-c"),
    event("category-match", HISTORY_DAY, "category-history", "u-category", "category-p", "c-hit"),
    event("category-companion", PREVIOUS_DAY, "category-history", "u-category", "other-p", "other-c"),
    event("multi-match", HISTORY_DAY, "multi-history", "u-affected", "p-hit", "c-hit"),
    event("missing-old", PREVIOUS_DAY, "missing", "u-missing", "p-hit", "missing-c"),
    event("unrelated", HISTORY_DAY, "unrelated", "u-other", "other-p", "other-c"),
    event("case-different", HISTORY_DAY, "case-different", "U-DATE", "P-HIT", "C-HIT"),
)
CURRENT_EVENTS = (
    event("current-raw", DAY, "affected", "u-affected", "p-hit", "c-hit",
          event_type="purchase", price=Decimal("3.25"), quality_flags=["fixture"]) + ("  신규 Ω  ",),
    event("new-only", DAY, "new", "u-new", " \t", "\n", brand="  ", category_code="\t",
          price=None) + ("신규만",),
)
OLD_SESSIONS = {
    "affected": " \t이전 원문 É  ",
    "removed": "삭제된 이전 원문",
    "date-anchor": "영향일 세션",
    "date-history": "영향일 사용자 이력",
    "user-history": "영향 사용자 이력",
    "product-history": "상품 이력",
    "category-history": "카테고리 이력",
    "multi-history": "복수 조건 이력",
    "unrelated": "비관련 원문",
    "case-different": "대소문자를 구별하는 원문",
}
SESSION_STARTS = (
    ("affected", PREVIOUS_DAY), ("date-anchor", PREVIOUS_DAY),
    ("date-history", HISTORY_DAY), ("unrelated", HISTORY_DAY),
)
AFFECTED_DATES = {DAY, PREVIOUS_DAY}
AFFECTED_SESSIONS = {"affected", "new", "removed"}
AFFECTED_PRODUCTS = {"p-hit"}
REPLACE_KEYS = {("dim_user", "u-affected"), ("dim_user", "u-new"), ("dim_category", "c-hit")}

EVENT_COLUMNS = (
    "source_event_id", "event_ts_utc", "event_date", "session_key", "user_id",
    "product_id", "category_id", "brand", "category_code", "event_type",
    "price", "quality_flags", "data_origin", "user_session",
)


def dialect_sql(query):
    # 테스트 전용. DuckDB의 기본 바이너리 비교로 이 fixture의 C 동등 비교를 검사한다.
    query = query.replace(' COLLATE pg_catalog."C"', "")
    # 테스트 전용. PostgreSQL 출력 열의 기본 collation 선언은 DuckDB에서 생략한다.
    query = query.replace(' COLLATE pg_catalog."default"', "")
    # 테스트 전용. psycopg의 일자 인자를 고정 fixture의 DuckDB DATE 리터럴로 치환한다.
    return query.replace("%(day)s", f"DATE '{DAY.isoformat()}'")


def load_fixture(db):
    for schema in ("t2_fixture_work", "t2_fixture_core", "t2_fixture_source"):
        db.execute(f"CREATE SCHEMA {schema}")

    def load(table, columns, rows):
        db.execute(f"CREATE TABLE {table} ({columns})")
        placeholders = ", ".join("?" for _ in rows[0])
        db.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)

    event_columns = """
        source_event_id VARCHAR, event_ts_utc TIMESTAMPTZ, event_date DATE, session_key VARCHAR,
        user_id VARCHAR, product_id VARCHAR, category_id VARCHAR, brand VARCHAR,
        category_code VARCHAR, event_type VARCHAR, {price_column} DECIMAL(14, 2),
        quality_flags VARCHAR[], data_origin VARCHAR
    """
    load("t2_fixture_core.fct_events", event_columns.format(price_column="price_at_event"), OLD_EVENTS)
    load("t2_fixture_source.current_d",
         event_columns.format(price_column="price") + ", user_session VARCHAR", CURRENT_EVENTS)
    load("t2_fixture_core.fct_sessions", "session_key VARCHAR PRIMARY KEY, user_session VARCHAR",
         list(OLD_SESSIONS.items()))
    load("t2_fixture_work.session_index_previous", "session_key VARCHAR, session_start_date DATE",
         SESSION_STARTS)
    load("t2_fixture_work.affected_dates", "date DATE", [(day,) for day in sorted(AFFECTED_DATES)])
    load("t2_fixture_work.affected_sessions", "session_key VARCHAR",
         [(key,) for key in sorted(AFFECTED_SESSIONS, key=repr)])
    load("t2_fixture_work.affected_products", "product_id VARCHAR",
         [(key,) for key in sorted(AFFECTED_PRODUCTS, key=repr)])
    load("t2_fixture_work.replace_keys", "table_name VARCHAR, key VARCHAR", sorted(REPLACE_KEYS, key=repr))


def expected_context():
    # SQL을 실행하지 않고 fixture에서 세션별 이력과 최종 출력 행을 계산한다.
    events_by_session = {}
    effective = [row + (None,) for row in OLD_EVENTS if row[2] != DAY] + list(CURRENT_EVENTS)
    for row in effective:
        event_data = dict(zip(EVENT_COLUMNS, row, strict=True))
        for column in ("product_id", "category_id", "brand", "category_code"):
            if not (event_data[column] or "").strip():
                event_data[column] = None
        events_by_session.setdefault(event_data["session_key"], []).append(event_data)

    date_sessions = {key for key, start in SESSION_STARTS if start in AFFECTED_DATES}
    users = {key for table, key in REPLACE_KEYS if table == "dim_user"}
    # SQL 동등조인은 NULL 키를 매치하지 않는다.
    users.update(
        row["user_id"]
        for key in date_sessions - {None}
        for row in events_by_session.get(key, ())
    )
    categories = {key for table, key in REPLACE_KEYS if table == "dim_category"}
    selected_sessions = AFFECTED_SESSIONS | date_sessions

    def selected_by_membership(row):
        return any(
            row[column] is not None and row[column] in keys
            for column, keys in (
                ("user_id", users), ("product_id", AFFECTED_PRODUCTS), ("category_id", categories),
            )
        )

    output = []
    for key, rows in events_by_session.items():
        if key is None or (key not in selected_sessions and not any(map(selected_by_membership, rows))):
            continue
        for row in rows:
            if row["event_date"] != DAY:
                row["user_session"] = OLD_SESSIONS.get(key)
            output.append(tuple(row[column] for column in EVENT_COLUMNS))
    return output


def context_rows(db, *queries):
    for query in queries:
        db.execute(dialect_sql(query))
    result = db.execute('SELECT * FROM "t2_fixture_work"."publish_context"')
    assert tuple(column[0] for column in result.description) == EVENT_COLUMNS
    return result.fetchall()


def row_multiset(rows):
    # 배열 내부 순서와 행의 출현 횟수를 보존한다.
    return Counter(tuple(tuple(value) if isinstance(value, list) else value for value in row) for row in rows)


def test_context_matches_original_and_python_fixture():
    with duckdb.connect(":memory:") as db:
        load_fixture(db)
        original = context_rows(db, ORIGINAL_CONTEXT_SQL)
        db.execute('DROP TABLE "t2_fixture_work"."publish_context"')
        generated = context_rows(db, *generated_context_queries().values())

    assert row_multiset(original) == row_multiset(generated) == row_multiset(expected_context())
    raw_sessions = {row[0]: row[-1] for row in generated}
    assert raw_sessions == {
        "prior-raw": " \t이전 원문 É  ",
        "current-raw": "  신규 Ω  ",
        "new-only": "신규만",
        "date-anchor": "영향일 세션",
        "date-user-history": "영향일 사용자 이력",
        "user-history": "영향 사용자 이력",
        "product-match": "상품 이력",
        "product-companion": "상품 이력",
        "category-match": "카테고리 이력",
        "category-companion": "카테고리 이력",
        "multi-match": "복수 조건 이력",
        "missing-old": None,
    }


def test_context_rejects_missing_old_session_after_ctas():
    class FixtureCursor(Capture):
        def execute(self, statement, params=None):
            super().execute(statement, params)
            query = self.queries[-1]
            if context_ctas_name(query):
                db.execute(dialect_sql(query))

    with duckdb.connect(":memory:") as db:
        load_fixture(db)
        cursor = FixtureCursor(lambda query: db.execute(dialect_sql(query)).fetchone())
        with pytest.raises(ValueError, match="게시 문맥에 원문 세션 또는 real 출처가 없는 이벤트"):
            build_relations(cursor)

        assert db.execute(
            'SELECT source_event_id FROM "t2_fixture_work"."publish_context" WHERE user_session IS NULL'
        ).fetchall() == [("missing-old",)]

    assert context_ctas_name(cursor.queries[-2]) == "publish_context"
    assert re.search(r"\bWHERE\s+user_session\s+IS\s+NULL\b", cursor.queries[-1], re.I)

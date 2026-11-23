"""합성 DW로 게시 범위 SQL을 실행하고 PostgreSQL 전용 경계를 대역으로 검사한다."""

import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import duckdb
import pytest
from psycopg.pq import PipelineStatus, TransactionStatus


TARGET = "t2_" + "a" * 32
WORK = "t2_" + "b" * 32
D = date(2019, 10, 3)
END = date(2019, 10, 4)
OIDS = {TARGET: 100, WORK: 200}
RELATIONS = [
    (TARGET, "fct_events", 101, True),
    (TARGET, "fct_sessions", 102, True),
    (TARGET, "session_index", 103, True),
    (TARGET, "dim_product_attr_combo", 104, True),
    (WORK, "current_d", 201, True),
]


class ScopeConnection:
    """PostgreSQL 카탈로그와 잠금은 대역으로 처리하고 관계 SQL은 DuckDB로 실행한다."""

    autocommit = False
    closed = False

    def __init__(self, db):
        self.db = db
        self.info = SimpleNamespace(
            user="fixture_owner", pipeline_status=PipelineStatus.OFF,
            transaction_status=TransactionStatus.IDLE,
        )
        self.pgconn = SimpleNamespace(finish=self.finish)
        self.statements = []
        self.catalog = RELATIONS.copy()
        self.schema_rows = [(name, oid, self.info.user, "elp-stage2-owned") for name, oid in OIDS.items()]
        self.commits = 0
        self.rollbacks = 0
        self.fail_on = None

    def finish(self):
        self.closed = True

    def cursor(self, *, row_factory):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def execute(self, statement, params=None, **_):
        query = statement if isinstance(statement, str) else statement.as_string()
        query = query.strip()
        self.statements.append(query)
        self.result = []
        if self.fail_on and query.startswith(self.fail_on):
            raise RuntimeError("합성 DDL 실패")
        if query.startswith(("SET TRANSACTION", "BEGIN ISOLATION LEVEL")):
            self.db.begin()
            self.info.transaction_status = TransactionStatus.INTRANS
        elif query.startswith(("SET LOCAL", "LOCK TABLE")):
            pass
        elif "FROM pg_catalog.pg_namespace AS n" in query:
            self.result = self.schema_rows
        elif "FROM pg_catalog.pg_class AS c" in query:
            self.result = self.catalog
        elif query == "COMMIT":
            self.db.commit()
            self.commits += 1
            self.statusmessage = "COMMIT"
            self.info.transaction_status = TransactionStatus.IDLE
        else:
            # PG의 nullable 고유성 선언은 원문에서 확인하고 DuckDB 대역에서만 변환한다.
            # 이 변환은 PostgreSQL NULL 인덱스 의미나 통계 동작의 검증이 아니다.
            if query.startswith("CREATE UNIQUE INDEX "):
                assert query.endswith(" NULLS NOT DISTINCT")
                query = query.removesuffix(" NULLS NOT DISTINCT")
            # 전송 매개변수, C 정렬 지정, 날짜 포맷 함수의 문법만 변환한다.
            query = re.sub(r"%\((\w+)\)s", r"$\1", query).replace("%s", "?")
            query = re.sub(r' COLLATE pg_catalog."(?:C|default)"', "", query)
            query = query.replace("pg_catalog.to_char", "strftime").replace("'YYYY-MM-DD'", "'%Y-%m-%d'")
            self.result = self.db.execute(query, params).fetchall() if params else self.db.execute(query).fetchall()
        return self

    def fetchone(self):
        return self.result[0]

    def fetchall(self):
        return self.result

    def rollback(self):
        self.db.rollback()
        self.rollbacks += 1
        self.info.transaction_status = TransactionStatus.IDLE


@pytest.fixture
def dw(tmp_path):
    """교체일 전후의 이벤트와 상태를 가진 고립된 합성 게시본을 제공한다."""
    with duckdb.connect(":memory:", config={"temp_directory": str(tmp_path / "spill")}) as db:
        db.execute("SET TimeZone = 'America/Los_Angeles'")
        db.execute(f"CREATE SCHEMA {TARGET}")
        db.execute(f"CREATE SCHEMA {WORK}")
        events = """
            source_event_id TEXT, event_ts_utc TIMESTAMPTZ, event_date DATE,
            session_key TEXT, user_id TEXT, product_id TEXT, category_id TEXT,
            event_type TEXT, quality_flags TEXT[], data_origin TEXT, brand TEXT, category_code TEXT
        """
        db.execute(f"CREATE TABLE {TARGET}.fct_events ({events}, price_at_event DECIMAL(30,12))")
        db.execute(f"CREATE TABLE {WORK}.current_d ({events}, price DECIMAL(30,12), user_session TEXT)")
        db.execute(f"CREATE TABLE {TARGET}.fct_sessions (session_key TEXT, user_id TEXT, user_session TEXT)")
        db.execute(f"""
            CREATE TABLE {TARGET}.session_index (
                session_key TEXT, session_start_date DATE, first_event_ts TIMESTAMPTZ,
                last_event_ts TIMESTAMPTZ, last_event_date DATE, status TEXT
            )
        """)
        db.execute(f"CREATE TABLE {TARGET}.dim_product_attr_combo (product_id TEXT, attr_combo_sk TEXT)")
        yield db, ScopeConnection(db)


def _old(db, key, user, raw_session, status, *observations):
    """관측 튜플은 ID, UTC 일, 상품, 카테고리, 유형, 코드 순서다."""
    db.execute(f"INSERT INTO {TARGET}.fct_sessions VALUES (?, ?, ?)", [key, user, raw_session])
    def october_day(day):
        return date(2019, 10, 1) + timedelta(days=day - 1)

    first = october_day(min(item[1] for item in observations))
    last = october_day(max(item[1] for item in observations))
    db.execute(f"""
        INSERT INTO {TARGET}.session_index
        VALUES (?, ?, ?::DATE::TIMESTAMP AT TIME ZONE 'UTC',
                ?::DATE::TIMESTAMP AT TIME ZONE 'UTC', ?, ?)
    """, [key, first, first, last, last, status])
    for event_id, day, product, category, event_type, code in observations:
        db.execute(f"""
            INSERT INTO {TARGET}.fct_events
            VALUES (?, ?::DATE::TIMESTAMP AT TIME ZONE 'UTC', ?, ?, ?, ?, ?, ?, ['observed'],
                    'real', ' old brand ', ?, 12.345678901234)
        """, [event_id, october_day(day), october_day(day), key, user, product, category, event_type, code])


def _new(db, *, day=D, origin="real"):
    db.execute(f"""
        INSERT INTO {WORK}.current_d
        VALUES ('new-a', ?::DATE::TIMESTAMP AT TIME ZONE 'UTC', ?, 'a', ' user a ',
                ' new product ', ' \t\n ', 'view', ['kept'], ?, ' \t ', ' New.Code ',
                98.765432109876, 'a|raw ')
    """, [day, day, origin])


def _prepare(connection, *, end=END, oids=OIDS):
    from ingest.publish_scope import prepare_publish_scope

    return prepare_publish_scope(
        connection, target_schema=TARGET, work_schema=WORK, source_table="current_d",
        processed_date=D, range_end_date=end, created_schemas=oids,
    )


def test_publish_scope_replaces_day_and_closes_context_by_session_and_user(dw):
    """삭제 전용 키, 상태 전이, 완전한 세션과 날짜 기여자의 과거 주문을 보존한다."""
    db, conn = dw
    _old(db, "a", " user a ", "a|raw ", "final",
         ("a-before", 1, "other", "cat", "view", " old.code "),
         ("a-former-d", 3, " gone product ", "cat", "purchase", "former.code"))
    _old(db, "gone", " gone user ", "raw|gone", "open",
         ("gone-d", 3, " gone product ", "cat", "purchase", "former.code"))
    _old(db, "moved", "moved-user", "move|raw", "open",
         ("moved-from", 3, "moved-product", "moved-cat", "purchase", "moved.from"),
         ("moved-to", 4, "moved-product", "moved-cat", "view", "moved.to"))
    _old(db, "b", "b-user", "b|original ", "final",
         ("b-start", 1, "b-else", "b-cat", "view", "b"),
         ("b-tail", 2, "b-else", "b-cat", "purchase", "b"))
    # B의 첫 주문은 영향날짜 밖에 있으며, 이전 세션을 온전히 포함해야 한다.
    _old(db, "b-first", "b-user", "first", "final",
         ("b-first-order", 0, "old-b", "old-b-cat", "purchase", "b"))
    _old(db, "status-only", "status-user", "status", "open",
         ("status-old", 2, "status-product", "status-cat", "view", "status"))
    _old(db, "by-product", "p-user", "p", "open",
         ("p-start", 5, "different", "different", "view", "d"),
         ("p-match", 6, " new product ", "different", "view", "d"))
    _old(db, "by-category", "c-user", "c", "open",
         ("c-start", 5, "different", "other-c", "view", "d"),
         ("c-match", 6, "different", "cat", "view", "older.code"))
    _old(db, "unrelated", "unrelated-user", "u", "open",
         ("unrelated", 5, "unrelated", "unrelated", "view", "u"))
    db.execute(f"INSERT INTO {TARGET}.dim_product_attr_combo VALUES (' gone product ', 'old-sk'), ('different', 'skip')")
    _new(db)

    scope = _prepare(conn)

    assert (scope.work_schema, scope.processed_date, scope.range_end_date) == (WORK, D, END)
    assert conn.commits == 1 and conn.rollbacks == 0
    assert set(db.execute(f"SELECT session_key FROM {WORK}.{scope.affected_sessions_table}").fetchall()) == {
        ("a",), ("gone",), ("moved",), ("status-only",),
    }
    assert set(db.execute(f"SELECT product_id FROM {WORK}.{scope.affected_products_table}").fetchall()) == {
        (" gone product ",), (" new product ",), ("moved-product",),
    }
    assert db.execute(f"SELECT date FROM {WORK}.{scope.affected_dates_table} ORDER BY date").fetchall() == [
        (date(2019, 10, day),) for day in (1, 2, 3, 4)
    ]
    events = {row[0]: row[1:] for row in db.execute(f"""
        SELECT source_event_id, user_session, brand, category_code, category_id, price,
               quality_flags, event_ts_utc AT TIME ZONE 'UTC'
        FROM {WORK}.{scope.context_table}
    """).fetchall()}
    assert events.keys() == {
        "a-before", "new-a", "moved-to", "b-start", "b-tail", "b-first-order",
        "status-old", "p-start", "p-match", "c-start", "c-match",
    }
    assert events["a-before"] == (
        "a|raw ", " old brand ", " old.code ", "cat", Decimal("12.345678901234"),
        ["observed"], datetime(2019, 10, 1),
    )
    assert events["b-tail"][0] == "b|original "
    assert events["new-a"] == (
        "a|raw ", None, " New.Code ", None, Decimal("98.765432109876"),
        ["kept"], datetime(2019, 10, 3),
    )
    keys = set(db.execute(f"SELECT table_name, key FROM {WORK}.{scope.replace_keys_table}").fetchall())
    assert ("dim_user", " gone user ") in keys
    assert ("dim_user", "b-user") not in keys
    assert ("dim_category", "cat") in keys
    assert ("dim_product", " gone product ") in keys
    assert ("dim_product_attr_combo", "old-sk") in keys
    assert ("dim_product_attr_combo", "skip") not in keys
    for table in ("fct_sessions", "fct_orders", "fct_order_items", "session_index"):
        assert (table, "gone") in keys
        assert (table, "status-only") in keys
        assert (table, "b") not in keys
    for table in ("dim_date", "fct_events"):
        assert {key for name, key in keys if name == table} == {"2019-10-03"}
    for table in ("mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered"):
        assert {key for name, key in keys if name == table} == {
            "2019-10-01", "2019-10-02", "2019-10-03", "2019-10-04",
        }
    assert "dim_time" not in {name for name, _ in keys}
    assert db.execute(f"SELECT count(*) FROM {WORK}.session_index_previous").fetchone() == (9,)
    assert db.execute(f"SELECT status FROM {WORK}.session_index_previous WHERE session_key='a'").fetchone() == ("final",)
    assert db.execute(f"SELECT count(*) FROM {TARGET}.fct_events WHERE event_date = ?", [D]).fetchone() == (3,)
    assert all(statement.startswith(f'CREATE TABLE "{WORK}".')
               for statement in conn.statements if statement.startswith("CREATE TABLE"))


@pytest.mark.parametrize(("day", "origin"), [(date(2019, 10, 2), "real"), (None, "real"), (D, "synthetic"), (D, None)])
def test_publish_scope_rejects_invalid_current_d(dw, day, origin):
    """타 날짜나 real 외 staging 행이 있으면 결과를 만들기 전에 실패한다."""
    db, conn = dw
    _new(db, day=day, origin=origin)

    with pytest.raises(ValueError):
        _prepare(conn)

    assert conn.rollbacks == 1 and conn.commits == 0
    assert not any(statement.startswith("CREATE TABLE") for statement in conn.statements)


def test_publish_scope_rolls_back_partial_work(dw):
    """비어 있는 첫 게시도 처리하며 중간 DDL 실패 시 준비 관계를 함께 롤백한다."""
    db, conn = dw
    conn.fail_on = f'CREATE TABLE "{WORK}"."replace_keys"'

    with pytest.raises(RuntimeError, match="합성 DDL 실패"):
        _prepare(conn)

    assert conn.rollbacks == 1 and conn.commits == 0
    assert db.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = ?", [WORK]).fetchall() == [
        ("current_d",)
    ]
    assert db.execute(f"SELECT count(*) FROM {TARGET}.session_index").fetchone() == (0,)


@pytest.mark.parametrize("defect", ["unrecorded", "marker", "relation"])
def test_publish_scope_guards_created_schemas_and_relations(dw, defect):
    """생성 기록, 표식 또는 일반 소유 테이블 확인이 실패하면 work에 쓰지 않는다."""
    _, conn = dw
    oids = OIDS
    if defect == "unrecorded":
        oids = {WORK: OIDS[WORK]}
    elif defect == "marker":
        conn.schema_rows[0] = (TARGET, OIDS[TARGET], conn.info.user, None)
    else:
        conn.catalog[0] = (*RELATIONS[0][:3], False)

    with pytest.raises(ValueError):
        _prepare(conn, oids=oids)

    assert not any(statement.startswith("CREATE TABLE") for statement in conn.statements)
    assert conn.commits == 0

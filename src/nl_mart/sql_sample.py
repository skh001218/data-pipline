"""Run statically allowed SQL against a fresh, owned synthetic SQLite fixture."""

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from time import monotonic

from generalization.source_v2.mart_candidate_gate import FailedMartCandidate, gate_candidate_grain

from .sql_allowlist import FUNCTIONS, TABLES, Select, SqlRejected, parse_select


START = "2026-11-01 00:00:00"
END = "2026-12-01 00:00:00"
COLUMNS = ("month", "revenue", "unique_customers", "order_count", "unique_share")
ORDERS = (
    (1, 10, "2026-10-31 23:59:59", "paid", 1200),
    (2, 20, START, "paid", 400),
    (3, 20, "2026-11-02 12:00:00", "paid", 550),
    (4, 30, "2026-11-30 00:00:00", "paid", 650),
    (5, 40, "2026-11-30 23:59:59", "paid", 700),
    (6, 50, "2026-11-15 01:00:00", "cancelled", 900),
    (7, 60, END, "paid", 1600),
)
TAGS = ((2, "a"), (2, "b"), (3, "a"), (4, "a"), (5, "a"))
SCHEMA = """
CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL,
  occurred_at TEXT NOT NULL, status TEXT NOT NULL, amount_minor INTEGER NOT NULL);
CREATE TABLE order_tags (order_id INTEGER NOT NULL, tag TEXT NOT NULL);
"""
MAX_PLAN_ROWS = 128
MAX_PLAN_COST = 25_000
MAX_RESULT_ROWS = 4
MAX_VM_STEPS = 50_000
TIMEOUT = 0.25


type Row = tuple[str, int, int, int, float]


@dataclass(frozen=True)
class Plan:
    rows: int
    cost: int


@dataclass(frozen=True)
class Sample:
    rows: tuple[Row, ...]
    plans: tuple[Plan, Plan]
    joins: tuple[str, ...]


def _authorize(action, arg1, arg2, schema, unused_context):
    if action == sqlite3.SQLITE_SELECT:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_READ and arg1 in TABLES:
        if (schema == "main" and arg2 in TABLES[arg1]) or (schema in (None, "main") and arg2 == ""):
            return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and arg2 in FUNCTIONS:
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _plan(db: sqlite3.Connection, sql: str, parsed: Select) -> Plan:
    rows, work = parsed.bounds({"orders": len(ORDERS), "order_tags": len(TAGS)})
    if rows > MAX_PLAN_ROWS:
        raise SqlRejected("plan_rows")
    # SQLite has no native cost estimate. VDBE instruction count scales the
    # conservative scan/join work estimate from the parsed, bounded fixture.
    instructions = db.execute("EXPLAIN " + sql).fetchall()
    cost = len(instructions) * work
    if not instructions or cost > MAX_PLAN_COST:
        raise SqlRejected("plan_cost")
    return Plan(rows, cost)


def _sample_rows(db: sqlite3.Connection, sql: str) -> tuple[Row, ...]:
    cursor = db.execute(sql)
    records = tuple(cursor.fetchmany(MAX_RESULT_ROWS + 1))
    if not 1 <= len(records) <= MAX_RESULT_ROWS:
        raise SqlRejected("result_rows")
    if tuple(column[0].lower() for column in cursor.description) != COLUMNS:
        raise SqlRejected("result_columns")
    for month, revenue, unique, count, share in records:
        if (month != START[:7] or type(revenue) is not int or type(unique) is not int
                or type(count) is not int or type(share) not in (float, int)):
            raise SqlRejected("result_grain_or_null")
        if not 0 <= unique <= count or not 0 <= share <= 1:
            raise SqlRejected("result_invariant", "고유 수 ≤ 행 수, 비율 범위 0~1")
    keys = tuple((row[0],) for row in records)
    if isinstance(gate_candidate_grain(keys, on_unique=len), FailedMartCandidate):
        raise SqlRejected("duplicate_grain")
    return records


def _source_total() -> Row:
    start, end = datetime.fromisoformat(START), datetime.fromisoformat(END)
    orders = [row for row in ORDERS if start <= datetime.fromisoformat(row[2]) < end and row[3] == "paid"]
    unique = len({row[1] for row in orders})
    return start.strftime("%Y-%m"), sum(row[4] for row in orders), unique, len(orders), unique / len(orders)


def _check(primary: tuple[Row, ...], cross: tuple[Row, ...]) -> None:
    expected = _source_total()
    if primary != cross or primary != (expected,):
        differences = []
        if len(primary) == len(cross) == 1:
            for column, observed, reference, direct in zip(COLUMNS, primary[0], cross[0], expected, strict=True):
                if observed != direct or reference != direct:
                    differences.append(f"{column} 후보={observed}, 교차={reference}, 원본={direct}")
        raise SqlRejected("sample_difference", " · ".join(differences))


def validate_sample(primary: bytes, cross: bytes) -> Sample:
    # Parse both before any DB contact, including when the second input fails.
    parsed = (parse_select(primary), parse_select(cross))
    if any(statement.columns != COLUMNS for statement in parsed):
        raise SqlRejected("result_columns")
    if parsed[0] == parsed[1]:
        raise SqlRejected("cross_not_independent")
    statements = (primary.decode("ascii"), cross.decode("ascii"))

    try:
        with closing(sqlite3.connect(":memory:")) as db:
            db.setconfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE, True)
            db.setconfig(sqlite3.SQLITE_DBCONFIG_TRUSTED_SCHEMA, False)
            db.setconfig(sqlite3.SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, False)
            db.execute("PRAGMA temp_store = MEMORY")
            db.executescript(SCHEMA)
            db.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", ORDERS)
            db.executemany("INSERT INTO order_tags VALUES (?, ?)", TAGS)
            db.commit()
            db.execute("PRAGMA query_only = ON")
            db.set_authorizer(_authorize)

            deadline = monotonic() + TIMEOUT
            steps = 0

            def expired():
                nonlocal steps
                steps += 100
                return steps >= MAX_VM_STEPS or monotonic() >= deadline

            def require_time():
                if monotonic() >= deadline:
                    raise SqlRejected("sample_timeout")

            db.set_progress_handler(expired, 100)
            require_time()
            first_plan = _plan(db, statements[0], parsed[0])
            require_time()
            cross_plan = _plan(db, statements[1], parsed[1])
            require_time()
            first_rows = _sample_rows(db, statements[0])
            require_time()
            cross_rows = _sample_rows(db, statements[1])
            require_time()
    except sqlite3.Error as error:
        code = "sample_timeout" if error.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT else "sqlite_rejected"
        raise SqlRejected(code) from None

    _check(first_rows, cross_rows)
    return Sample(first_rows, (first_plan, cross_plan), parsed[0].joins)

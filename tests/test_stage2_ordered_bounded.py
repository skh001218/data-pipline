"""고정 합성 이벤트로 순서형 퍼널의 집계 의미와 조인 구조를 검사한다."""

import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from typing import NamedTuple

import duckdb
import pytest

from test_stage2_funnels import _render

_MODEL = "models/mart_funnel_ordered.sql"
_SCOPES = ("final", "all_states")
_EVENT_DAY = datetime(2019, 10, 2)

_SESSIONS = (
    ("s1", date(2019, 10, 1), "final", "real"),
    ("s2", date(2019, 10, 1), "open", "real"),
    ("s3", date(2019, 10, 1), "incomplete_at_boundary", "real"),
    ("s4", date(2019, 10, 2), "final", "replay"),
    ("s5", date(2019, 10, 2), "final", "real"),
)


class _Event(NamedTuple):
    session: str
    product: str | None
    category: str | None
    kind: str
    source_id: str
    second: int
    origin: str = "real"


_EVENTS = (
    # 같은 시각의 조회는 작은 원천 ID가 이기고 이후 조회는 대표 카테고리를 바꾸지 않는다.
    _Event("s1", "p1", "tie-loser", "view", "03", 1),
    _Event("s1", "p1", "A", "view", "02", 1),
    _Event("s1", "p1", "early-cart", "cart", "01", 0),
    _Event("s1", "p1", "cart-only", "cart", "04", 1),
    _Event("s1", "p1", "cart-only", "cart", "05", 2),
    _Event("s1", "p1", "purchase-only", "purchase", "06", 2),
    _Event("s1", "p1", "later-view", "view", "07", 3),
    _Event("s1", "p1", "purchase-only", "purchase", "08", 4),
    _Event("s1", "p1", "cart-only", "cart", "09", 5),
    _Event("s1", "p1", "purchase-only", "purchase", "10", 5),
    # 다른 상품과 세션의 이벤트를 이어 붙이지 않고 같은 세션의 상품은 각각 센다.
    _Event("s1", "p2", "A", "view", "11", 1),
    _Event("s1", "p2", "A", "cart", "12", 1),
    _Event("s1", "p2", "A", "purchase", "13", 5),
    _Event("s1", "p3", "A", "view", "14", 1),
    _Event("s1", "p3", "A", "purchase", "15", 2),
    _Event("s1", "p3", "A", "cart", "16", 3),
    _Event("s1", "p3", "A", "purchase", "17", 3),
    _Event("s1", "p3", "nonreal-event", "purchase", "18", 4, "replay"),
    _Event("s1", None, "null-product", "view", "19", 1),
    _Event("s1", None, "null-product", "cart", "20", 2),
    _Event("s1", "p10", "other-event", "remove_from_cart", "21", 2),
    _Event("s2", "p2", "A", "cart", "22", 2),
    _Event("s2", "p2", "A", "purchase", "23", 3),
    _Event("s2", "p4", "A", "view", "24", 1),
    _Event("s2", "p4", "A", "cart", "25", 2),
    _Event("s2", "p4", "A", "purchase", "26", 3),
    # 결측 표현을 합치되 공백을 포함한 정상 카테고리 원문은 보존한다.
    _Event("s3", "p5", " \t\n", "view", "27", 1),
    _Event("s3", "p5", None, "cart", "28", 2),
    _Event("s3", "p5", "", "purchase", "29", 3),
    _Event("s4", "p6", "nonreal-session", "view", "30", 1),
    _Event("s5", "p7", "A", "view", "31", 1),
    _Event("s5", "p7", "A", "cart", "32", 2),
    _Event("s5", "p8", " A ", "view", "33", 1),
    _Event("s5", "p8", "nonreal-cart", "cart", "34", 2, "fault_test"),
)


def _expected_rows():
    sessions = {
        session: (day, status)
        for session, day, status, origin in _SESSIONS
        if origin == "real"
    }
    categories = set()
    by_pair = defaultdict(list)
    for event in _EVENTS:
        if event.origin != "real" or event.session not in sessions:
            continue
        category = event.category if event.category and event.category.strip() else None
        day, _ = sessions[event.session]
        categories.add((day, category))
        if event.product is not None:
            by_pair[event.session, event.product].append(event._replace(category=category))

    views = Counter()
    carts = Counter()
    purchases = Counter()
    for (session, _), events in by_pair.items():
        # 시각과 원천 ID로 정렬한 뒤 각 단계에서 직전보다 늦은 첫 이벤트를 고른다.
        ordered = sorted(events, key=lambda event: (event.second, event.source_id))
        view = next((event for event in ordered if event.kind == "view"), None)
        if view is None:
            continue
        cart = next(
            (event for event in ordered if event.kind == "cart" and event.second > view.second),
            None,
        )
        purchase = None
        if cart is not None:
            purchase = next(
                (event for event in ordered if event.kind == "purchase" and event.second > cart.second),
                None,
            )

        day, status = sessions[session]
        for scope in _SCOPES if status == "final" else ("all_states",):
            key = (day, view.category, scope)
            views[key] += 1
            carts[key] += int(cart is not None)
            purchases[key] += int(purchase is not None)

    expected = {}
    for day, category in categories:
        for scope in _SCOPES:
            key = (day, category, scope)
            view, cart, purchase = views[key], carts[key], purchases[key]
            category_key = "__missing_category_id__" if category is None else category
            expected[day, category_key, category is None, scope] = (
                view,
                cart,
                purchase,
                pytest.approx(cart / view) if view else None,
                pytest.approx(purchase / cart) if cart else None,
                "v1",
                "real",
            )
    return expected


def test_ordered_matches_strict_session_product_reference(tmp_path):
    """전체 키, 도달 수, 비율을 순수 Python 참조 계산과 대조한다."""
    with duckdb.connect(":memory:", config={"temp_directory": str(tmp_path / "spill")}) as db:
        db.execute("""
            create table fct_sessions (
                session_key varchar, session_start_date date, session_status varchar,
                data_origin varchar
            )
        """)
        db.execute("""
            create table fct_events (
                session_key varchar, product_id varchar, category_id varchar, event_type varchar,
                source_event_id varchar, event_ts_utc timestamp, data_origin varchar
            )
        """)
        db.executemany("insert into fct_sessions values (?, ?, ?, ?)", _SESSIONS)
        db.executemany(
            "insert into fct_events values (?, ?, ?, ?, ?, ?, ?)",
            [
                (*event[:5], _EVENT_DAY + timedelta(seconds=event.second), event.origin)
                for event in _EVENTS
            ],
        )
        rows = db.execute(f"""
            select session_start_date, category_key, category_id_missing, session_scope,
                   view_reach, cart_reach, purchase_reach, cart_per_view_rate,
                   purchase_per_cart_rate, metrics_rule_version, data_origin
            from ({_render(_MODEL)}) as actual
        """).fetchall()

    expected = _expected_rows()
    assert len(rows) == len(expected)
    assert {row[:4]: row[4:] for row in rows} == expected


def test_ordered_has_no_repeated_left_joins_to_events():
    """이벤트 CTE를 단계별로 반복 LEFT JOIN하는 구조를 검사한다."""
    sql = re.sub(r"/\*.*?\*/|--[^\n]*", "", _render(_MODEL), flags=re.DOTALL)
    joins = re.findall(r'\bleft\s+(?:outer\s+)?join\s+"?events"?\b', sql, flags=re.IGNORECASE)
    assert len(joins) < 2, "events CTE에 대한 반복 LEFT JOIN이 남아 있다."

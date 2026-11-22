"""합성 팩트 입력으로 주문과 주문 상품의 집계를 오프라인에서 대조한다."""

from datetime import date, datetime
from decimal import Decimal

import duckdb
from jinja2 import Environment, StrictUndefined

from test_stage2_dbt import _PROJECT


def _purchase_fact_rows(model, columns, order_by):
    """실제 모델 본문을 메모리의 합성 값과 연결해 고정소수점 결과를 읽는다."""
    template = Environment(undefined=StrictUndefined).from_string(
        (_PROJECT / "models" / f"{model}.sql").read_text(encoding="utf-8")
    )
    query = template.render(config=lambda **_: "", ref=lambda name: name)
    with duckdb.connect(":memory:") as db:
        return db.execute(f"""
            with fct_events(session_key, product_id, event_type, event_ts_utc,
                            price_at_event, data_origin) as (
                values
                    ('s-b', 'p', 'purchase', timestamp '2019-10-02 00:01:00',
                     null::decimal(38, 18), 'replay'),
                    ('s-a', ' p ', 'purchase', timestamp '2019-10-02 00:01:00',
                     12.345678901234567890, 'real'),
                    ('s-a', ' p ', 'purchase', timestamp '2019-10-02 00:02:00',
                     null, 'real'),
                    ('s-a', ' p ', 'purchase', timestamp '2019-10-02 00:03:00',
                     12.345678901234567890, 'real'),
                    ('s-a', 'p', 'purchase', timestamp '2019-10-02 00:04:00',
                     0.000000000000000001, 'real'),
                    ('s-a', 'p', 'view', timestamp '2019-10-01 23:59:00',
                     99.0, 'real'),
                    ('s-c', 'p', 'cart', timestamp '2019-10-02 00:01:00',
                     99.0, 'real')
            ),
            fct_sessions(session_key, user_id, session_start_date, session_status) as (
                values
                    ('s-a', 'user', date '2019-10-01', 'open'),
                    ('s-b', 'user', date '2019-10-02', 'incomplete_at_boundary'),
                    ('s-c', 'user', date '2019-10-02', 'final')
            ),
            actual as ({query})
            select {columns} from actual order by {order_by}
        """).fetchall()


def test_orders_count_purchase_events_and_rank_the_first_order():
    """구매 시각 동률을 세션 키로 풀고 세션 귀속일, 상태, NULL 집계값을 보존한다."""
    assert _purchase_fact_rows(
        "fct_orders",
        "session_key, user_id, session_start_date, order_ts, purchase_event_count, "
        "purchase_price_sum, is_first_order, data_origin, session_status",
        "session_key",
    ) == [
        ("s-a", "user", date(2019, 10, 1), datetime(2019, 10, 2, 0, 1),
         4, Decimal("24.691357802469135781"), True, "real", "open"),
        ("s-b", "user", date(2019, 10, 2), datetime(2019, 10, 2, 0, 1),
         1, None, False, "replay", "incomplete_at_boundary"),
    ]


def test_order_items_group_purchase_rows_by_unmodified_product_id():
    """상품별 구매 행과 서로 다른 유효 가격을 세고 NULL 가격만 있는 상품도 보존한다."""
    price = Decimal("12.345678901234567890")
    tiny = Decimal("0.000000000000000001")
    assert _purchase_fact_rows(
        "fct_order_items",
        "session_key, product_id, session_start_date, purchase_event_count, "
        "purchase_price_sum, distinct_price_count, min_price, max_price, data_origin",
        "session_key, product_id",
    ) == [
        ("s-a", " p ", date(2019, 10, 1), 3, price + price, 1, price, price, "real"),
        ("s-a", "p", date(2019, 10, 1), 1, tiny, 1, tiny, tiny, "real"),
        ("s-b", "p", date(2019, 10, 2), 1, None, 0, None, None, "replay"),
    ]

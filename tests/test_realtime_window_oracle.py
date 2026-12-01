import json
from pathlib import Path

import pytest

# The oracle lives alongside the Flink job, outside pytest's configured src path.
with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from realtime.window_oracle import DEDUP_TTL, MINUTE, RawRecord, aggregate, classify

BASE = 1_800_000_000_000


def event_id(number):
    return f"{number:064x}"


def row(number, timestamp, **changes):
    return {
        "event_id": event_id(number),
        "event_ts": BASE + timestamp,
        "original_event_ts": BASE,
        "event_type": "view",
        "user_id": "user-1",
        "user_session": "session-1",
        "product_id": 10,
        "category_id": 5,
        "category_code": "electronics.audio",
        "price": "0.10",
        "data_origin": "replay",
        **changes,
    }


def record(offset, value, *, received_at=BASE + MINUTE, processing_at=None):
    if isinstance(value, dict):
        value = json.dumps(value)
    return RawRecord(value, offset, received_at, processing_at)


def accepted(decisions):
    return [decision.accepted for decision in decisions if decision.accepted is not None]


def result_rows(events):
    rows = aggregate(events)
    return {(row["metric"], row["window_start"], row["dimension"]): row for row in rows}


def test_classification_order_and_watermark_boundaries():
    decisions = classify([
        record(0, row(1, 1)),
        record(1, row(1, 360_001, event_type="invalid")),
        record(2, row(1, 360_001)),
        record(3, row(1, 360_000)),  # future threshold is strict; duplicate cannot advance watermark
        record(4, row(2, 209_999)),  # watermark becomes minute cleanup minus 1 ms
        record(5, row(3, 2)),
        record(6, row(4, 210_000)),  # watermark equals minute cleanup
        record(7, row(5, 59_999)),  # the 5m window is still open
        record(8, row(5, 59_999)),  # a late first occurrence still reserves its ID
        record(9, row(6, 60_000)),  # the next minute still admits records
        record(10, row(7, 360_000)),
        record(11, row(8, 360_001)),
        record(12, row(8, 360_000)),  # future first occurrence did not reserve its ID
    ])

    assert [(d.offset, d.classification, d.event_id) for d in decisions] == [
        (0, "accepted", event_id(1)),
        (1, "malformed", None),
        (2, "future", event_id(1)),
        (3, "duplicate", event_id(1)),
        (4, "accepted", event_id(2)),
        (5, "accepted", event_id(3)),
        (6, "accepted", event_id(4)),
        (7, "late", event_id(5)),
        (8, "duplicate", event_id(5)),
        (9, "accepted", event_id(6)),
        (10, "accepted", event_id(7)),
        (11, "future", event_id(8)),
        (12, "accepted", event_id(8)),
    ]
    rows = result_rows(accepted(decisions))
    assert json.loads(rows["events_1m", BASE, "view"]["result"]) == {"count": 2}


def test_duplicate_does_not_refresh_processing_time_ttl():
    payload = row(1, 1)
    decisions = classify([
        record(0, payload, processing_at=100),
        record(1, payload, processing_at=100 + DEDUP_TTL - 1),
        record(2, payload, processing_at=100 + DEDUP_TTL),
    ])
    assert [decision.classification for decision in decisions] == ["accepted", "duplicate", "accepted"]


@pytest.mark.parametrize("payload", [
    '{"event_id":',
    b'\xff',
    '[]',
    '{"event_id":"one","event_id":"two"}',
    json.dumps(row(1, 1)) + "{}",
    row(1, 1, product_id=True),
    row(1, 1, product_id=2**63),
    row(1, 1, price=0.10),
    row(1, 1, price="1.001"),
    row(1, 1, category_code=123),
    {key: value for key, value in row(1, 1).items() if key != "user_session"},
])
def test_malformed_records_keep_offset_identity(payload):
    decision, = classify([record(23, payload)])
    assert (decision.offset, decision.classification, decision.event_id, decision.accepted) == (
        23, "malformed", None, None,
    )


def test_window_rows_use_distinct_users_exact_revenue_and_latest_metadata():
    decisions = classify([
        record(4, row(1, 1, event_type="purchase"), received_at=BASE + 40_000),
        record(5, row(2, 59_999, event_type="purchase", product_id=2, price="0.20")),
        record(6, row(3, 60_000, event_type="cart", user_session="another-session")),
        record(7, row(4, 90_000, event_type="remove_from_cart", user_id="user-2")),
        record(8, row(5, 20_000, event_type="purchase", price="-0.01"), received_at=BASE + 50_000),
        record(9, row(6, 61_000, event_type="purchase", category_code=None, price="-0.20")),
        record(10, row(7, 300_000, user_id="user-2")),
    ])
    assert all(decision.classification == "accepted" for decision in decisions)
    rows = result_rows(accepted(decisions))

    assert rows["revenue_1m", BASE, "electronics"] == {
        "metric": "revenue_1m",
        "window_start": BASE,
        "window_end": BASE + MINUTE,
        "dimension": "electronics",
        "revision": 8,
        "result": '{"purchase_count":3,"revenue":"0.29"}',
        "status": "provisional",
        "updated_at": BASE + MINUTE,
        "job_version": "r3-v1",
    }
    assert json.loads(rows["revenue_1m", BASE + MINUTE, ""]["result"]) == {
        "purchase_count": 1, "revenue": "-0.20",
    }
    assert json.loads(rows["events_1m", BASE, "purchase"]["result"]) == {"count": 3}
    assert json.loads(rows["events_1m", BASE + MINUTE, "cart"]["result"]) == {"count": 1}
    assert json.loads(rows["events_1m", BASE + MINUTE, "remove_from_cart"]["result"]) == {"count": 1}
    assert json.loads(rows["active_users_5m", BASE, ""]["result"]) == {"count": 2}
    assert rows["active_users_5m", BASE, ""]["window_end"] == BASE + 5 * MINUTE
    assert json.loads(rows["active_users_5m", BASE + 5 * MINUTE, ""]["result"]) == {"count": 1}
    assert ("top_products_5m", BASE + 5 * MINUTE, "") not in rows


def test_top_products_limit_and_numeric_tie_break():
    decisions = classify([
        record(i, row(i, i, event_type="purchase", product_id=product))
        for i, product in enumerate([11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 11, 0, 0])
    ])
    rows = result_rows(accepted(decisions))
    assert json.loads(rows["top_products_5m", BASE, ""]["result"]) == {
        "products": [
            {"product_id": product, "purchase_count": count}
            for product, count in [(0, 2), (11, 2), *((i, 1) for i in range(1, 9))]
        ],
    }

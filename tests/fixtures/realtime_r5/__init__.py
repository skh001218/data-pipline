"""Synthetic single-partition R5 inputs for the pre-B5 checks."""

import json

MIDNIGHT = 1_767_312_000_000  # 2026-01-02T00:00:00.000Z
DAY_MS = 86_400_000


def event_id(number):
    return f"{number:064x}"


def build_manifest():
    """Return fresh Kafka envelopes with exact UTF-8 line payloads and append times."""
    records = []

    def append(receipt, raw):
        records.append({
            "topic": "shop.events.raw",
            "partition": 0,
            "offset": len(records),
            "received_at": MIDNIGHT + receipt,
            "raw": raw,
        })

    def event(number, time, receipt, *, missing_session=False, **fields):
        row = {
            "event_id": event_id(number),
            "event_ts": MIDNIGHT + time,
            "original_event_ts": MIDNIGHT + time - 365 * DAY_MS,
            "event_type": "view",
            "user_id": "synthetic-user-a",
            "user_session": "synthetic-session-a",
            "product_id": 1,
            "category_id": 5,
            "category_code": "electronics.audio",
            "brand": "synthetic-brand",
            "price": "0.10",
            "data_origin": "replay",
            **fields,
        }
        if missing_session:
            del row["user_session"]
        append(receipt, json.dumps(row, sort_keys=True, separators=(",", ":")))

    # Product 10 has the largest amount. Its single purchase ties at the
    # top-ten cutoff, and later purchases push it below that cutoff by count.
    for product in range(1, 12):
        event(product, -10_000 + product, -5_000 + product,
              event_type="purchase", product_id=product,
              price="100.00" if product == 10 else "0.10")
    event(12, -1, 0, event_type="purchase", product_id=2, price="0.20",
          user_session="synthetic-session-a2")
    event(13, 0, 5, event_type="cart")

    # Invalid inputs with an already seen ID still take the DLQ paths.
    event(1, 300_010, 6, missing_session=True)
    append(8, '{"event_id":')
    event(1, 300_010, 9)  # One millisecond beyond the future limit.
    append(10, records[0]["raw"])

    # For the 23:59 window, the observed peak crosses cleanup at midnight + 150s.
    event(14, 149_999, 150_000)
    event(15, -3_000, 150_001, event_type="purchase", product_id=3, price="0.30")
    event(16, 150_000, 150_002)
    event(17, -2_000, 150_003, event_type="purchase", product_id=11, price="0.40",
          user_id="synthetic-user-b", user_session="synthetic-session-b")
    event(18, -1_000, 150_004, event_type="purchase", product_id=11, price="0.50",
          user_id="synthetic-user-b", user_session="synthetic-session-b", category_code=None)
    append(150_005, records[20]["raw"])

    # Peak 300s crosses the 1m cleanup at 210s; 5m cleanup is at 450s.
    event(19, 300_000, 300_001)
    event(20, 59_999, 300_002, event_type="purchase", product_id=7, price="0.70",
          category_id=6, category_code="home.kitchen",
          user_id="synthetic-user-c", user_session="synthetic-session-c")
    event(21, 600_003, 300_003)  # Exactly five minutes ahead is valid.
    event(22, 600_005, 300_004)  # Rejected ID with no retained occurrence.
    return records

import hashlib
import json
from copy import deepcopy
from datetime import date

import pytest

from fixtures.realtime_r5 import DAY_MS, MIDNIGHT, build_manifest, event_id
from fixtures.realtime_r5.checker import evaluate
from ingest.realtime_daily_close import (
    ReconciliationError,
    calculate_daily_close,
    close_day,
)

JAN_1 = date(2026, 1, 1)
JAN_2 = date(2026, 1, 2)
JAN_1_START = MIDNIGHT - DAY_MS


def _mart_key(row):
    return row["metric"], row["window_start"], row["dimension"]


def _wire(row):
    return {**row, "result": json.dumps(row["result"])}


@pytest.fixture
def inputs():
    manifest = build_manifest()
    expected = evaluate(manifest)
    bronze = []
    for verdict in expected["decisions"]:
        if verdict["classification"] not in ("accepted", "late"):
            continue
        envelope = manifest[verdict["offset"]]
        row = json.loads(envelope["raw"])
        category = (row.pop("category_code") or "").partition(".")[0]
        user = hashlib.sha256(("user\0" + row.pop("user_id")).encode()).hexdigest()
        session = hashlib.sha256(("session\0" + row.pop("user_session")).encode()).hexdigest()
        bronze.append({
            **row,
            "category_top": category or None,
            "user_key": user,
            "session_key": session,
            "price_band": "under_100",
            "offset": envelope["offset"],
            "received_at": envelope["received_at"],
            "classification": verdict["classification"],
            "late_1m": verdict["late_1m"],
            "late_5m": verdict["late_5m"],
        })
    return bronze, expected


@pytest.mark.parametrize(("day", "start", "row_count", "diff_count"), [
    (JAN_1, JAN_1_START, 5, 5),
    (JAN_2, MIDNIGHT, 10, 2),
])
def test_close_matches_independent_r5_expectations(inputs, day, start, row_count, diff_count):
    bronze, expected = inputs
    events = [row for row in bronze if start <= row["event_ts"] < start + DAY_MS]
    baseline = [_wire(row) for row in expected["provisional"]
                if start <= row["window_start"] < start + DAY_MS]
    close = calculate_daily_close(day, reversed(events), reversed(baseline))

    final = [{
        **{field: row[field] for field in ("metric", "window_start", "window_end", "dimension", "status")},
        "result": json.loads(row["result"]),
    } for row in close.final_rows]
    assert final == [row for row in expected["final"] if start <= row["window_start"] < start + DAY_MS]
    assert len(final) == row_count
    assert list(close.differences) == [
        row for row in expected["differences"] if start <= row["window_start"] < start + DAY_MS
    ]
    assert len(close.differences) == diff_count
    assert [row["event_id"] for row in close.silver_rows] == expected["silver_ids_by_date"][day.isoformat()]
    assert list(close.silver_rows) == sorted(events, key=lambda row: row["event_id"])
    assert close == calculate_daily_close(day, events, baseline)


def test_final_wire_schema_and_metadata(inputs):
    bronze, expected = inputs
    jan_1 = calculate_daily_close(
        JAN_1,
        [row for row in bronze if row["event_ts"] < MIDNIGHT],
        [_wire(row) for row in expected["provisional"] if row["window_start"] < MIDNIGHT],
    )
    assert next(row for row in jan_1.final_rows if row["metric"] == "events_1m") == {
        "metric": "events_1m",
        "window_start": MIDNIGHT - 60_000,
        "window_end": MIDNIGHT,
        "dimension": "purchase",
        "revision": (1 << 63) + 21,
        "result": '{"count":15}',
        "status": "final",
        "updated_at": MIDNIGHT + 150_004,
        "job_version": "batch-daily-close-v1",
    }
    assert {row["event_id"] for row in jan_1.silver_rows if row["received_at"] >= MIDNIGHT} == {
        event_id(number) for number in (12, 15, 17, 18)
    }


class MemoryStore:
    def __init__(self, baseline, *, fail_first=False):
        self.baseline = deepcopy(baseline)
        self.latest = {_mart_key(row): row for row in deepcopy(baseline)}
        self.reads = []
        self.writes = []
        self.fail_first = fail_first

    def read_provisional(self, start_ms, end_ms):
        self.reads.append((start_ms, end_ms))
        return deepcopy(self.baseline)

    def write_final(self, day, rows):
        self.writes.append((day, deepcopy(rows)))
        for row in rows:
            self.latest[_mart_key(row)] = row
            if self.fail_first:
                self.fail_first = False
                raise OSError("acknowledgement lost after partial publication")


def test_retry_uses_preserved_baseline_after_partial_write_and_replacement(inputs):
    bronze, expected = inputs
    events = [row for row in bronze if row["event_ts"] >= MIDNIGHT]
    baseline = [_wire(row) for row in expected["provisional"] if row["window_start"] >= MIDNIGHT]
    store = MemoryStore(baseline, fail_first=True)
    reads = []

    def read_bronze(start, end):
        reads.append((start, end))
        return iter(reversed(events) if len(reads) % 2 else events)

    with pytest.raises(OSError, match="partial publication"):
        close_day(JAN_2, read_bronze=read_bronze, store=store)
    assert {row["status"] for row in store.latest.values()} == {"provisional", "final"}
    retry = close_day(JAN_2, read_bronze=read_bronze, store=store)
    assert {row["status"] for row in store.latest.values()} == {"final"}
    assert close_day(JAN_2, read_bronze=read_bronze, store=store) == retry
    assert reads == store.reads == [(MIDNIGHT, MIDNIGHT + DAY_MS)] * 3
    assert store.writes == [(JAN_2, retry.final_rows)] * 3
    assert store.baseline == baseline
    assert len(store.latest) == len(retry.final_rows)


@pytest.mark.parametrize(("fault", "error"), [
    ("already_final_value", "differs from accepted bronze"),
    ("wrong_type", "differs from accepted bronze"),
    ("malformed_json", "invalid provisional result"),
    ("duplicate_result_field", "invalid provisional result"),
    ("missing", "missing provisional key"),
    ("unexpected", "unexpected provisional key"),
    ("duplicate", "duplicate provisional key"),
    ("bad_window", "invalid provisional row"),
    ("final_status", "invalid provisional row"),
])
def test_unexplained_provisional_diffs_never_publish(inputs, fault, error):
    bronze, expected = inputs
    events = [row for row in bronze if row["event_ts"] < MIDNIGHT]
    baseline = [_wire(row) for row in expected["provisional"] if row["window_start"] < MIDNIGHT]
    purchase = next(row for row in baseline if row["metric"] == "events_1m")
    if fault == "already_final_value":
        purchase["result"] = '{"count":15}'
    elif fault == "wrong_type":
        purchase["result"] = '{"count":13.0}'
    elif fault == "malformed_json":
        purchase["result"] = '{"count":'
    elif fault == "duplicate_result_field":
        purchase["result"] = '{"count":15,"count":13}'
    elif fault == "missing":
        baseline.remove(purchase)
    elif fault == "unexpected":
        baseline.append({**purchase, "dimension": "view"})
    elif fault == "duplicate":
        baseline.append(purchase.copy())
    elif fault == "bad_window":
        purchase["window_end"] += 1
    elif fault == "final_status":
        purchase["status"] = "final"

    store = MemoryStore(baseline)
    with pytest.raises(ReconciliationError, match=error):
        close_day(JAN_1, read_bronze=lambda *_: events, store=store)
    assert store.writes == []


@pytest.mark.parametrize(("change", "error"), [
    ({"classification": "duplicate"}, "invalid bronze classification"),
    ({"late_1m": False}, "must be present together"),
    ({"late_5m": False}, "must be present together"),
    ({"late_1m": 0, "late_5m": False}, "must be booleans"),
    ({"late_1m": False, "late_5m": None}, "must be booleans"),
    ({"classification": "accepted", "late_1m": False, "late_5m": True}, "late_5m requires late_1m"),
    ({"classification": "accepted", "late_1m": True, "late_5m": False}, "disagrees with late_1m"),
    ({"classification": "late", "late_1m": False, "late_5m": False}, "disagrees with late_1m"),
    ({"event_ts": MIDNIGHT}, "outside the requested UTC date"),
    ({"offset": 1 << 63}, "bronze offset"),
    ({"received_at": "2026-01-02T00:00:00Z"}, "bronze received_at"),
])
def test_invalid_bronze_inputs_never_publish(inputs, change, error):
    bronze, _ = inputs
    store = MemoryStore([])
    legacy = {k: v for k, v in bronze[0].items() if k not in ('late_1m', 'late_5m')}
    with pytest.raises(ValueError, match=error):
        close_day(JAN_1, read_bronze=lambda *_: [{**legacy, **change}], store=store)
    assert store.writes == []


def test_one_minute_late_purchase_requires_five_minute_baseline(inputs):
    bronze, _ = inputs
    purchase = dict(bronze[0], classification="late", late_1m=True, late_5m=False)
    start = MIDNIGHT - 300_000
    baseline = [
        _wire({
            "metric": metric, "window_start": start, "window_end": MIDNIGHT,
            "dimension": "", "status": "provisional", "result": result,
        })
        for metric, result in [
            ("active_users_5m", {"count": 1}),
            ("top_products_5m", {"products": [{"product_id": purchase["product_id"], "purchase_count": 1}]}),
        ]
    ]
    with pytest.raises(ReconciliationError, match="missing provisional key"):
        calculate_daily_close(JAN_1, [purchase], [])

    close = calculate_daily_close(JAN_1, [purchase], baseline)
    assert {diff["metric"] for diff in close.differences} == {"events_1m", "revenue_1m"}
    assert all(diff["provisional"] is None for diff in close.differences)
    assert all(diff["late_ids"] == [purchase["event_id"]] for diff in close.differences)
    assert close.silver_rows == (purchase,)


@pytest.mark.parametrize("classification", ["accepted", "late"])
def test_duplicate_id_never_publishes(inputs, classification):
    bronze, _ = inputs
    first = bronze[0]
    repeated = {**first, "offset": 50, "classification": classification,
                "late_1m": classification == "late", "late_5m": classification == "late"}
    store = MemoryStore([])
    with pytest.raises(ValueError, match=f"duplicate bronze event_id {first['event_id']}"):
        close_day(JAN_1, read_bronze=lambda *_: [first, repeated], store=store)
    assert store.writes == []


def test_late_only_day_uses_normalized_keys_and_exact_signed_cents(inputs):
    bronze, _ = inputs
    first = {
        **bronze[0],
        "classification": "late",
        "late_1m": True,
        "late_5m": True,
        "category_top": "normalized",
        "price": "-9999999999.99",
        "offset": 1 << 62,
    }
    second = {
        **first,
        "event_id": event_id(99),
        "event_ts": first["event_ts"] - 60_000,
        "offset": 0,
        "received_at": first["received_at"] + 1,
        "price": "+0.1",
    }
    close = calculate_daily_close(JAN_1, [first, second], [])
    by_metric = {metric: [row for row in close.final_rows if row["metric"] == metric]
                 for metric in ("active_users_5m", "revenue_1m", "top_products_5m")}
    assert len(by_metric["active_users_5m"]) == 1
    (active,) = by_metric["active_users_5m"]
    assert json.loads(active["result"]) == {"count": 1}
    assert active["revision"] == (1 << 63) + (1 << 62)
    assert active["updated_at"] == second["received_at"]
    assert [json.loads(row["result"])["revenue"] for row in by_metric["revenue_1m"]] == [
        "0.10", "-9999999999.99",
    ]
    assert {row["dimension"] for row in by_metric["revenue_1m"]} == {"normalized"}
    assert all(diff["provisional"] is None for diff in close.differences)


def test_empty_day_has_no_publication():
    store = MemoryStore([])
    close = close_day(JAN_1, read_bronze=lambda *_: [], store=store)
    assert close.day == JAN_1
    assert close.silver_rows == close.final_rows == close.differences == ()
    assert store.writes == []

import json
from copy import deepcopy
from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest import realtime_batch_daily_close as batch
from ingest.realtime_batch_daily_close import batch_daily_close, read_silver
from ingest.realtime_close_store import day_start_ms, prepare_final
from ingest.realtime_daily_close import WINDOW_MS, DailyClose

DAY = date(2026, 1, 1)
NEXT_DAY = DAY + timedelta(days=1)
START = day_start_ms(DAY)


class RefreshOnce:
    """Test double for the injected P5 callback and status contract."""

    def __init__(self):
        self.active = set()
        self.keys = []

    def __call__(self, state, key, refresh):
        self.keys.append((state, key))
        if key in self.active:
            return "skipped_overlap"
        self.active.add(key)
        try:
            refresh()
        finally:
            self.active.remove(key)
        return "ran_offline"


class MemoryStore:
    def __init__(self, refresh, *, baseline=(), lose_ack=False):
        self.refresh = refresh
        self.baseline = list(baseline)
        self.lose_ack = lose_ack
        self.reads = []
        self.attempts = []
        self.published = {}

    def read_day(self, day):
        assert self.refresh.active
        self.reads.append(day)
        return deepcopy(self.published.get(day, self.baseline))

    def publish_day(self, day, rows):
        assert self.refresh.active
        self.attempts.append((day, deepcopy(rows)))
        prepared = prepare_final(day, rows)
        if day in self.published:
            assert self.published[day] == prepared
            return False
        self.published[day] = prepared
        if self.lose_ack:
            self.lose_ack = False
            raise OSError("lost acknowledgement after publication")
        return True


@pytest.fixture
def bronze():
    base = {
        "event_id": "a" * 64,
        "event_ts": START + 20,
        "original_event_ts": START + 10,
        "event_type": "purchase",
        "user_key": "c" * 64,
        "session_key": "d" * 64,
        "product_id": 7,
        "category_id": 17,
        "category_top": None,
        "brand": None,
        "price": "+12.1",
        "price_band": "under_100",
        "data_origin": "replay",
        "offset": 2,
        "received_at": day_start_ms(NEXT_DAY) + 10,
        "classification": "late",
    }
    second = dict(base, event_id="b" * 64, offset=3, price="-0.10")
    del second["brand"]
    return [second, base]


def _silver_file(state):
    return state / f"{DAY.isoformat()}.silver.parquet"


@pytest.mark.parametrize("accepted_flags", [{}, {"late_1m": False, "late_5m": False}])
def test_closes_from_physical_parquet(tmp_path, bronze, monkeypatch, accepted_flags):
    refresh = RefreshOnce()
    bronze[0].update(late_1m=True, late_5m=False)
    bronze[1].update(classification="accepted", **accepted_flags)
    late_both = dict(bronze[0], event_id="e" * 64, late_5m=True, offset=4, price="1.00")
    bronze.append(late_both)
    baseline = [
        {
            "metric": metric, "dimension": dimension, "window_start": START,
            "window_end": START + WINDOW_MS[metric], "status": "provisional", "result": result,
        }
        for metric, dimension, result in [
            ("active_users_5m", "", {"count": 1}),
            ("events_1m", "purchase", {"count": 1}),
            ("revenue_1m", "", {"purchase_count": 1, "revenue": "12.10"}),
            ("top_products_5m", "", {"products": [{"product_id": 7, "purchase_count": 2}]}),
        ]
    ]
    store = MemoryStore(refresh, baseline=baseline)
    actual_read = batch.read_silver
    actual_close = batch.run_frozen_close
    readback = None

    def track_read(state, day):
        nonlocal readback
        assert refresh.active
        readback = actual_read(state, day)
        return readback

    def track_close(day, rows, close_store, state):
        assert refresh.active
        assert rows is readback
        return actual_close(day, rows, close_store, state)

    monkeypatch.setattr(batch, "read_silver", track_read)
    monkeypatch.setattr(batch, "run_frozen_close", track_close)
    result = batch_daily_close(DAY, iter(bronze), store, tmp_path, refresh_once=refresh)

    assert isinstance(result, DailyClose)
    expected = (bronze[1], bronze[0], late_both)
    assert read_silver(tmp_path, DAY) == result.silver_rows == expected
    assert set(store.published) == {DAY}
    assert len(result.final_rows) == 4
    assert {diff["metric"]: diff["late_ids"] for diff in result.differences} == {
        "events_1m": [bronze[0]["event_id"], late_both["event_id"]],
        "revenue_1m": [bronze[0]["event_id"], late_both["event_id"]],
        "top_products_5m": [late_both["event_id"]],
    }
    revenue = next(row for row in store.published[DAY] if row["metric"] == "revenue_1m")
    assert revenue["result"] == {"purchase_count": 3, "revenue": "13.00"}

    path = _silver_file(tmp_path)
    assert path.read_bytes()[:4] == path.read_bytes()[-4:] == b"PAR1"
    table = pq.read_table(path)
    assert table.schema.field("event_id").type == pa.string()
    assert table.schema.field("classification").type == pa.string()
    assert table.schema.field("event_ts").type == pa.int64()
    assert table.column("event_id").to_pylist() == [row["event_id"] for row in expected]
    assert table.column("classification").to_pylist() == ["accepted", "late", "late"]
    assert [json.loads(value) for value in table.column("normalized_json").to_pylist()] == list(expected)


def test_retry_uses_same_silver_baseline_and_publication(tmp_path, bronze):
    refresh = RefreshOnce()
    store = MemoryStore(refresh, lose_ack=True)
    with pytest.raises(OSError, match="lost acknowledgement"):
        batch_daily_close(DAY, bronze, store, tmp_path, refresh_once=refresh)
    path = _silver_file(tmp_path)
    original = (path.stat().st_ino, path.read_bytes())

    recovered = batch_daily_close(DAY, reversed(bronze), store, tmp_path, refresh_once=refresh)
    assert batch_daily_close(DAY, bronze, store, tmp_path, refresh_once=refresh) == recovered
    assert store.reads == [DAY]
    assert store.attempts == [store.attempts[0]] * 3
    assert (path.stat().st_ino, path.read_bytes()) == original

    changed = [dict(bronze[0], brand="different"), bronze[1]]
    with pytest.raises(ValueError, match="differs from bronze inputs"):
        batch_daily_close(DAY, changed, store, tmp_path, refresh_once=refresh)
    with pytest.raises(ValueError, match="differs from bronze inputs"):
        batch_daily_close(DAY, bronze[:1], store, tmp_path, refresh_once=refresh)
    assert (path.stat().st_ino, path.read_bytes()) == original
    assert len(store.attempts) == 3


@pytest.mark.parametrize(("changes", "message"), [
    ({"event_ts": day_start_ms(NEXT_DAY)}, "outside the requested UTC date"),
    ({"classification": "duplicate"}, "invalid bronze classification"),
    ({"late_5m": True}, "must be present together"),
    ({"late_1m": True, "late_5m": "true"}, "must be booleans"),
    ({"offset": True}, "bronze offset"),
    ({"user_id": "raw identifier"}, "outside the normalized event schema"),
    ({"raw_b64": "raw payload"}, "outside the normalized event schema"),
])
def test_invalid_input_leaves_no_artifacts(tmp_path, bronze, changes, message):
    refresh = RefreshOnce()
    store = MemoryStore(refresh)
    with pytest.raises(ValueError, match=message):
        batch_daily_close(DAY, [dict(bronze[0], **changes)], store, tmp_path, refresh_once=refresh)
    assert list(tmp_path.iterdir()) == []
    assert store.reads == store.attempts == []


def test_duplicate_id_leaves_no_artifacts(tmp_path, bronze):
    refresh = RefreshOnce()
    store = MemoryStore(refresh)
    repeated = dict(bronze[0], classification="accepted", offset=9)
    with pytest.raises(ValueError, match="duplicate bronze event_id"):
        batch_daily_close(DAY, [*bronze, repeated], store, tmp_path, refresh_once=refresh)
    assert list(tmp_path.iterdir()) == []
    assert store.reads == store.attempts == []


def test_overlap_rejects_same_date_before_reading_bronze(tmp_path, bronze):
    refresh = RefreshOnce()
    store = MemoryStore(refresh)

    def must_not_read():
        pytest.fail("overlapping invocation read bronze")
        yield

    def first_input():
        assert refresh.active
        with pytest.raises(RuntimeError, match="overlap"):
            batch_daily_close(DAY, must_not_read(), store, tmp_path, refresh_once=refresh)
        assert list(tmp_path.iterdir()) == []
        other = batch_daily_close(NEXT_DAY, [], store, tmp_path, refresh_once=refresh)
        assert other.silver_rows == read_silver(tmp_path, NEXT_DAY) == ()
        yield from bronze

    batch_daily_close(DAY, first_input(), store, tmp_path, refresh_once=refresh)
    first, overlap, other = refresh.keys
    assert first == overlap
    assert first[0] == other[0] == tmp_path
    assert first[1] != other[1]
    assert store.reads == [NEXT_DAY, DAY]
    assert [day for day, _ in store.attempts] == [DAY]


@pytest.mark.parametrize(("damage", "message"), [
    ("binary", "Parquet"),
    ("schema", "invalid silver Parquet schema"),
    ("duplicate", "duplicate bronze event_id"),
    ("changed_payload", "differs from bronze inputs"),
    ("partial_late_flags", "must be present together"),
    ("missing_row", "differs from bronze inputs"),
])
def test_corrupt_silver_blocks_first_publication(tmp_path, bronze, damage, message):
    refresh = RefreshOnce()
    store = MemoryStore(refresh)
    path = _silver_file(tmp_path)
    write_table = pq.write_table

    class FailingBaseline:
        def read_day(self, day):
            assert path.exists()
            raise OSError("baseline unavailable")

    with pytest.raises(OSError, match="baseline unavailable"):
        batch_daily_close(DAY, bronze, FailingBaseline(), tmp_path, refresh_once=refresh)
    table = pq.read_table(path)
    if damage == "binary":
        path.write_bytes(b"damaged parquet data")
    elif damage == "schema":
        write_table(table.drop(["normalized_json"]), path)
    elif damage == "duplicate":
        write_table(pa.concat_tables([table, table.slice(0, 1)]), path)
    elif damage == "missing_row":
        write_table(table.slice(0, 1), path)
    else:
        entries = table.to_pylist()
        payload = json.loads(entries[0]["normalized_json"])
        if damage == "partial_late_flags":
            payload["late_1m"] = True
        else:
            payload["brand"] = "tampered"
        entries[0]["normalized_json"] = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        write_table(pa.Table.from_pylist(entries, schema=table.schema), path)
    damaged = (path.stat().st_ino, path.read_bytes())

    with pytest.raises(ValueError, match=message):
        batch_daily_close(DAY, bronze, store, tmp_path, refresh_once=refresh)
    assert (path.stat().st_ino, path.read_bytes()) == damaged
    assert store.reads == store.attempts == []


def test_partial_staging_file_is_never_published(tmp_path, bronze, monkeypatch):
    refresh = RefreshOnce()
    store = MemoryStore(refresh)

    def fail_write(table, handle, **kwargs):
        handle.write(b"PAR1")
        raise OSError("interrupted silver write")

    with monkeypatch.context() as patch:
        patch.setattr(pq, "write_table", fail_write)
        with pytest.raises(OSError, match="interrupted silver write"):
            batch_daily_close(DAY, bronze, store, tmp_path, refresh_once=refresh)
    assert list(tmp_path.iterdir()) == []
    assert store.reads == store.attempts == []
    assert batch_daily_close(DAY, bronze, store, tmp_path, refresh_once=refresh).final_rows

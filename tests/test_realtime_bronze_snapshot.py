import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from ingest import realtime_b5_bridge as bridge
from ingest import realtime_bronze_snapshot as bronze
from ingest.realtime_batch_daily_close import read_silver
from ingest.realtime_close_store import day_start_ms, prepare_final

START = datetime(2026, 12, 1, tzinfo=UTC)
END = START + timedelta(days=1)
DAY = START.date()
PIN_NAME = f"{DAY}.bronze.snapshot.json"


def _event(timestamp):
    return {
        "event_id": "a" * 64, "event_ts": timestamp, "event_type": "purchase",
        "user_key": "example", "product_id": 7, "category_top": None, "price": "12.10",
        "received_at": day_start_ms(DAY) + 86_400_000, "offset": 3,
        "late_1m": True, "late_5m": False,
    }


def _archive(row):
    return {
        **{field: row[field] for field in ("event_id", "event_ts", "offset", "received_at")},
        "classification": "late", "normalized_json": json.dumps(row),
        "topic": "shop.events.raw", "partition": 0, "raw_b64": "e30=",
    }


@pytest.fixture
def close_root(tmp_path, monkeypatch):
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    helper = Path(__file__).resolve().parents[1] / "src/generalization/source_v2/refresh_overlap.py"
    (root / helper.name).write_bytes(helper.read_bytes())
    monkeypatch.setattr(bridge, "_utc_now", lambda: END + timedelta(hours=1))
    return root


def test_tracked_close_pins_utc_date_and_retries_without_reader(close_root, tmp_path, monkeypatch):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    root = close_root
    (root / f"{DAY}.bronze.json").write_text("[]")
    row = _event(day_start_ms(DAY) + 86_399_999)
    frozen_row = dict(row, classification="late")
    provisional = [
        {"metric": metric, "window_start": day_start_ms(DAY) + 86_100_000,
         "window_end": day_start_ms(DAY) + 86_400_000, "dimension": "",
         "status": "provisional", "result": result}
        for metric, result in (
            ("active_users_5m", {"count": 1}),
            ("top_products_5m", {"products": [{"product_id": 7, "purchase_count": 1}]}),
        )
    ]
    exports = []
    published = []
    cache_writes = []

    def export(uri, day):
        exports.append((uri, day))
        return {"snapshot_id": (1 << 63) - 1, "rows": [_archive(row)]}

    class MemoryStore:
        def __init__(self, endpoint, *, user):
            assert (endpoint, user) == ("http://127.0.0.1:18123", "rt_local")

        def read_day(self, day):
            assert day == DAY
            return published or provisional

        def publish_day(self, day, rows):
            assert day == DAY
            published[:] = prepare_final(day, rows)

    class LocalRedis:
        def __init__(self, **kwargs):
            assert bridge.os.environ.get("ELP_R5_VERIFY_LOCAL_REDIS") == "1"
            assert published
            assert kwargs == dict(host="127.0.0.1", port=16379, socket_connect_timeout=3, socket_timeout=3)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def eval(self, _script, num_keys, key, window_start, revision, payload):
            assert num_keys == 1 and key.startswith("rt:latest:")
            final = json.loads(payload)
            assert (window_start, revision) == (str(final["window_start"]), str(final["revision"]))
            cache_writes.append(dict(final, result=json.loads(final["result"])))

    monkeypatch.setenv("ELP_R5_ICEBERG_WAREHOUSE", str(warehouse))
    monkeypatch.delenv("ELP_R5_VERIFY_LOCAL_REDIS", raising=False)
    monkeypatch.setattr(bridge, "frozen_bronze_rows", partial(bronze.frozen_bronze_rows, export=export))
    monkeypatch.setattr(bridge, "CloseStore", MemoryStore)
    monkeypatch.setitem(sys.modules, "redis", SimpleNamespace(Redis=LocalRedis))

    result = bridge.run_realtime_close(root, data_interval_start=START, data_interval_end=END)
    assert result == {"date": str(DAY), "silver_rows": 1, "final_rows": 4, "differences": 2}
    assert not cache_writes
    assert read_silver(root, DAY) == (frozen_row,)
    pin = root / PIN_NAME
    original = pin.read_bytes()
    assert json.loads(original) == {"date": str(DAY), "snapshot_id": (1 << 63) - 1, "rows": [frozen_row]}

    monkeypatch.delenv("ELP_R5_ICEBERG_WAREHOUSE")
    monkeypatch.delenv("ELP_R5_ICEBERG_CLASSPATH", raising=False)
    monkeypatch.setenv("ELP_R5_VERIFY_LOCAL_REDIS", "1")
    assert bridge.run_realtime_close(root, data_interval_start=START, data_interval_end=END) == result
    assert exports == [(warehouse.as_uri(), DAY)]
    assert pin.read_bytes() == original
    assert cache_writes == published
    assert list(warehouse.iterdir()) == []
    assert (root / f"{DAY}.bronze.json").read_text() == "[]"


def test_legacy_fixture_closes_without_snapshot_or_cache(close_root, monkeypatch):
    root = close_root
    row = dict(_event(day_start_ms(DAY)), classification="late")
    del row["late_1m"], row["late_5m"]
    fixture = root / f"{DAY}.bronze.json"
    fixture.write_text(json.dumps([row]))
    original = fixture.read_bytes()
    published = []

    class MemoryStore:
        def read_day(self, day):
            return []

        def publish_day(self, day, rows):
            published.extend(prepare_final(day, rows))

    def unexpected(*args, **kwargs):
        pytest.fail("legacy close attempted to use Iceberg or Redis")

    monkeypatch.delenv("ELP_R5_ICEBERG_WAREHOUSE", raising=False)
    monkeypatch.setenv("ELP_R5_VERIFY_LOCAL_REDIS", "0")
    monkeypatch.setattr(bridge, "CloseStore", lambda *a, **k: MemoryStore())
    monkeypatch.setattr(bridge, "frozen_bronze_rows", unexpected)
    monkeypatch.setitem(sys.modules, "redis", SimpleNamespace(Redis=unexpected))

    result = bridge.run_realtime_close(root, data_interval_start=START, data_interval_end=END)

    assert result == {"date": str(DAY), "silver_rows": 1, "final_rows": 4, "differences": 4}
    assert len(published) == 4
    assert read_silver(root, DAY) == (row,)
    assert fixture.read_bytes() == original
    assert not (root / PIN_NAME).exists()
    assert not (root / f"{DAY}.bronze.snapshot.lock").exists()


def test_failed_snapshot_export_does_not_publish_or_fall_back(close_root, tmp_path, monkeypatch):
    root = close_root
    fixture = root / f"{DAY}.bronze.json"
    fixture.write_text("[]")

    def export(*args):
        raise RuntimeError("archive unavailable")

    def unexpected(*args, **kwargs):
        pytest.fail("a store was opened after a failed snapshot export")

    monkeypatch.setenv("ELP_R5_ICEBERG_WAREHOUSE", str(tmp_path / "warehouse"))
    monkeypatch.setenv("ELP_R5_VERIFY_LOCAL_REDIS", "1")
    monkeypatch.setattr(bridge, "frozen_bronze_rows", partial(bronze.frozen_bronze_rows, export=export))
    monkeypatch.setattr(bridge, "CloseStore", unexpected)
    monkeypatch.setitem(sys.modules, "redis", SimpleNamespace(Redis=unexpected))

    with pytest.raises(RuntimeError, match="archive unavailable"):
        bridge.run_realtime_close(root, data_interval_start=START, data_interval_end=END)

    assert {path.name for path in root.iterdir()} == {
        "refresh_overlap.py", fixture.name, f"{DAY}.bronze.snapshot.lock",
    }


def test_concurrent_callers_share_first_snapshot(tmp_path, monkeypatch):
    entered = Event()
    contender = Event()
    release = Event()
    row = _event(day_start_ms(DAY))
    day_lock = bronze._day_lock

    @contextmanager
    def observe_lock(path):
        if entered.is_set():
            contender.set()
        with day_lock(path):
            yield

    monkeypatch.setattr(bronze, "_day_lock", observe_lock)

    def first_export(uri, day):
        entered.set()
        assert release.wait(5)
        return {"snapshot_id": 11, "rows": [_archive(row)]}

    def second_export(uri, day):
        pytest.fail("a racing close exported again")

    warehouse = str(tmp_path / "warehouse")
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(bronze.frozen_bronze_rows, DAY, tmp_path, warehouse, export=first_export)
        try:
            assert entered.wait(5)
            assert not (tmp_path / PIN_NAME).exists()
            second = pool.submit(bronze.frozen_bronze_rows, DAY, tmp_path, warehouse, export=second_export)
            assert contender.wait(5)
        finally:
            release.set()
        assert first.result(timeout=5) == second.result(timeout=5) == (dict(row, classification="late"),)
    assert json.loads((tmp_path / PIN_NAME).read_bytes())["snapshot_id"] == 11


def test_out_of_date_export_leaves_no_pin(tmp_path):
    row = _event(day_start_ms(DAY) + 86_400_000)

    with pytest.raises(ValueError, match="outside the requested UTC date"):
        bronze.frozen_bronze_rows(
            DAY, tmp_path, str(tmp_path), export=lambda *_: {"snapshot_id": 1, "rows": [_archive(row)]},
        )
    assert not (tmp_path / PIN_NAME).exists()


@pytest.mark.parametrize("warehouse", ["relative", "s3://bucket/warehouse", "file://remote/warehouse", "file:/relative?x"])
def test_rejects_nonlocal_warehouse(tmp_path, warehouse):
    with pytest.raises(ValueError, match="absolute local path"):
        bronze.frozen_bronze_rows(DAY, tmp_path, warehouse, export=lambda *_: pytest.fail("export ran"))


@pytest.mark.parametrize("timeout", [False, True])
def test_java_export_command_and_timeout(tmp_path, monkeypatch, timeout):
    monkeypatch.setenv("ELP_R5_ICEBERG_CLASSPATH", "/jars/app.jar:/jars/dependencies/*")
    warehouse = tmp_path / "local warehouse"

    def run(args, **kwargs):
        assert args == ["java", "-cp", "/jars/app.jar:/jars/dependencies/*", "elp.realtime.BronzeArchive",
                        f"file://{warehouse}", str(DAY), "--snapshot"]
        assert kwargs == dict(capture_output=True, encoding="utf-8", check=True, timeout=60)
        if timeout:
            raise subprocess.TimeoutExpired(args, kwargs["timeout"])
        return SimpleNamespace(stdout='log\nBRONZE_SNAPSHOT={"snapshot_id":17,"rows":[]}\n')

    monkeypatch.setattr(bronze.subprocess, "run", run)
    pin = tmp_path / PIN_NAME
    if timeout:
        with pytest.raises(RuntimeError, match="timed out exporting 2026-12-01"):
            bronze.frozen_bronze_rows(DAY, tmp_path, warehouse.as_uri())
        assert not pin.exists()
    else:
        assert bronze.frozen_bronze_rows(DAY, tmp_path, warehouse.as_uri()) == ()
        assert json.loads(pin.read_bytes()) == {"date": str(DAY), "snapshot_id": 17, "rows": []}

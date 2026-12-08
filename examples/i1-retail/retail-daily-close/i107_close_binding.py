"""Airflow owner binding for the Retail realtime UTC close."""

import json
import os
import stat
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path

from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from ingest.realtime_batch_daily_close import batch_daily_close
from ingest.realtime_bronze_snapshot import _snapshot_path, frozen_bronze_rows


def _utc_now():
    return datetime.now(UTC)


def _configured_store():
    module, factory = os.environ["ELP_I107_CLOSE_STORE_FACTORY"].rsplit(":", 1)
    return getattr(import_module(module), factory)()


def run_realtime_close(*, data_interval_start, data_interval_end):
    """Close one scheduled UTC date using its first durable Bronze snapshot."""
    if any(not isinstance(value, datetime) or value.utcoffset() is None
           for value in (data_interval_start, data_interval_end)):
        raise ValueError("I1-07 requires a full midnight-to-midnight UTC interval")
    start, end = (
        datetime.fromisoformat(value.isoformat()).astimezone(UTC)
        for value in (data_interval_start, data_interval_end)
    )
    if start != start.replace(hour=0, minute=0, second=0, microsecond=0) or end - start != timedelta(days=1):
        raise ValueError("I1-07 requires a full midnight-to-midnight UTC interval")
    earliest = end + timedelta(hours=1)
    if _utc_now() < earliest:
        raise RuntimeError(f"I1-07 close becomes eligible at {earliest.isoformat()}")

    root = Path(os.environ["ELP_R5_CLOSE_ROOT"])
    if not root.is_absolute():
        raise ValueError("I1-07 requires an absolute private close state directory")
    mode = root.lstat()
    if not stat.S_ISDIR(mode.st_mode) or mode.st_uid != os.geteuid() or mode.st_mode & 0o077:
        raise ValueError("I1-07 requires a private close state directory owned by the task user")

    warehouse = os.environ.get("ELP_R5_ICEBERG_WAREHOUSE")
    if warehouse:
        location = Path(warehouse)
        if not location.is_absolute() or root.resolve().is_relative_to(location.resolve()):
            raise ValueError("I1-07 requires an absolute Bronze path separate from close state")
    day = start.date()
    rows = frozen_bronze_rows(day, root, warehouse)
    snapshot_id = json.loads(_snapshot_path(root, day).read_bytes())["snapshot_id"]
    close = batch_daily_close(day, rows, _configured_store(), root, refresh_once=run_synthetic_refresh_once)
    return {
        "date": day.isoformat(),
        "snapshot_id": snapshot_id,
        "silver_rows": len(close.silver_rows),
        "final_rows": len(close.final_rows),
        "differences": len(close.differences),
    }

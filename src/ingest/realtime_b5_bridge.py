"""Run the opt-in local R5 close after the tracked B5 daily reconciliation."""

import json
import os
import stat
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from ingest.realtime_batch_daily_close import batch_daily_close
from ingest.realtime_bronze_snapshot import _snapshot_path, frozen_bronze_rows
from ingest.realtime_close_store import CloseStore

_B5_LOCK_SHA256 = "683611233b5c5cd9f6cd1cd9e3425854dda6453b660e20e229036e3c288df651"


def _utc_now():
    return datetime.now(UTC)


def _candidate_lock(root):
    path = root / "refresh_overlap.py"
    source = path.read_bytes()
    if sha256(source).hexdigest() != _B5_LOCK_SHA256:
        raise ValueError("B5 handoff lock helper does not match the verified source")
    # Compile the checked bytes directly so a cached or replaced file cannot run.
    namespace = {"__name__": "_r5_b5_refresh_overlap"}
    exec(compile(source, str(path), "exec"), namespace)
    return namespace["run_synthetic_refresh_once"]


def run_realtime_close(root, *, data_interval_start, data_interval_end):
    """Close the interval's UTC start date once D+1 01:00 UTC has arrived."""
    if any(not isinstance(value, datetime) or value.utcoffset() is None
           for value in (data_interval_start, data_interval_end)):
        raise ValueError("R5 close requires a full midnight-to-midnight UTC interval")
    # Airflow supplies Pendulum subclasses; use plain aware UTC datetimes for
    # exact interval arithmetic and comparison to the standard-library clock.
    start = datetime.fromisoformat(data_interval_start.isoformat()).astimezone(UTC)
    end = datetime.fromisoformat(data_interval_end.isoformat()).astimezone(UTC)
    if start != start.replace(hour=0, minute=0, second=0, microsecond=0) or end - start != timedelta(days=1):
        raise ValueError("R5 close requires a full midnight-to-midnight UTC interval")
    earliest = end + timedelta(hours=1)
    if _utc_now() < earliest:
        raise RuntimeError(f"R5 close is eligible at {earliest.isoformat()}; rerun the task at or after that time")

    root = Path(root)
    if not root.is_absolute():
        raise ValueError("R5 close requires a private local fixture root")
    directory = root.lstat()
    if not stat.S_ISDIR(directory.st_mode) or directory.st_uid != os.geteuid() or directory.st_mode & 0o077:
        raise ValueError("R5 close requires a private local fixture root")

    day = start.date()
    refresh_once = _candidate_lock(root)
    warehouse = os.environ.get("ELP_R5_ICEBERG_WAREHOUSE")
    if warehouse or os.path.lexists(_snapshot_path(root, day)):
        rows = frozen_bronze_rows(day, root, warehouse)
    else:
        rows = json.loads((root / f"{day.isoformat()}.bronze.json").read_bytes())
    store = CloseStore("http://127.0.0.1:18123", user="rt_local")
    close = batch_daily_close(day, rows, store, root, refresh_once=refresh_once)
    if os.environ.get("ELP_R5_VERIFY_LOCAL_REDIS") == "1":
        from redis import Redis

        from ingest.realtime_final_cache import sync_final_cache

        finals = store.read_day(day)
        if len(finals) != len(close.final_rows):
            raise RuntimeError("cannot refresh cache from an incomplete final date")
        with Redis(host="127.0.0.1", port=16379, socket_connect_timeout=3, socket_timeout=3) as client:
            sync_final_cache(finals, client)
    return {"date": day.isoformat(), "silver_rows": len(close.silver_rows),
            "final_rows": len(close.final_rows), "differences": len(close.differences)}

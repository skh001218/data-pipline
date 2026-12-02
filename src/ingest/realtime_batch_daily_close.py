"""Freeze one normalized bronze date in local Parquet before finalizing its marts."""

import json
import os
from collections.abc import Callable, Iterable, Mapping
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Literal

import pyarrow as pa
import pyarrow.parquet as pq

from ingest.realtime_close_store import CloseStore, day_start_ms
from ingest.realtime_close_task import run_frozen_close
from ingest.realtime_daily_close import DAY_MS, DailyClose, Row, _event, _nonnegative_long

_SILVER_SCHEMA = pa.schema([
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("classification", pa.string(), nullable=False),
    pa.field("event_ts", pa.int64(), nullable=False),
    pa.field("normalized_json", pa.string(), nullable=False),
])
_INDEX_FIELDS = ("event_id", "classification", "event_ts")
_OPTIONAL_LONGS = {"category_id", "original_event_ts"}
_OPTIONAL_STRINGS = {"data_origin", "price_band", "session_key"}
# The normalized BronzeArchive payload with its classification and late flags.
_NORMALIZED_FIELDS = {
    *_INDEX_FIELDS, "late_1m", "late_5m", "event_type", "user_key", "product_id", "category_top",
    "price", "received_at", "offset", "brand", *_OPTIONAL_LONGS, *_OPTIONAL_STRINGS,
}

RefreshOnce = Callable[[Path, str, Callable[[], None]], Literal["ran_offline", "skipped_overlap"]]


def _silver_path(state_dir: Path, day: date) -> Path:
    return state_dir / f"{day.isoformat()}.silver.parquet"


def _canonical(row: Mapping[str, object]) -> str:
    return json.dumps(dict(row), sort_keys=True, separators=(",", ":"), allow_nan=False)


def _validated_rows(day: date, rows: Iterable[Mapping[str, object]]) -> tuple[Row, ...]:
    start = day_start_ms(day)
    by_id: dict[str, Row] = {}
    for row in rows:
        if row.keys() - _NORMALIZED_FIELDS:
            raise ValueError("bronze row contains fields outside the normalized event schema")
        event = _event(row, start, start + DAY_MS)
        if event.event_id in by_id:
            raise ValueError(f"duplicate bronze event_id {event.event_id}")
        for field in _OPTIONAL_LONGS.intersection(row):
            _nonnegative_long(row, field)
        for field in _OPTIONAL_STRINGS.intersection(row):
            if not isinstance(row[field], str):
                raise ValueError(f"invalid bronze {field} for event {event.event_id}")
        brand = row.get("brand")
        if brand is not None and not isinstance(brand, str):
            raise ValueError(f"invalid bronze brand for event {event.event_id}")
        by_id[event.event_id] = dict(row)
    return tuple(by_id[event_id] for event_id in sorted(by_id))


def _read_parquet(path: Path, day: date) -> tuple[Row, ...]:
    with pq.ParquetFile(path, page_checksum_verification=True) as parquet:
        if parquet.schema_arrow != _SILVER_SCHEMA:
            raise ValueError("invalid silver Parquet schema")
        entries = parquet.read().to_pylist()
    rows = []
    for entry in entries:
        payload = entry["normalized_json"]
        row = json.loads(payload)
        if (
            not isinstance(row, dict)
            or _canonical(row) != payload
            or any(row.get(field) != entry[field] for field in _INDEX_FIELDS)
        ):
            raise ValueError("silver Parquet columns disagree with normalized event payload")
        rows.append(row)
    return _validated_rows(day, rows)


def read_silver(state_dir: str | os.PathLike[str], day: date) -> tuple[Row, ...]:
    """Read and validate the physical silver snapshot in event-ID order."""
    day_start_ms(day)
    return _read_parquet(_silver_path(Path(state_dir), day), day)


def _persist_silver(path: Path, day: date, rows: tuple[Row, ...]) -> None:
    table = pa.Table.from_pylist([
        {**{field: row[field] for field in _INDEX_FIELDS}, "normalized_json": _canonical(row)}
        for row in rows
    ], schema=_SILVER_SCHEMA)
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        try:
            pq.write_table(table, handle, write_page_checksum=True)
            handle.flush()
            os.fsync(handle.fileno())
            if _read_parquet(temporary, day) != rows:
                raise ValueError("staged silver Parquet readback differs from bronze inputs")
            # A hard link publishes the complete file without replacing existing silver.
            os.link(temporary, path)
            directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            temporary.unlink(missing_ok=True)


def batch_daily_close(
    day: date,
    bronze: Iterable[Mapping[str, object]],
    store: CloseStore,
    state_dir: str | os.PathLike[str],
    *,
    refresh_once: RefreshOnce,
) -> DailyClose:
    """Run the close under the injected P5 lock using an existing private directory."""
    day_start_ms(day)
    state = Path(state_dir)
    key = f"batch_daily_close_{day:%Y_%m_%d}"
    result = None

    def close() -> None:
        nonlocal result
        expected = _validated_rows(day, bronze)
        path = _silver_path(state, day)
        if not os.path.lexists(path):
            _persist_silver(path, day, expected)
        persisted = read_silver(state, day)
        # Sorted full rows preserve both values and multiplicity. Validation rejects
        # duplicate IDs on each side before this comparison.
        if persisted != expected:
            raise ValueError("frozen silver Parquet differs from bronze inputs")
        result = run_frozen_close(day, persisted, store, state)

    status = refresh_once(state, key, close)
    if status == "skipped_overlap":
        raise RuntimeError(f"batch daily close overlap for {day.isoformat()}")
    if status != "ran_offline" or result is None:
        raise RuntimeError("P5 refresh did not run the batch daily close")
    return result

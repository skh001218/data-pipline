"""Read and pin a local Iceberg Bronze snapshot for one R5 close date."""

import json
import os
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit

from ingest.realtime_batch_daily_close import _validated_rows
from ingest.realtime_close_store import day_start_ms
from ingest.realtime_close_task import _day_lock, _persist

_MARKER = "BRONZE_SNAPSHOT="
_EXPORT_TIMEOUT_SECONDS = 60
_ARCHIVE_FIELDS = ("event_id", "event_ts", "classification", "offset", "received_at")


def _warehouse_uri(warehouse):
    error = "ELP_R5_ICEBERG_WAREHOUSE requires an absolute local path or a local file URI"
    if any(ord(char) < 32 for char in warehouse):
        raise ValueError(error)
    if warehouse.startswith("file:"):
        uri = urlsplit(warehouse)
        if uri.netloc or "?" in warehouse or "#" in warehouse:
            raise ValueError(error)
        warehouse = unquote(uri.path, errors="strict")
    if (not warehouse.startswith("/") or warehouse.startswith("//")
            or any(ord(char) < 32 for char in warehouse)):
        raise ValueError(error)
    # Hadoop Path(String) quotes the path itself, including spaces and percent signs.
    return f"file://{Path(warehouse)}"


def _export_bronze_snapshot(warehouse, day):
    """Invoke the local Java reader and return its date-scoped archive payload."""
    classpath = os.environ.get("ELP_R5_ICEBERG_CLASSPATH")
    if not classpath:
        raise ValueError("ELP_R5_ICEBERG_CLASSPATH is required to export an Iceberg snapshot")
    try:
        result = subprocess.run(
            ["java", "-cp", classpath, "elp.realtime.BronzeArchive", warehouse, day.isoformat(), "--snapshot"],
            capture_output=True, encoding="utf-8", check=True, timeout=_EXPORT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"BronzeArchive timed out exporting {day}") from exc
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"BronzeArchive failed exporting {day} (exit {exc.returncode})") from exc
    payloads = [line[len(_MARKER):] for line in result.stdout.split("\n") if line.startswith(_MARKER)]
    if len(payloads) != 1:
        raise ValueError("expected exactly one BRONZE_SNAPSHOT record from BronzeArchive")
    return json.loads(payloads[0])


def _snapshot_rows(snapshot):
    if not isinstance(snapshot, dict) or snapshot.keys() != {"snapshot_id", "rows"}:
        raise ValueError("invalid Bronze snapshot record")
    snapshot_id, rows = snapshot["snapshot_id"], snapshot["rows"]
    if type(snapshot_id) is not int or not -(1 << 63) <= snapshot_id < (1 << 63):
        raise ValueError("invalid Bronze snapshot ID")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("invalid Bronze snapshot rows")
    return snapshot_id, rows


def _normalized_row(row):
    payload = row.get("normalized_json")
    if not isinstance(payload, str):
        raise ValueError("invalid Bronze normalized JSON row")
    normalized = json.loads(payload)
    if not isinstance(normalized, dict):
        raise ValueError("invalid Bronze normalized JSON row")
    if "classification" in row:
        normalized.setdefault("classification", row["classification"])
    for field in _ARCHIVE_FIELDS:
        value = normalized.get(field)
        if field not in row or type(row[field]) is not type(value) or row[field] != value:
            raise ValueError(f"Bronze archive and normalized row disagree on {field}")
    return normalized


def _snapshot_path(root, day):
    return root / f"{day.isoformat()}.bronze.snapshot.json"


def frozen_bronze_rows(day, root, warehouse, *, export=_export_bronze_snapshot):
    """Return validated close rows, publishing the first date snapshot only once."""
    day_start_ms(day)
    stamp = day.isoformat()
    pin = _snapshot_path(root, day)
    with _day_lock(root / f"{stamp}.bronze.snapshot.lock"):
        if os.path.lexists(pin):
            saved = json.loads(pin.read_bytes())
            if not isinstance(saved, dict) or saved.pop("date", None) != stamp:
                raise ValueError("Bronze snapshot pin does not match the requested UTC date")
            _, rows = _snapshot_rows(saved)
            return _validated_rows(day, rows)

        if not warehouse:
            raise ValueError("ELP_R5_ICEBERG_WAREHOUSE is required to pin an Iceberg snapshot")
        snapshot_id, archive = _snapshot_rows(export(_warehouse_uri(warehouse), day))
        rows = _validated_rows(day, (_normalized_row(row) for row in archive))
        _persist(pin, {"date": stamp, "snapshot_id": snapshot_id, "rows": rows})
        return rows

"""Split the existing bounded B2 capture across a staged extract and Bronze promotion."""

from contextlib import contextmanager
from datetime import UTC, datetime
import fcntl
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from . import b2_capture


@contextmanager
def _capture_lock(root):
    # The existing B2 capture uses this lock for writers to the shared Iceberg catalog.
    with (root / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _head(table):
    snapshot = table.current_snapshot()
    return [str(table.metadata.table_uuid), snapshot.snapshot_id if snapshot else None]


def _rows(table, config_hash):
    ordered = sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["event_id"])
    if len({row["event_id"] for row in ordered}) != len(ordered):
        raise ValueError("duplicate Bronze event ID")
    if any(row["config_sha256"] != config_hash for row in ordered):
        raise ValueError("Bronze capture configuration changed")
    return [dict(row, created_at=row["created_at"].astimezone(UTC).isoformat()) for row in ordered]


class IcebergEventCapture:
    """Use B2's original overlap, identity, commit and readback rules for event_stream."""

    def __init__(self, source, bronze_root, work_root):
        self.source = source  # Context manager yielding a source connection.
        self.bronze_root = Path(bronze_root).resolve(strict=True)
        self.work_root = Path(work_root).resolve(strict=True)

    def extract(self, *, config_hash, capture_id):
        with _capture_lock(self.bronze_root), b2_capture.catalog(self.bronze_root) as cat:
            table = cat.load_table(b2_capture.LOG)
            base = _head(table)
            baseline = _rows(table, config_hash)
        # B2's stable API couples extraction with a commit. Run it on a private copy of
        # the pinned input so its watermark/rewind behavior does not touch shared Bronze.
        with TemporaryDirectory(prefix="b5-extract-", dir=self.work_root) as path:
            root = Path(path)
            with b2_capture.catalog(root) as cat:
                cat.create_namespace(b2_capture.NAMESPACE)
                private_log = cat.create_table(b2_capture.LOG, b2_capture.LOG_SCHEMA)
                if baseline:
                    _append_private(private_log, baseline)
                with self.source() as conn:
                    b2_capture.capture(conn, root, "incremental", config_hash, capture_id)
                private_log.refresh()
                proposal = _rows(private_log, config_hash)
        return {"base": base, "baseline": baseline, "proposal": proposal}

    def commit(self, extracted, *, config_hash, capture_id):
        baseline = extracted["baseline"]
        proposal = extracted["proposal"]
        existing_ids = {row["event_id"] for row in baseline}
        additions = [row for row in proposal if row["event_id"] not in existing_ids]
        if any(row["capture_run_id"] != capture_id for row in additions):
            raise ValueError("extracted event is not bound to this capture")
        with _capture_lock(self.bronze_root), b2_capture.catalog(self.bronze_root) as cat:
            table = cat.load_table(b2_capture.LOG)
            head = _head(table)
            current = _rows(table, config_hash)
            if head != extracted["base"] or current != baseline:
                # A crash can occur after the Iceberg commit, before the stage receipt.
                # Full row equality includes the new rows' capture_run_id.
                if not (additions and head[0] == extracted["base"][0] and current == proposal):
                    raise RuntimeError("stale Bronze extract")
            captured = b2_capture.commit_rows(
                table, b2_capture.LOG_SCHEMA, [_decode(row) for row in additions],
                ("event_id",), config_hash, None,
            )
            committed = _rows(table, config_hash)
            if committed != proposal or _head(table)[1] != captured["snapshot_id"]:
                raise RuntimeError("Bronze promotion differs from the pinned extract")
            return {"head": _head(table), "rows": committed}


def _decode(row):
    return dict(row, created_at=datetime.fromisoformat(row["created_at"]))


def _append_private(table, rows):
    table.append(pa.Table.from_pylist(
        [_decode(row) for row in rows], schema=b2_capture.LOG_SCHEMA
    ))

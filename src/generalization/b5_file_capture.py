"""Use the existing file readers as a B5 append-only Bronze capture."""

from datetime import UTC
from hashlib import file_digest, sha256
import io
import json
import os
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory

from ingest.archive import open_zip_csv
from ingest.identity import source_event_id

from . import b2_capture
from .b5_batch_capture import IcebergEventCapture, _capture_lock, _head, _rows
from .cli import _load
from .contracts import validate_contract
from .demo_input_events import map_nasa, map_rees46
from .demo_input_retail import map_retail
from .source_v2.validator import validate


_READERS = {
    "rees46": {".csv", ".zip"},
    "nasa_http": {".log", ".txt", ".gz"},
    "online_retail_ii": {".xlsx"},
}
_EVENT_LIMIT = 256  # Existing B3 synthetic B5 daily aggregate limit.


class FileEventCapture(IcebergEventCapture):
    """Capture immutable local files using the fixed B5 extract/commit interface.

    amount_minor(record) is a trusted, deterministic synthetic fixture projection.
    It receives the existing mapper's event row and returns a signed 64-bit integer.
    project_revision changes whenever that binding changes. The caller supplies the
    v1 reader contract, verified origin and a dedicated file Bronze root.
    """

    def __init__(self, source_config_bytes, *, reader_contract, input_root, bronze_root,
                 work_root, data_origin, amount_minor, project_revision,
                 max_zip_csv_bytes=None):
        super().__init__(source=None, bronze_root=bronze_root, work_root=work_root)
        if not isinstance(source_config_bytes, bytes):
            raise TypeError("B5 file source requires the original configuration bytes")
        source_config = _load(source_config_bytes)
        if validate(source_config) or source_config["connection"]["kind"] != "file":
            raise ValueError("invalid B5 file source configuration")
        self.source_id = source_config["source_id"]
        if self.source_id not in _READERS:
            raise ValueError("unsupported B5 file source")
        self.suffixes = _READERS[self.source_id]
        self.reader_contract = validate_contract(reader_contract)
        if self.reader_contract["source_id"] != self.source_id:
            raise ValueError("B5 file source and reader contract disagree")
        if (data_origin not in b2_capture.ORIGINS or not callable(amount_minor)
                or not isinstance(project_revision, str) or not project_revision.strip()):
            raise ValueError("B5 file origin and projection binding are required")
        self.origin = data_origin
        self.amount_minor = amount_minor
        self.policy_sha256 = _digest([self.reader_contract, self.origin, project_revision, max_zip_csv_bytes])
        self.source_config_sha256 = sha256(source_config_bytes).hexdigest()
        self.input_root = Path(input_root).resolve(strict=True)
        self.files = tuple(source_config["files"])
        self.max_zip_csv_bytes = max_zip_csv_bytes

    def extract(self, *, config_hash, capture_id):
        with _capture_lock(self.bronze_root), b2_capture.catalog(self.bronze_root) as cat:
            table = cat.load_table(b2_capture.LOG)
            base = _head(table)
            baseline = _rows(table, config_hash)
        previous = self._checkpoints(baseline)
        proposal = baseline.copy()
        checkpoints = {}
        paths = set()
        digests = set()
        with TemporaryDirectory(prefix="b5-file-", dir=self.work_root) as directory:
            for name in self.files:
                path = (self.input_root / name).resolve(strict=True)
                if (not path.is_relative_to(self.input_root) or not path.is_file()
                        or path.suffix not in self.suffixes or path in paths):
                    raise ValueError("unsupported or duplicate B5 file path")
                paths.add(path)
                # The same private bytes determine the hash, the reader's event IDs
                # and the rows promoted by commit. The original stays read-only.
                pinned = Path(directory) / ("input" + path.suffix)
                with path.open("rb") as source, pinned.open("wb") as target:
                    before = os.fstat(source.fileno())
                    copyfileobj(source, target)
                    after = os.fstat(source.fileno())
                    if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                        after.st_size, after.st_mtime_ns, after.st_ctime_ns
                    ):
                        raise ValueError("B5 source file changed during capture")
                with pinned.open("rb") as source:
                    digest = file_digest(source, "sha256").hexdigest()
                if digest in digests:
                    raise ValueError("duplicate B5 input file content")
                digests.add(digest)
                if name in previous:
                    if previous[name]["sha256"] != digest:
                        raise ValueError("B5 committed file changed")
                    checkpoints[name] = previous[name]
                    continue
                additions = self._read(pinned, name, digest, config_hash, capture_id)
                proposal.extend(additions)
                if len(proposal) > _EVENT_LIMIT:
                    raise ValueError("B5 synthetic fixture row limit exceeded")
                checkpoints[name] = {"sha256": digest, "records": len(additions)}
        if not previous.keys() <= checkpoints.keys():
            raise ValueError("B5 committed file removed from the source list")
        return {
            "base": base, "baseline": baseline,
            "proposal": sorted(proposal, key=lambda row: row["event_id"]),
            "file_checkpoint": {"source_config_sha256": self.source_config_sha256,
                                "policy_sha256": self.policy_sha256, "files": checkpoints},
        }

    def commit(self, extracted, *, config_hash, capture_id):
        committed = super().commit(extracted, config_hash=config_hash, capture_id=capture_id)
        return {**committed, "file_checkpoint": extracted["file_checkpoint"]}

    def _checkpoints(self, rows):
        records = {}
        for row in rows:
            if (row["source_id"] != self.source_id or row["capture_path"] != "file"
                    or row["data_origin"] != self.origin):
                raise ValueError("B5 file capture requires its own Bronze table")
            payload = json.loads(row["payload"])
            if payload["file_policy_sha256"] != self.policy_sha256:
                raise ValueError("B5 committed file policy changed")
            name, number, digest = row["source_table"], row["seq"], payload["source_file_id"]
            checkpoint = records.setdefault(name, {"sha256": digest, "records": set(),
                                                   "expected": payload["file_record_count"]})
            if (checkpoint["sha256"] != digest or number in checkpoint["records"]
                    or checkpoint["expected"] != payload["file_record_count"]
                    or row["event_id"] != source_event_id(digest, number)):
                raise ValueError("invalid B5 committed file checkpoint")
            checkpoint["records"].add(number)
        for checkpoint in records.values():
            numbers = checkpoint["records"]
            if numbers != set(range(1, checkpoint.pop("expected") + 1)):
                raise ValueError("incomplete B5 committed file checkpoint")
            checkpoint["records"] = len(numbers)
        return records

    def _read(self, path, name, digest, config_hash, capture_id):
        if self.source_id == "rees46":
            events = self._rees46(path, digest)
            timestamp = "created_at"
        elif self.source_id == "nasa_http":
            events = map_nasa(path, self.reader_contract)["access_log"]
            timestamp = "event_ts_utc"
        else:
            events = map_retail(path, self.reader_contract)["order_items"]
            timestamp = "created_at"
        rows = []
        for number, event in enumerate(events, 1):
            if event["event_id"] != source_event_id(digest, number):
                raise ValueError("B5 reader event identity differs from file checkpoint")
            created = event[timestamp]
            if created.utcoffset() is None:
                raise ValueError("B5 file event timestamp needs a timezone")
            amount = self.amount_minor(event)
            if type(amount) is not int or not -(2**63) <= amount < 2**63:
                raise ValueError("B5 file event requires an explicit integer amount_minor")
            rows.append(dict(
                source_id=self.source_id, source_table=name, capture_path="file",
                data_origin=self.origin, config_sha256=config_hash, capture_run_id=capture_id,
                event_id=event["event_id"], seq=number, created_at=created.astimezone(UTC).isoformat(),
                payload=b2_capture.canonical(dict(amount_minor=amount, source_file_id=digest,
                                                  file_record_count=len(events),
                                                  file_policy_sha256=self.policy_sha256)),
            ))
        return rows

    def _rees46(self, path, digest):
        if path.suffix == ".csv":
            with path.open(encoding="utf-8", newline="") as text:
                return map_rees46(text, digest)["app_events"]
        with path.open("rb") as binary, open_zip_csv(
            binary, max_uncompressed_bytes=self.max_zip_csv_bytes
        ) as (stream, _):
            text = io.TextIOWrapper(stream, encoding="utf-8", newline="")
            try:
                return map_rees46(text, digest)["app_events"]
            finally:
                text.detach()


def _digest(value):
    return sha256(b2_capture.canonical(value).encode()).hexdigest()

"""Ordered synthetic CDC with separate storage and acknowledgement boundaries.

CDCStorage is an offline in-memory durability model: retain it across consumer
restarts. It performs no IO and makes no claim about process or disk durability.
The optional local capture method verifies a synthetic raw batch before updating
that in-memory model; it does not write a restart checkpoint.
The input field ``lsn`` is only a synthetic integer position, never a native LSN.
Snapshot rows and changes must already belong to one consistent synthetic feed.
"""
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from lake_io import DatasetPolicy, LocalBackend, PathEscapeError
from lake_io.raw_reader import RawIntegrityError, open_raw_container


def _position(value):
    if type(value) is not int or value < 0:
        raise ValueError("synthetic integer position required")
    return value


def _name(value):
    if not isinstance(value, str) or not value:
        raise ValueError("nonempty table/key required")
    return value


def _serial(value):
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("finite JSON payload required") from exc


def _row(row, key):
    if (not isinstance(row, dict) or row.get("key") != key
            or row.get("data_origin") != "synthetic"):
        raise ValueError("matching synthetic row required")
    _serial(row)


@dataclass(frozen=True, eq=False)
class StagedChanges:
    """An owned, validated batch; staging does not change stored rows or position."""

    replay_duplicates: int
    _owner: object
    _revision: int
    _events: str
    _through: int


@dataclass(frozen=True, eq=False)
class StorageConfirmation:
    """Issued by this storage only after atomic state/history replacement."""

    _batch: StagedChanges
    _revision: int


@dataclass(frozen=True)
class LocalCaptureConfirmation:
    """Verified immutable raw batch identity and resulting synthetic position."""

    name: str
    version: str
    position: int
    replay_duplicates: int


class CDCStorage:
    """Retained synthetic sink holding current rows and exact change history.

    State and deduplication history cross the modeled durable boundary together.
    No INSERT/UPDATE business lifecycle rules are added: both replace a key's
    full after-image; DELETE removes that key. Identity includes the table.
    """

    def __init__(self, *, snapshot, checkpoint):
        self._initial = _position(checkpoint)
        self._acknowledged = checkpoint
        self._high = checkpoint
        self._revision = 0
        self._seen = {}
        self._rows = {}
        if not isinstance(snapshot, dict):
            raise ValueError("table-to-snapshot mapping required")
        for table, rows in snapshot.items():
            _name(table)
            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError("synthetic snapshot row required")
                key = _name(row.get("key"))
                _row(row, key)
                if (table, key) in self._rows:
                    raise ValueError("duplicate snapshot key")
                self._rows[table, key] = json.loads(_serial(row))

    @property
    def applied_count(self):
        return len(self._seen)

    def rows(self, table):
        return [deepcopy(row) for (name, key), row in sorted(self._rows.items())
                if name == table]

    def _evaluate(self, events):
        rows, seen = deepcopy(self._rows), self._seen.copy()
        high, previous, duplicates = self._high, None, 0
        for event in events:
            if not isinstance(event, dict):
                raise ValueError("change object required")
            required = {"lsn", "table", "key", "op", "after", "data_origin"}
            if not required <= event.keys():
                raise ValueError("incomplete change")
            position = _position(event["lsn"])
            if previous is not None and position < previous:
                raise ValueError("changes must be ordered by synthetic position")
            previous = position
            table, key = _name(event["table"]), _name(event["key"])
            op = event["op"]
            if event["data_origin"] != "synthetic" or op not in ("INSERT", "UPDATE", "DELETE"):
                raise ValueError("synthetic INSERT/UPDATE/DELETE required")
            if op == "DELETE":
                if event["after"] is not None:
                    raise ValueError("DELETE after-image must be null")
            else:
                _row(event["after"], key)
            identity = position, table, key
            payload = _serial(event)
            if identity in seen:
                if seen[identity] != payload:
                    raise ValueError("conflicting repeated CDC identity")
                duplicates += 1
                continue
            if position <= self._acknowledged or position < high:
                raise ValueError("unknown change behind stored position")
            seen[identity] = payload
            if op == "DELETE":
                rows.pop((table, key), None)
            else:
                rows[table, key] = deepcopy(event["after"])
            high = position
        return rows, seen, high, duplicates

    def persist(self, batch):
        """Validate ownership/revision, then atomically model durable application."""
        if not isinstance(batch, StagedChanges):
            raise ValueError("owned staged changes required")
        owner = batch._owner
        if (owner._storage is not self or owner._pending is not batch
                or batch._revision != self._revision
                or owner.checkpoint != self._acknowledged):
            raise ValueError("stale or foreign staged changes")
        rows, seen, high, _ = self._evaluate(json.loads(batch._events))
        self._rows, self._seen, self._high = rows, seen, high
        self._revision += 1
        receipt = StorageConfirmation(batch, self._revision)
        owner._receipt = receipt
        return receipt


class OfflineCDC:
    """Consumer for one retained synthetic storage and its confirmed checkpoint."""

    def __init__(self, storage, *, checkpoint):
        _position(checkpoint)
        if not isinstance(storage, CDCStorage) or checkpoint != storage._acknowledged:
            raise ValueError("resume requires the last acknowledged checkpoint")
        self._storage = storage
        self._checkpoint = checkpoint
        self._pending = None
        self._receipt = None

    @property
    def checkpoint(self):
        return self._checkpoint

    def stage(self, changes):
        # Freeze caller-owned input before validation and never consult fixture answers.
        events = _serial(list(changes))
        parsed = json.loads(events)
        if self.checkpoint != self._storage._acknowledged:
            raise ValueError("stale consumer checkpoint")
        _, _, _, duplicates = self._storage._evaluate(parsed)
        through = max((event["lsn"] for event in parsed), default=self.checkpoint)
        if through < self.checkpoint:
            raise ValueError("batch cannot move checkpoint backwards")
        batch = StagedChanges(duplicates, self, self._storage._revision, events, through)
        self._pending, self._receipt = batch, None
        return batch

    def capture_local(self, changes, *, root: Path) -> LocalCaptureConfirmation:
        """Confirm one batch in a fresh private local root before applying it.

        Use one writer and one consumer at a time. The caller owns scratch
        cleanup. Failed readback may leave an unconfirmed raw file, but does
        not modify the confirmed in-memory rows, history, or position.
        """
        if self._storage._high != self._storage._acknowledged:
            raise ValueError("unacknowledged CDC storage changes")
        prior = self.checkpoint
        batch = self.stage(changes)
        # Preserve the full staged after-images and bind them to both positions.
        payload = _serial({"from_position": prior, "through_position": batch._through,
                           "changes": json.loads(batch._events)}).encode("utf-8")
        version = sha256(payload).hexdigest()
        name = "changes.json"
        try:
            root = root.resolve()
            if root.is_relative_to(Path("/mnt")):
                raise ValueError("synthetic CDC root requires a local Linux filesystem")
            root.mkdir(mode=0o700, exist_ok=False)
            backend = LocalBackend(root, policy=DatasetPolicy("fault_test", batch_id="c" * 64))
            with NamedTemporaryFile(dir=root.parent) as source:
                source.write(payload)
                source.flush()
                backend.ingest_raw(source.name, name, expected_sha256=version)
        except (OSError, PathEscapeError):
            raise OSError("cdc_local_storage_failed") from None
        try:
            with open_raw_container(backend, name, version) as raw:
                if raw.read(len(payload) + 1) != payload:
                    raise RawIntegrityError("synthetic CDC batch differs")
        except (OSError, PathEscapeError):
            raise OSError("cdc_local_confirmation_failed") from None

        # Reader exit verifies the file again. Only then mutate the retained sink.
        self.advance(self._storage.persist(batch))
        return LocalCaptureConfirmation(name, version, self.checkpoint, batch.replay_duplicates)

    def advance(self, confirmation):
        """Acknowledge only this active batch's current storage confirmation."""
        if (not isinstance(confirmation, StorageConfirmation)
                or confirmation is not self._receipt
                or confirmation._batch is not self._pending
                or confirmation._revision != self._storage._revision
                or self.checkpoint != self._storage._acknowledged):
            raise ValueError("stale, foreign or missing storage confirmation")
        self._checkpoint = confirmation._batch._through
        self._storage._acknowledged = self._checkpoint
        self._pending, self._receipt = None, None

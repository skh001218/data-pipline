"""Ordered synthetic CDC with separate storage and acknowledgement boundaries.

CDCStorage is an offline in-memory durability model: retain it across consumer
restarts. It performs no IO and makes no claim about process or disk durability.
The optional local capture method verifies a synthetic raw batch before updating
that in-memory model; it does not write a restart checkpoint.
The input field ``lsn`` is only a synthetic integer position, never a native LSN.
Snapshot rows and changes must already belong to one consistent synthetic feed.
"""
from collections.abc import Mapping
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field
from hashlib import sha256
import json
import os
import re
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Literal
from uuid import uuid4

from lake_io import DatasetPolicy, LocalBackend, PathEscapeError
from lake_io.raw_reader import RawIntegrityError, open_raw_container

from .local_projection_binding import CDCProjectionBinding
from .paid_event_extraction import (
    OrderEvent, PaidEvent, TableEvent, project_order_events, project_paid_events, project_table_events,
)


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


def _row(row, key, *, origin="synthetic"):
    # Snapshot inputs keep their existing origin; change rows must match their envelope.
    if (not isinstance(row, dict) or row.get("key") != key
            or row.get("data_origin") != origin):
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
class LocalRetainedWALWarning:
    """Local warning detail in bytes; never sends an external notification."""

    retained_wal_bytes: int
    threshold_bytes: int
    code: Literal['retained_wal_threshold_exceeded'] = 'retained_wal_threshold_exceeded'


@dataclass(frozen=True)
class LocalCaptureConfirmation:
    """Verified immutable raw batch identity and resulting synthetic position."""

    name: str
    version: str
    position: int
    replay_duplicates: int
    # Injected run observations are report-only; None is not a measured zero.
    slot_lag_bytes: int | None = None
    retained_wal_bytes: int | None = None
    retained_wal_warning: LocalRetainedWALWarning | None = None
    received_changes: int = field(kw_only=True)
    applied_changes: int = field(kw_only=True)
    from_position: int = field(kw_only=True)
    through_position: int = field(kw_only=True)


def _local_confirmation(name: str, version: str, prior: int, through: int,
                        batch: StagedChanges, received: int) -> LocalCaptureConfirmation:
    # Reuse the serialized batch endpoints and keep the legacy position at its upper edge.
    return LocalCaptureConfirmation(
        name, version, through, batch.replay_duplicates,
        received_changes=received, applied_changes=received - batch.replay_duplicates,
        from_position=prior, through_position=through,
    )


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

    def _changes_for_key(self, table: str, key: str) -> tuple[dict, ...]:
        # Decode the same canonical records used for change identity and deduplication.
        return tuple(json.loads(payload) for (_, name, row_key), payload in self._seen.items()
                     if name == table and row_key == key)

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
            op, origin = event["op"], event["data_origin"]
            # Preserve legacy synthetic fixtures while allowing the two replay origins.
            if origin not in ("synthetic", "replay", "simulated_change") or op not in ("INSERT", "UPDATE", "DELETE"):
                raise ValueError("synthetic INSERT/UPDATE/DELETE required")
            if op == "DELETE":
                if event["after"] is not None:
                    raise ValueError("DELETE after-image must be null")
            else:
                _row(event["after"], key, origin=origin)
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

    @classmethod
    def start_local(cls, root: Path, *, snapshot, checkpoint: int) -> "LocalCDCSession":
        """Confirm an isolated initial snapshot and its starting position before returning."""
        return LocalCDCSession(root, snapshot=snapshot, checkpoint=checkpoint)

    @classmethod
    def reopen_local(cls, root: Path) -> "LocalCDCSession":
        """Restore a previously confirmed local fixture through the verified raw reader."""
        return LocalCDCSession.reopen(root)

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
        confirmed_changes = json.loads(batch._events)
        through = batch._through
        payload = _serial({"from_position": prior, "through_position": through,
                           "changes": confirmed_changes}).encode("utf-8")
        name = "changes.json"
        try:
            root = _local_root(root)
            root.mkdir(mode=0o700, exist_ok=False)
            backend = _local_backend(root)
        except (OSError, PathEscapeError):
            raise OSError("cdc_local_storage_failed") from None
        version = sha256(payload).hexdigest()
        _store_verified_raw(backend, name, payload, version=version)

        # Reader exit verifies the file again. Only then mutate the retained sink.
        self.advance(self._storage.persist(batch))
        return _local_confirmation(name, version, prior, through, batch, len(confirmed_changes))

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


_CHECKPOINT = "checkpoint.json"
_LOCAL_BATCH_BYTES = 1 << 20  # This path is only for small synthetic fixtures.
_POSITION_BYTES = 256
_BOUND_POSITION_BYTES = 4096
_NAME = re.compile(r"cdc-[0-9a-f]{32}\.json")
_VERSION = re.compile(r"[0-9a-f]{64}")


def _local_root(root: Path) -> Path:
    resolved = root.resolve()
    if resolved.is_relative_to(Path("/mnt")):
        raise ValueError("synthetic CDC root requires a local Linux filesystem")
    return resolved


def _local_backend(root: Path) -> LocalBackend:
    return LocalBackend(root, policy=DatasetPolicy("fault_test", batch_id="c" * 64))


def _store_verified_raw(backend: LocalBackend, name: str, payload: bytes, *, version: str) -> None:
    # Share #204's immutable write, full-byte readback, and reader-exit verification.
    try:
        with NamedTemporaryFile(dir=backend.root.parent) as source:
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


class LocalCDCCheckpointStorageError(OSError):
    """A batch could not replace its checkpoint; only the previous position is confirmed."""

    def __init__(self, last_confirmed_position: int):
        self.reason = "cdc_local_checkpoint_storage_failed"
        self.last_confirmed_position = last_confirmed_position
        super().__init__(self.reason)


def _write_position(root: Path, record: bytes, *, last_confirmed_position: int | None = None) -> None:
    # Sync the private sibling first. Replacement is the only commit point.
    temporary = None
    try:
        with NamedTemporaryFile(dir=root, prefix=".checkpoint-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(record)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, root / _CHECKPOINT)
    except OSError:
        if temporary is not None:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
        if last_confirmed_position is None:
            raise OSError("cdc_local_checkpoint_storage_failed") from None
    else:
        return
    # Raise outside the handler so the underlying OS error is not attached to the report.
    raise LocalCDCCheckpointStorageError(last_confirmed_position) from None


def _read_position(root: Path) -> bytes:
    # Never follow a checkpoint symlink or block reading a special file.
    fd = os.open(root / _CHECKPOINT, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("invalid checkpoint file")
        record = stream.read(_BOUND_POSITION_BYTES + 1)
    if len(record) > _BOUND_POSITION_BYTES:
        raise ValueError("invalid checkpoint file")
    return record


def _prepare_local_history(backend: LocalBackend, encoded: str, position: int,
                           binding: CDCProjectionBinding | None = None) -> tuple[str, str, bytes]:
    """Verify history bytes and prepare the pointer without making them current."""
    payload = encoded.encode("utf-8")
    if len(payload) > _LOCAL_BATCH_BYTES:
        raise ValueError("synthetic CDC history too large")
    name = f"cdc-{uuid4().hex}.json"
    version = sha256(payload).hexdigest()
    record: dict[str, object] = {"name": name, "version": version, "position": position}
    if binding is not None:
        record["binding"] = binding.record()
    pointer = _serial(record).encode("utf-8")
    if len(pointer) > (_BOUND_POSITION_BYTES if binding is not None else _POSITION_BYTES):
        raise ValueError("synthetic CDC position record too large")
    _store_verified_raw(backend, name, payload, version=version)
    return name, version, pointer


@dataclass(frozen=True)
class _SelectedCDCCheckpoint:
    """Pin a validated pointer and its immutable raw-file identity for a later read."""

    root: Path
    pointer: bytes
    name: str
    version: str
    position: int
    binding: CDCProjectionBinding | None


class _CDCProjectionBindingError(ValueError):
    """Report a pre-read policy rejection without treating it as raw corruption."""


class LocalCDCSession:
    """Single-writer synthetic CDC session backed by one verified history per position."""

    def __init__(self, root: Path, *, snapshot, checkpoint: int):
        initial = _serial({"snapshot": snapshot, "initial_position": checkpoint, "batches": []})
        storage, consumer = self._replay(json.loads(initial))
        root = _local_root(root)
        root.mkdir(mode=0o700, exist_ok=False)
        self._backend = _local_backend(root)
        _, _, pointer = _prepare_local_history(self._backend, initial, consumer.checkpoint)
        # Even with zero changes, only the atomically selected raw version is restorable.
        _write_position(root, pointer)
        self._state = storage, consumer, initial, pointer, None
        self._fresh_snapshot = True

    @staticmethod
    def _replay(history):
        # Rebuild a private sink through the normal CDC validation/receipt rules.
        keys = {"snapshot", "initial_position", "batches"}
        if type(history) is not dict or set(history) not in (keys, keys | {"replay_plan_sha256"},
                                                         keys | {"replay_plan_sha256", "binding"}):
            raise ValueError("invalid CDC history")
        if type(history["batches"]) is not list:
            raise ValueError("invalid CDC history batches")
        if "replay_plan_sha256" in history:
            plan = history["replay_plan_sha256"]
            if type(plan) is not str or not _VERSION.fullmatch(plan) or not history["batches"]:
                raise ValueError("invalid CDC replay plan hash")
        position = _position(history["initial_position"])
        binding = CDCProjectionBinding.from_record(history["binding"]) if "binding" in history else None
        if binding is not None and (position != 0 or history["snapshot"] != {binding.table: []}):
            raise ValueError("invalid CDC bound snapshot")
        storage = CDCStorage(snapshot=history["snapshot"], checkpoint=position)
        consumer = OfflineCDC(storage, checkpoint=position)
        for envelope in history["batches"]:
            if type(envelope) is not dict or set(envelope) != {"from_position", "through_position", "changes"}:
                raise ValueError("invalid CDC batch envelope")
            if (_position(envelope["from_position"]) != consumer.checkpoint
                    or type(envelope["changes"]) is not list):
                raise ValueError("CDC batch prefix mismatch")
            if binding is not None and any(type(change) is not dict or change.get("table") != binding.table
                                           for change in envelope["changes"]):
                raise ValueError("CDC bound table mismatch")
            batch = consumer.stage(envelope["changes"])
            if batch._through != _position(envelope["through_position"]):
                raise ValueError("CDC batch position mismatch")
            consumer.advance(storage.persist(batch))
        return storage, consumer

    @classmethod
    def reopen(cls, root: Path, *, projection: CDCProjectionBinding | None = None) -> "LocalCDCSession":
        """Open only the selected raw version and expose no partial replay."""
        return cls._restore_selected(cls._select_checkpoint(root, projection=projection))

    @classmethod
    def reopen_projection_pair(
        cls, first: tuple[Path, CDCProjectionBinding], second: tuple[Path, CDCProjectionBinding],
    ) -> tuple["LocalCDCSession", "LocalCDCSession"]:
        """Validate both pointers before either selected raw file is opened."""
        left = cls._select_checkpoint(first[0], projection=first[1])
        right = cls._select_checkpoint(second[0], projection=second[1])
        return cls._restore_selected(left), cls._restore_selected(right)

    @staticmethod
    def _select_checkpoint(root: Path, *, projection: CDCProjectionBinding | None) -> _SelectedCDCCheckpoint:
        """Read and verify only the pointer; never touch its referenced raw file here."""
        if projection is not None and not isinstance(root, Path):
            raise ValueError("cdc_projection_root_required")
        try:
            resolved = _local_root(root)
            info = resolved.stat()
            if (resolved != root.absolute() or not stat.S_ISDIR(info.st_mode)
                    or info.st_uid != os.getuid() or info.st_mode & 0o077):
                raise ValueError("private synthetic CDC root required")
            pointer = _read_position(resolved)
            record = json.loads(pointer)
            keys = {"name", "version", "position"}
            if type(record) is not dict or set(record) not in (keys, keys | {"binding"}):
                raise ValueError("invalid checkpoint record")
            name, version = record["name"], record["version"]
            position = _position(record["position"])
            if (type(name) is not str or not _NAME.fullmatch(name)
                    or type(version) is not str or not _VERSION.fullmatch(version)
                    or _serial(record).encode("utf-8") != pointer):
                raise ValueError("invalid checkpoint identity")
            binding = CDCProjectionBinding.from_record(record["binding"]) if "binding" in record else None
            if binding is None and len(pointer) > _POSITION_BYTES:
                raise ValueError("invalid checkpoint file")
            # Compare provenance/policy on the exact pointer that selects the immutable raw version.
            if projection is not None:
                if binding is None:
                    raise _CDCProjectionBindingError("cdc_store_binding_unconfirmed")
                if not binding.permits_projection(projection):
                    raise _CDCProjectionBindingError("cdc_store_binding_mismatch")
            return _SelectedCDCCheckpoint(resolved, pointer, name, version, position, binding)
        except _CDCProjectionBindingError:
            raise
        except (OSError, PathEscapeError, ValueError, TypeError, RecursionError):
            raise OSError("cdc_local_checkpoint_restore_failed") from None

    @classmethod
    def _restore_selected(cls, selected: _SelectedCDCCheckpoint) -> "LocalCDCSession":
        """Verify and restore the exact selected history without reopening the pointer."""
        resolved, pointer = selected.root, selected.pointer
        name, version, position, binding = selected.name, selected.version, selected.position, selected.binding
        try:
            backend = _local_backend(resolved)
            with open_raw_container(backend, name, version) as raw:
                payload = raw.read(_LOCAL_BATCH_BYTES + 1)
                if len(payload) > _LOCAL_BATCH_BYTES:
                    raise ValueError("synthetic CDC history too large")
            history = json.loads(payload)
            if type(history) is not dict or history.get("binding") != (binding.record() if binding else None):
                raise ValueError("checkpoint and raw bindings differ")
            encoded = _serial(history)
            if encoded.encode("utf-8") != payload:
                raise ValueError("invalid CDC history encoding")
            storage, consumer = cls._replay(history)
            if consumer.checkpoint != position:
                raise ValueError("checkpoint and raw positions differ")
        except (OSError, PathEscapeError, ValueError, TypeError, RecursionError):
            raise OSError("cdc_local_checkpoint_restore_failed") from None
        session = cls.__new__(cls)
        session._backend = backend
        session._state = storage, consumer, encoded, pointer, history.get("replay_plan_sha256")
        session._fresh_snapshot = False
        return session

    @property
    def checkpoint(self) -> int:
        return self._state[1].checkpoint

    @property
    def applied_count(self) -> int:
        return self._state[0].applied_count

    def rows(self, table):
        return self._state[0].rows(table)

    def confirmed_changes(self, table: str, key: str) -> tuple[dict, ...]:
        """Read detached, deduplicated changes from the selected history in position order."""
        return self._state[0]._changes_for_key(table, key)

    def paid_events(self, source_id: str, events_from: Mapping[str, str]) -> tuple[PaidEvent, ...]:
        """Project only this session's confirmed synthetic orders, never trial rows."""
        return project_paid_events(source_id, events_from, self.rows("orders"))

    def order_events(self, source_id: str, events_from: Mapping[str, str]) -> tuple[OrderEvent, ...]:
        """Project declared events from this session's confirmed synthetic orders only."""
        return project_order_events(source_id, events_from, self.rows("orders"))

    def table_events(self, source_id: str, table: str, *, key: str,
                     events_from: Mapping[str, str]) -> tuple[TableEvent, ...]:
        """Extract declared events from the named table's confirmed synthetic rows."""
        return project_table_events(source_id, table, key=key, events_from=events_from, rows=self.rows(table))

    def require_replay_target(self, table: str) -> None:
        """Require a dedicated empty snapshot and verified history for this one table."""
        history = json.loads(self._state[2])
        # An undeclared or different empty table is not equivalent to the requested target.
        if history["snapshot"] != {table: []} or any(
            change["table"] != table for batch in history["batches"] for change in batch["changes"]
        ):
            raise ValueError("replay_cdc_storage_target_mismatch")

    def confirmed_replay_checkpoint(self) -> dict[str, object] | None:
        """Rebuild the producer token from the confirmed CDC state only."""
        _, consumer, encoded, _, stored_plan = self._state
        if stored_plan is None:
            # An empty confirmed batch is history too, unlike a starting snapshot.
            if json.loads(encoded)["batches"]:
                raise ValueError("replay_cdc_plan_unbound")
            return None
        return {"schedule_sha256": stored_plan, "seq": consumer.checkpoint}

    def require_replay_plan(self, replay_plan_sha256: str) -> None:
        """Accept an existing verified plan or a snapshot without a confirmed batch."""
        if type(replay_plan_sha256) is not str or not _VERSION.fullmatch(replay_plan_sha256):
            raise ValueError("invalid CDC replay plan hash")
        stored = self.confirmed_replay_checkpoint()
        if stored is not None and stored["schedule_sha256"] != replay_plan_sha256:
            raise ValueError("replay_cdc_plan_mismatch")

    def capture_local(self, changes, *, replay_plan_sha256: str | None = None,
                      _binding: CDCProjectionBinding | None = None) -> LocalCaptureConfirmation:
        """Verify the candidate, then atomically select its history and optional replay plan."""
        storage, consumer, encoded, previous, stored_plan = self._state
        if replay_plan_sha256 is not None:
            self.require_replay_plan(replay_plan_sha256)
        elif stored_plan is not None:
            # An ordinary CDC append cannot extend the history of a bound replay.
            raise ValueError("replay_cdc_plan_mismatch")
        root = self._backend.root
        try:
            current = _read_position(root)
        except FileNotFoundError:
            current = None
        if current != previous:
            raise ValueError("stale local CDC session; reopen required")

        history = json.loads(encoded)
        previous_binding = history.get("binding")
        # Only an original empty replay target may acquire provenance. Never certify a legacy prefix.
        if _binding is not None:
            if previous_binding is not None and previous_binding != _binding.record():
                raise ValueError("cdc_store_binding_mismatch")
            if previous_binding is None and not (self._fresh_snapshot and not history["batches"]
                    and history["initial_position"] == 0 and history["snapshot"] == {_binding.table: []}):
                _binding = None
        # A write not backed by YAML may continue as legacy, but cannot retain the source attestation.
        if _binding is None:
            history.pop("binding", None)
        elif replay_plan_sha256 is None:
            raise ValueError("cdc_store_binding_unconfirmed")
        else:
            history["binding"] = _binding.record()

        # Apply only to an isolated copy; pointer failure cannot mutate confirmed rows.
        trial_storage = deepcopy(storage)
        trial = OfflineCDC(trial_storage, checkpoint=consumer.checkpoint)
        batch = trial.stage(changes)
        trial.advance(trial_storage.persist(batch))
        # The existing raw digest binds the plan to the same history and position commit.
        if replay_plan_sha256 is not None:
            history["replay_plan_sha256"] = replay_plan_sha256
        confirmed_changes = json.loads(batch._events)
        if _binding is not None and any(change["table"] != _binding.table for change in confirmed_changes):
            raise ValueError("cdc_store_binding_mismatch")
        prior, through = consumer.checkpoint, trial.checkpoint
        history["batches"].append({"from_position": prior,
                                   "through_position": through,
                                   "changes": confirmed_changes})
        encoded = _serial(history)
        name, version, pointer = _prepare_local_history(self._backend, encoded, through, _binding)
        confirmed = _local_confirmation(name, version, prior, through, batch, len(confirmed_changes))
        new_state = trial_storage, trial, encoded, pointer, replay_plan_sha256
        _write_position(root, pointer, last_confirmed_position=prior)
        self._state = new_state
        self._fresh_snapshot = False
        return confirmed

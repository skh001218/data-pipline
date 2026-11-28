"""Verify a staged incremental batch in a fresh, synthetic-only local raw store."""
from collections.abc import Callable, Iterable, Mapping
from contextlib import suppress
from dataclasses import asdict, dataclass
from datetime import date
from hashlib import sha256
import json
import os
import re
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile

from lake_io import DatasetPolicy, LocalBackend, PathEscapeError
from lake_io.raw_reader import RawIntegrityError, open_raw_container

from .local_projection_binding import projection_rules_allow
from .incremental_overlap import (
    EventRow, KeyComparison, _clock, compare_keys, recover_missing_dates, stage_overlap,
)


_CHECKPOINT = "checkpoint.json"
_VERSION = re.compile(r"[0-9a-f]{64}")
_BOUND_CHECKPOINT_LIMIT = 4096
_UTC_DAY_US = 86_400_000_000
_EPOCH_DAY = date(1970, 1, 1)


@dataclass(frozen=True)
class LocalDayKeyAudit:
    """Structured local key discrepancy for one explicitly selected UTC day."""

    day: date
    comparison: KeyComparison


@dataclass(frozen=True)
class LocalIncrementalRunReport:
    """Counts and inclusive UTC microsecond bounds of one confirmed overlap window."""

    read_rows: int
    confirmed_rows: int
    duplicate_rows: int
    window_start_us: int
    window_end_us: int


@dataclass(frozen=True)
class IncrementalStoreBinding:
    """Persist the validated source, table, field mapping and privacy rules."""

    source_id: str
    table: str
    key: str
    time: str
    pii: tuple[tuple[str, str], ...]

    def record(self) -> dict:
        return dict(source_id=self.source_id, table=self.table, key=self.key, time=self.time, pii=dict(self.pii))

    @classmethod
    def from_record(cls, record: object) -> "IncrementalStoreBinding":
        if type(record) is not dict or set(record) != {"source_id", "table", "key", "time", "pii"}:
            raise ValueError("invalid checkpoint binding")
        identity = tuple(record[field] for field in ("source_id", "table", "key", "time"))
        pii = record["pii"]
        if (not all(type(value) is str and value.strip() for value in identity) or type(pii) is not dict
                or not all(type(column) is str and rule in ("drop", "hash", "keep")
                           for column, rule in pii.items())):
            raise ValueError("invalid checkpoint binding")
        return cls(*identity, pii=tuple(sorted(pii.items())))

    def permits_projection(self, request: "IncrementalStoreBinding") -> bool:
        # A request may add drops, but cannot remove protection recorded during capture.
        return ((self.source_id, self.table, self.key, self.time) ==
                (request.source_id, request.table, request.key, request.time)
                and projection_rules_allow(self.pii, request.pii))


class _ProjectionBindingError(ValueError):
    """An expected pre-read policy rejection, separate from storage corruption."""


def _partition_utc_day(rows: tuple[EventRow, ...], day: date) -> tuple[list[EventRow], list[EventRow]]:
    # Select the half-open UTC day without converting through a local clock.
    if type(day) is not date:
        raise ValueError("incremental_recovery_utc_date_required")
    start = (day - _EPOCH_DAY).days * _UTC_DAY_US
    end = start + _UTC_DAY_US
    selected, retained = [], []
    for row in rows:
        (selected if start <= row.event_us < end else retained).append(row)
    return selected, retained


def _payload(prior: int, next_position: int, rows: tuple[EventRow, ...],
             binding: IncrementalStoreBinding | None = None) -> bytes:
    # The digest of these exact bytes binds both positions and all rows.
    payload: dict[str, object] = {"prior_watermark_us": prior, "next_watermark_us": next_position,
               "rows": [asdict(row) for row in rows]}
    if binding is not None:
        payload["binding"] = binding.record()
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _raw_name(version: str) -> str:
    return f"incremental-{version}.json"


def _root(path: Path) -> Path:
    root = path.resolve()
    if root.is_relative_to(Path("/mnt/c")):
        raise ValueError("synthetic_raw_root_requires_linux_filesystem")
    return root


def _backend(root: Path) -> LocalBackend:
    return LocalBackend(root, policy=DatasetPolicy("fault_test", batch_id="0" * 64))


def _checkpoint_bytes(position: int, version: str, binding: IncrementalStoreBinding | None = None) -> bytes:
    """Keep the legacy pointer encoding when no validated binding exists."""
    record: dict[str, object] = {"position": position, "version": version}
    if binding is not None:
        record["binding"] = binding.record()
    return json.dumps(record).encode("utf-8")


class LocalIncrementalCheckpointStorageError(OSError):
    """Report the last stored watermark in UTC epoch microseconds, if any."""

    def __init__(self, last_confirmed_watermark_us: int | None):
        self.reason = "incremental_checkpoint_storage_failed"
        self.last_confirmed_watermark_us = last_confirmed_watermark_us
        super().__init__(self.reason)


def _write_checkpoint(root: Path, position: int, version: str, binding: IncrementalStoreBinding | None,
                      *, before_replace: Callable[[], None] | None = None,
                      last_confirmed_watermark_us: int | None = None) -> None:
    # Sync a private sibling before the single commit point. No fallible I/O
    # follows replacement; this is atomic for local reopen, not power-loss proof.
    temporary = None
    try:
        with NamedTemporaryFile(dir=root, prefix=".checkpoint-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(_checkpoint_bytes(position, version, binding))
            stream.flush()
            os.fsync(stream.fileno())
        # This optimistic check is not an atomic compare-and-swap with the rename.
        if before_replace is not None:
            before_replace()
        os.replace(temporary, root / _CHECKPOINT)
        temporary = None
    except OSError:
        # Construct the safe error here but raise only after leaving the OS error handler.
        failure = LocalIncrementalCheckpointStorageError(last_confirmed_watermark_us)
    else:
        return
    finally:
        if temporary is not None:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
    raise failure from None


def _read_checkpoint(root: Path) -> tuple[int, str, IncrementalStoreBinding | None]:
    # Do not follow links or block on special files in the private fixture root.
    fd = os.open(root / _CHECKPOINT, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("invalid checkpoint file")
        data = stream.read(_BOUND_CHECKPOINT_LIMIT + 1)
    if len(data) > _BOUND_CHECKPOINT_LIMIT:
        raise ValueError("invalid checkpoint file")
    record = json.loads(data)
    if type(record) is not dict or set(record) not in ({"position", "version"}, {"position", "version", "binding"}):
        raise ValueError("invalid checkpoint record")
    position, version = record["position"], record["version"]
    if not _clock(position) or type(version) is not str or _VERSION.fullmatch(version) is None:
        raise ValueError("invalid checkpoint record")
    # Round-trip equality also rejects duplicate keys or accidental format changes.
    binding = IncrementalStoreBinding.from_record(record["binding"]) if "binding" in record else None
    if (binding is None and len(data) > 256) or _checkpoint_bytes(position, version, binding) != data:
        raise ValueError("invalid checkpoint encoding")
    return position, version, binding


class SyntheticIncrementalCapture:
    """Single-writer fixture for atomic local reopen; not a production restart store."""

    def __init__(self, root: Path, *, watermark_us: int):
        if not _clock(watermark_us):
            raise ValueError("invalid_incremental_window")
        root = _root(root)
        # Never open an existing lake or reuse its raw namespace for synthetic writes.
        root.mkdir(mode=0o700, exist_ok=False)
        self._backend = _backend(root)
        self._state: tuple[int, tuple[EventRow, ...]] = (watermark_us, ())
        self._binding: IncrementalStoreBinding | None = None
        self._confirmed_version: str | None = None

    @classmethod
    def reopen(cls, root: Path, *, projection: IncrementalStoreBinding | None = None) -> "SyntheticIncrementalCapture":
        """Rebuild from a private fixture's checkpoint and its verified immutable raw batch."""
        try:
            resolved = _root(root)
            info = resolved.stat()
            if resolved != root.absolute() or not stat.S_ISDIR(info.st_mode) or (
                info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077
            ):
                raise ValueError("private synthetic raw root required")
            position, version, binding = _read_checkpoint(resolved)
            # Check the same pointer used to select the raw version, before opening rows.
            if projection is not None:
                if binding is None:
                    raise _ProjectionBindingError("incremental_store_binding_unconfirmed")
                if not binding.permits_projection(projection):
                    raise _ProjectionBindingError("incremental_store_binding_mismatch")
            backend = _backend(resolved)
            with open_raw_container(backend, _raw_name(version), version) as stream:
                raw_bytes = stream.read()
                batch = json.loads(raw_bytes)
                prior = batch["prior_watermark_us"]
                next_position = batch["next_watermark_us"]
                if not _clock(prior) or not _clock(next_position) or not prior <= next_position == position:
                    raise ValueError("raw checkpoint mismatch")
                rows = tuple(EventRow(**row) for row in batch["rows"])
                # Reuse overlap row validation without reading any new events.
                checked = stage_overlap(rows, (), watermark_us=position, cut_us=position, overlap_minutes=1)
                if _payload(prior, position, checked.rows, binding) != raw_bytes:
                    raise ValueError("raw batch shape mismatch")
        except _ProjectionBindingError:
            raise
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            raise OSError("incremental_checkpoint_restore_failed") from None
        capture = cls.__new__(cls)
        capture._backend = backend
        capture._state = position, checked.rows
        capture._binding = binding
        capture._confirmed_version = version
        return capture

    def _next_binding(self, declaration: IncrementalStoreBinding | None) -> IncrementalStoreBinding | None:
        # Never certify an existing unbound prefix. Legacy writes may continue but cannot claim provenance.
        if declaration is None or (self._confirmed_version is not None and self._binding is None):
            return None
        if self._binding is not None and self._binding != declaration:
            raise ValueError("incremental_store_binding_mismatch")
        if len(_checkpoint_bytes(2**63 - 1, "0" * 64, declaration)) > _BOUND_CHECKPOINT_LIMIT:
            raise ValueError("incremental_store_binding_too_large")
        return declaration

    @property
    def backend(self) -> LocalBackend:
        """Expose the isolated lake interface for independent readback."""
        return self._backend

    @property
    def watermark_us(self) -> int:
        return self._state[0]

    def confirmed_rows(self) -> tuple[EventRow, ...]:
        """Return the immutable local storage rows; this is not a privacy-filtered output."""
        return self._state[1]

    def confirm_replay_inserts(self, visible: Iterable[dict], *, cut_us: int,
                               overlap_minutes: int,
                               _binding: IncrementalStoreBinding | None = None,
                               report: Callable[[LocalIncrementalRunReport], None] | None = None) -> tuple[str, str]:
        """Confirm a caller-visible replay snapshot in the original event clock."""
        # The simulated mutation stream (including its setup INSERT) belongs to CDC.
        inserts = (EventRow.from_replay(row) for row in visible
                   if row.get("op") == "INSERT" and row.get("data_origin") == "replay")
        return self.confirm(inserts, cut_us=cut_us, overlap_minutes=overlap_minutes, _binding=_binding, report=report)

    def audit_local_day(self, day: date, source_keys: Iterable[str] | None) -> LocalDayKeyAudit:
        """Compare only the chosen UTC day's full inventory without rereading or writing."""
        state = self._state
        selected, _ = _partition_utc_day(state[1], day)
        audit = LocalDayKeyAudit(day, compare_keys(selected, source_keys))
        # The inventory may take time to consume; check the saved pointer before returning a verdict.
        self._require_recovery_state(state)
        return audit

    def _require_recovery_state(self, state: tuple[int, tuple[EventRow, ...]]) -> None:
        """Compare the audited state with the saved position, version and YAML binding."""
        if self._state is not state:
            raise ValueError("incremental_recovery_state_changed")
        expected = (state[0], self._confirmed_version, self._binding) if self._confirmed_version is not None else None
        try:
            current = _read_checkpoint(self.backend.root)
        except FileNotFoundError:
            current = None
        except (OSError, ValueError, TypeError, RecursionError):
            raise ValueError("incremental_recovery_state_changed") from None
        if current != expected:
            raise ValueError("incremental_recovery_state_changed")

    def audit_and_recover_local_day(
        self, day: date, source_keys: Iterable[str] | None, *,
        notify: Callable[[LocalDayKeyAudit], None],
        reread_day: Callable[[date], Iterable[EventRow]],
        _binding: IncrementalStoreBinding | None = None,
    ) -> tuple[KeyComparison, tuple[str, str] | None]:
        """Report confirmed missing keys locally before attempting a single-day repair."""
        self._next_binding(_binding)
        keys = None if source_keys is None else tuple(source_keys)
        state = self._state
        audit = self.audit_local_day(day, keys)
        if not audit.comparison.missing:
            return audit.comparison, None
        self._require_recovery_state(state)
        # Notification may run another writer; do not reread against an obsolete snapshot.
        notify(audit)
        self._require_recovery_state(state)
        return self.recover_local_day(day, keys, reread_day=reread_day, _binding=_binding)

    def recover_local_day(
        self, day: date, source_keys: Iterable[str] | None, *,
        reread_day: Callable[[date], Iterable[EventRow]],
        _binding: IncrementalStoreBinding | None = None,
    ) -> tuple[KeyComparison, tuple[str, str] | None]:
        """Attempt one repair of the selected day; keep the other days and the cut."""
        binding = self._next_binding(_binding)
        state = self._state
        saved, rows = state
        selected, retained = _partition_utc_day(rows, day)
        keys = None if source_keys is None else tuple(source_keys)
        # Validate the inventory before mapping it to a day so duplicate keys are not lost.
        comparison = compare_keys(selected, keys)
        # Even a read-only no-op must correspond to the current confirmed snapshot.
        self._require_recovery_state(state)
        if keys is None or comparison.unexpected or not comparison.missing:
            return comparison, None
        repair = recover_missing_dates(
            selected, dict.fromkeys(keys, day), saved_watermark_us=saved, reread_day=reread_day,
        )
        # The reread iterable itself may advance the store before it finishes yielding.
        self._require_recovery_state(state)
        if repair.candidate_rows is None:
            return repair.comparison, None
        # Revalidate the joined snapshot to reject cross-day collisions; do not reread other days.
        full = stage_overlap((*retained, *repair.candidate_rows), (), watermark_us=saved,
                             cut_us=saved, overlap_minutes=1)
        return repair.comparison, self._confirm_rows(
            saved, saved, full.rows, binding, before_replace=lambda: self._require_recovery_state(state),
        )

    def recover_local(
        self, source_days: Mapping[str, date] | None, *,
        reread_day: Callable[[date], Iterable[EventRow]],
    ) -> tuple[KeyComparison, tuple[str, str] | None]:
        """Confirm matching historical rows at the same cut; return no receipt for a no-op or mismatch."""
        state = self._state
        saved, rows = state
        repair = recover_missing_dates(
            rows, source_days, saved_watermark_us=saved, reread_day=reread_day,
        )
        if self._state is not state:
            # The reader must not make a newer local confirmation obsolete.
            raise ValueError("incremental_recovery_state_changed")
        candidate = repair.candidate_rows
        if candidate is None or candidate == rows:
            return repair.comparison, None
        return repair.comparison, self._confirm_rows(saved, saved, candidate)

    def confirm(self, visible: Iterable[EventRow], *, cut_us: int,
                overlap_minutes: int, _binding: IncrementalStoreBinding | None = None,
                report: Callable[[LocalIncrementalRunReport], None] | None = None) -> tuple[str, str]:
        """Return the verified name/version; an optional observer runs after commit.

        An observer exception propagates but does not undo the local confirmation.
        """
        binding = self._next_binding(_binding)
        prior, rows = self._state
        batch = stage_overlap(rows, visible, watermark_us=prior, cut_us=cut_us,
                              overlap_minutes=overlap_minutes)
        receipt = self._confirm_rows(prior, batch.next_watermark_us, batch.rows, binding)
        if report is not None:
            # These staged keys already exclude out-of-window input and identify new rows.
            read, added = len(batch.read_keys), len(batch.added_keys)
            # Use the exact bounds staged with those keys, not the returned rows' time span.
            report(LocalIncrementalRunReport(read, added, read - added,
                                             batch.window_start_us, batch.next_watermark_us))
        return receipt

    def _confirm_rows(self, prior: int, position: int, rows: tuple[EventRow, ...],
                      binding: IncrementalStoreBinding | None = None, *,
                      before_replace: Callable[[], None] | None = None) -> tuple[str, str]:
        # Both callers validate the full candidate before binding rows and endpoints to one version.
        payload = _payload(prior, position, rows, binding)
        version = sha256(payload).hexdigest()
        name = _raw_name(version)
        try:
            # The input scratch file is outside the lake root; only lake_io writes raw storage.
            with NamedTemporaryFile(dir=self.backend.root.parent) as source:
                source.write(payload)
                source.flush()
                self.backend.ingest_raw(source.name, name, expected_sha256=version)
        except (OSError, PathEscapeError):
            raise OSError("incremental_raw_storage_failed") from None
        try:
            with open_raw_container(self.backend, name, version) as raw:
                if raw.read(len(payload) + 1) != payload:
                    raise RawIntegrityError("incremental raw batch bytes differ")
        except RawIntegrityError:
            raise OSError("incremental_raw_batch_mismatch") from None
        except (OSError, PathEscapeError):
            raise OSError("incremental_raw_readback_failed") from None

        # Only after reader exit verifies the full payload may its pointer become current.
        # An initial watermark has no committed raw version and is not a saved position.
        last_confirmed = self.watermark_us if self._confirmed_version is not None else None
        _write_checkpoint(self.backend.root, position, version, binding, before_replace=before_replace,
                          last_confirmed_watermark_us=last_confirmed)
        self._state = position, rows
        self._binding = binding
        self._confirmed_version = version
        return name, version

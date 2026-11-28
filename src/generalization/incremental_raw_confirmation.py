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

from .incremental_overlap import (
    EventRow, KeyComparison, _clock, compare_keys, recover_missing_dates, stage_overlap,
)


_CHECKPOINT = "checkpoint.json"
_VERSION = re.compile(r"[0-9a-f]{64}")
_UTC_DAY_US = 86_400_000_000
_EPOCH_DAY = date(1970, 1, 1)


@dataclass(frozen=True)
class LocalDayKeyAudit:
    """Structured local key discrepancy for one explicitly selected UTC day."""

    day: date
    comparison: KeyComparison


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


def _payload(prior: int, next_position: int, rows: tuple[EventRow, ...]) -> bytes:
    # The digest of these exact bytes binds both positions and all rows.
    return json.dumps({"prior_watermark_us": prior, "next_watermark_us": next_position,
                       "rows": [asdict(row) for row in rows]},
                      sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _raw_name(version: str) -> str:
    return f"incremental-{version}.json"


def _root(path: Path) -> Path:
    root = path.resolve()
    if root.is_relative_to(Path("/mnt/c")):
        raise ValueError("synthetic_raw_root_requires_linux_filesystem")
    return root


def _backend(root: Path) -> LocalBackend:
    return LocalBackend(root, policy=DatasetPolicy("fault_test", batch_id="0" * 64))


def _checkpoint_bytes(position: int, version: str) -> bytes:
    """Encode the single checkpoint format used by this synthetic fixture."""
    return json.dumps({"position": position, "version": version}).encode("utf-8")


def _write_checkpoint(root: Path, position: int, version: str) -> None:
    # Sync a private sibling before the single commit point. No fallible I/O
    # follows replacement; this is atomic for local reopen, not power-loss proof.
    temporary = None
    try:
        with NamedTemporaryFile(dir=root, prefix=".checkpoint-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(_checkpoint_bytes(position, version))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, root / _CHECKPOINT)
    except OSError:
        if temporary is not None:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
        raise OSError("incremental_checkpoint_storage_failed") from None


def _read_checkpoint(root: Path) -> tuple[int, str]:
    # Do not follow links or block on special files in the private fixture root.
    fd = os.open(root / _CHECKPOINT, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("invalid checkpoint file")
        data = stream.read(257)
    if len(data) > 256:
        raise ValueError("invalid checkpoint file")
    record = json.loads(data)
    if type(record) is not dict or set(record) != {"position", "version"}:
        raise ValueError("invalid checkpoint record")
    position, version = record["position"], record["version"]
    if not _clock(position) or type(version) is not str or _VERSION.fullmatch(version) is None:
        raise ValueError("invalid checkpoint record")
    # Round-trip equality also rejects duplicate keys or accidental format changes.
    if _checkpoint_bytes(position, version) != data:
        raise ValueError("invalid checkpoint encoding")
    return position, version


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

    @classmethod
    def reopen(cls, root: Path) -> "SyntheticIncrementalCapture":
        """Rebuild from a private fixture's checkpoint and its verified immutable raw batch."""
        try:
            resolved = _root(root)
            info = resolved.stat()
            if resolved != root.absolute() or not stat.S_ISDIR(info.st_mode) or (
                info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077
            ):
                raise ValueError("private synthetic raw root required")
            position, version = _read_checkpoint(resolved)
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
                if _payload(prior, position, checked.rows) != raw_bytes:
                    raise ValueError("raw batch shape mismatch")
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            raise OSError("incremental_checkpoint_restore_failed") from None
        capture = cls.__new__(cls)
        capture._backend = backend
        capture._state = position, checked.rows
        return capture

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
                               overlap_minutes: int) -> tuple[str, str]:
        """Confirm a caller-visible replay snapshot in the original event clock."""
        # The simulated mutation stream (including its setup INSERT) belongs to CDC.
        inserts = (EventRow.from_replay(row) for row in visible
                   if row.get("op") == "INSERT" and row.get("data_origin") == "replay")
        return self.confirm(inserts, cut_us=cut_us, overlap_minutes=overlap_minutes)

    def audit_local_day(self, day: date, source_keys: Iterable[str] | None) -> LocalDayKeyAudit:
        """Compare only the chosen UTC day's full inventory without rereading or writing."""
        selected, _ = _partition_utc_day(self._state[1], day)
        return LocalDayKeyAudit(day, compare_keys(selected, source_keys))

    def audit_and_recover_local_day(
        self, day: date, source_keys: Iterable[str] | None, *,
        notify: Callable[[LocalDayKeyAudit], None],
        reread_day: Callable[[date], Iterable[EventRow]],
    ) -> tuple[KeyComparison, tuple[str, str] | None]:
        """Report confirmed missing keys locally before attempting a single-day repair."""
        keys = None if source_keys is None else tuple(source_keys)
        state = self._state
        audit = self.audit_local_day(day, keys)
        if not audit.comparison.missing:
            return audit.comparison, None
        # Notification must complete before recovery; a callback cannot stale the audited state.
        notify(audit)
        if self._state is not state:
            raise ValueError("incremental_recovery_state_changed")
        return self.recover_local_day(day, keys, reread_day=reread_day)

    def recover_local_day(
        self, day: date, source_keys: Iterable[str] | None, *,
        reread_day: Callable[[date], Iterable[EventRow]],
    ) -> tuple[KeyComparison, tuple[str, str] | None]:
        """Attempt one repair of the selected day; keep the other days and the cut."""
        state = self._state
        saved, rows = state
        selected, retained = _partition_utc_day(rows, day)
        keys = None if source_keys is None else tuple(source_keys)
        # Validate the inventory before mapping it to a day so duplicate keys are not lost.
        comparison = compare_keys(selected, keys)
        if keys is None or comparison.unexpected or not comparison.missing:
            return comparison, None
        repair = recover_missing_dates(
            selected, dict.fromkeys(keys, day), saved_watermark_us=saved, reread_day=reread_day,
        )
        if self._state is not state:
            raise ValueError("incremental_recovery_state_changed")
        if repair.candidate_rows is None:
            return repair.comparison, None
        # Revalidate the joined snapshot to reject cross-day collisions; do not reread other days.
        full = stage_overlap((*retained, *repair.candidate_rows), (), watermark_us=saved,
                             cut_us=saved, overlap_minutes=1)
        return repair.comparison, self._confirm_rows(saved, saved, full.rows)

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
                overlap_minutes: int) -> tuple[str, str]:
        """Return raw name and content version only after verifying the saved bytes."""
        prior, rows = self._state
        batch = stage_overlap(rows, visible, watermark_us=prior, cut_us=cut_us,
                              overlap_minutes=overlap_minutes)
        return self._confirm_rows(prior, batch.next_watermark_us, batch.rows)

    def _confirm_rows(self, prior: int, position: int, rows: tuple[EventRow, ...]) -> tuple[str, str]:
        # Both callers validate the full candidate before binding rows and endpoints to one version.
        payload = _payload(prior, position, rows)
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
        _write_checkpoint(self.backend.root, position, version)
        self._state = position, rows
        return name, version

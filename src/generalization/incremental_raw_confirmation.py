"""Verify a staged incremental batch in a fresh, synthetic-only local raw store."""
from collections.abc import Iterable
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from lake_io import DatasetPolicy, LocalBackend, PathEscapeError
from lake_io.raw_reader import RawIntegrityError, open_raw_container

from .incremental_overlap import EventRow, _clock, stage_overlap


class SyntheticIncrementalCapture:
    """Single-writer offline fixture with an in-memory checkpoint, not a restart store."""

    def __init__(self, root: Path, *, watermark_us: int):
        if not _clock(watermark_us):
            raise ValueError("invalid_incremental_window")
        root = root.resolve()
        if root.is_relative_to(Path("/mnt/c")):
            raise ValueError("synthetic_raw_root_requires_linux_filesystem")
        # Never open an existing lake or reuse its raw namespace for synthetic writes.
        root.mkdir(mode=0o700, exist_ok=False)
        self._backend = LocalBackend(root, policy=DatasetPolicy("fault_test", batch_id="0" * 64))
        self._state: tuple[int, tuple[EventRow, ...]] = (watermark_us, ())

    @property
    def backend(self) -> LocalBackend:
        """Expose the isolated lake interface for independent readback."""
        return self._backend

    @property
    def watermark_us(self) -> int:
        return self._state[0]

    def confirm(self, visible: Iterable[EventRow], *, cut_us: int,
                overlap_minutes: int) -> tuple[str, str]:
        """Return raw name and content version only after verifying the saved bytes."""
        prior, rows = self._state
        batch = stage_overlap(rows, visible, watermark_us=prior, cut_us=cut_us,
                              overlap_minutes=overlap_minutes)
        # Bind all rows and both checkpoint endpoints to the same immutable version.
        payload = json.dumps({"prior_watermark_us": prior, "next_watermark_us": batch.next_watermark_us,
                              "rows": [asdict(row) for row in batch.rows]},
                             sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        version = sha256(payload).hexdigest()
        name = f"incremental-{version}.json"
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

        # open_raw_container also verifies on exit. Historical repair results are
        # not accepted here; only a newly staged batch can reach this assignment.
        self._state = batch.next_watermark_us, batch.rows
        return name, version

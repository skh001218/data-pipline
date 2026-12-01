"""Adapt the existing local staging and manifest boundary for isolated marts."""

import json
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from hashlib import sha256

from lake_io.local import LocalBackend, Manifest


@dataclass(frozen=True)
class MartTarget:
    source_id: str
    name: str

    @property
    def partition(self) -> str:
        key = json.dumps((self.source_id, self.name), ensure_ascii=True)
        return sha256(key.encode()).hexdigest()


class PublicationUnknown(RuntimeError):
    """The store could not read back the active manifest after a commit error."""


class LocalMartStore:
    def __init__(
        self,
        backend: LocalBackend,
        dataset: str,
        writer_lock: Callable[[str, str], AbstractContextManager],
    ) -> None:
        self._backend = backend
        self._dataset = backend.policy.validate_write("publish", dataset)
        self._writer_lock = writer_lock

    def manifest(self, target: MartTarget) -> Manifest | None:
        return self._backend.manifest(self._dataset, target.partition)

    def publish(
        self,
        target: MartTarget,
        run_id: str,
        settings_json: str,
        artifact: bytes,
        *,
        before_commit: Callable[[], None],
    ) -> bool:
        """Return whether an activated version had a post-commit warning."""
        partition = target.partition
        stage = self._backend.staging_dir(self._dataset, partition, run_id, exclusive=True)
        (stage / "settings.json").write_bytes(settings_json.encode("utf-8"))
        (stage / "result.bin").write_bytes(artifact)

        try:
            with self._writer_lock(self._dataset, partition) as lock:
                self._backend.publish(
                    self._dataset, partition, run_id, lock=lock,
                    _hooks={"before_pointer_replace": before_commit},
                )
        except Exception:
            # The pointer replacement precedes directory fsync and lock release.
            try:
                active = self.manifest(target)
            except Exception as read_error:
                raise PublicationUnknown("Could not determine the active version.") from read_error
            if active is not None and active.version == run_id:
                return True
            raise
        return False

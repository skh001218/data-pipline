"""저장소 인터페이스(기획서 8.5). 코드는 파일을 직접 다루지 않고 이 인터페이스만 쓴다."""
from .local import LocalBackend, RawExistsError, PathEscapeError, ManifestError
from .lock import PartitionLock, LockBusyError, lock_key

__all__ = [
    "LocalBackend", "RawExistsError", "PathEscapeError", "ManifestError",
    "PartitionLock", "LockBusyError", "lock_key",
]

"""Read installation-bound artifacts for the batch mart method view."""

from contextlib import contextmanager
import os
import stat

from .targets import TargetRegistry, UnknownTargetError


_IDENTITY = {"connection", "binding_id", "mart_id"}
_ARTIFACTS = ("source_config", "model_config", "approved_sql")
_MAX_ARTIFACT_BYTES = 1024 * 1024
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW


def _valid_id(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= 256 and value.isprintable()


def _relative_parts(path: object) -> tuple[str, ...]:
    if type(path) is not str or not path.isprintable() or "\\" in path:
        raise ValueError("invalid artifact path")
    parts = tuple(path.split("/"))
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("invalid artifact path")
    return parts


@contextmanager
def _directory(parts: tuple[str, ...], *, parent: int | None = None):
    fd = os.open("/" if parent is None else ".", _DIRECTORY, dir_fd=parent)
    try:
        # Open each name relative to the directory already opened, with no symlink following.
        for part in parts:
            child = os.open(part, _DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _read(root: int, parts: tuple[str, ...], limit: int) -> bytes | None:
    try:
        with _directory(parts[:-1], parent=root) as parent:
            fd = os.open(parts[-1], _FILE, dir_fd=parent)
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
                    return None
                # Bound the actual read even if the file grew after fstat.
                with os.fdopen(fd, "rb", closefd=False) as stream:
                    data = stream.read(limit + 1)
                return data if len(data) <= limit else None
            finally:
                os.close(fd)
    except OSError:
        return None


class MartArtifactProvider:
    """Resolve exact mart bindings from installation config under a dedicated read-only mount.

    Each binding is a dict with connection, binding_id, mart_id, and source_config.
    Optional model_config and approved_sql use the same root-relative path syntax.
    Calling with the admitted connection ID and mart IDs returns available bytes
    as keyword arguments for BatchMartCatalog.method, which checks their digests.
    """

    def __init__(
        self, registry: TargetRegistry, root: str | os.PathLike[str], bindings: object, *,
        max_artifact_bytes: int = _MAX_ARTIFACT_BYTES,
    ) -> None:
        root_path = os.fspath(root)
        if type(root_path) is not str or not root_path.startswith("/"):
            raise ValueError("artifact root must be a dedicated absolute directory")
        self._root = _relative_parts(root_path[1:])
        if type(max_artifact_bytes) is not int or not 0 < max_artifact_bytes <= _MAX_ARTIFACT_BYTES:
            raise ValueError("invalid artifact size limit")
        self._limit = max_artifact_bytes
        if type(bindings) is not list:
            raise ValueError("artifact bindings must be an array")

        self._bindings: dict[tuple[str, str, str], dict[str, tuple[str, ...]]] = {}
        required = _IDENTITY | {"source_config"}
        allowed = _IDENTITY.union(_ARTIFACTS)
        for entry in bindings:
            if type(entry) is not dict or not required <= entry.keys() <= allowed:
                raise ValueError("invalid artifact binding fields")
            try:
                target = registry.resolve(entry["connection"])
            except UnknownTargetError:
                raise ValueError("unknown artifact connection") from None
            if target.tab != "mart" or target.engine != "postgresql":
                raise ValueError("artifacts require a batch mart connection")
            binding_id, mart_id = entry["binding_id"], entry["mart_id"]
            if not _valid_id(binding_id) or not _valid_id(mart_id):
                raise ValueError("invalid artifact binding or mart ID")
            key = (target.id, binding_id, mart_id)
            if key in self._bindings:
                raise ValueError("duplicate artifact binding")
            self._bindings[key] = {name: _relative_parts(entry[name]) for name in _ARTIFACTS if name in entry}

    def __call__(self, connection_id: str, binding_id: str, mart_id: str) -> dict[str, bytes]:
        if not all(_valid_id(value) for value in (connection_id, binding_id, mart_id)):
            return {}
        paths = self._bindings.get((connection_id, binding_id, mart_id))
        if paths is None:
            return {}
        try:
            with _directory(self._root) as root:
                result = {}
                for name, parts in paths.items():
                    data = _read(root, parts, self._limit)
                    if data is not None:
                        result[name] = data
                return result
        except OSError:
            return {}


def read_mart_artifact(root: str | os.PathLike[str], path: str) -> bytes | None:
    """Read one installer-selected artifact with the same mount and size boundary."""
    absolute = os.fspath(root)
    if not isinstance(absolute, str) or not absolute.startswith('/'):
        raise ValueError('artifact root must be a dedicated absolute directory')
    parts = _relative_parts(path)
    root_parts = _relative_parts(absolute[1:])
    try:
        with _directory(root_parts) as fd:
            return _read(fd, parts, _MAX_ARTIFACT_BYTES)
    except OSError:
        return None

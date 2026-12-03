"""Read installer-registered PostgreSQL table DDL from a local artifact directory."""

from dataclasses import dataclass
from hashlib import sha256
import ntpath
import os
import re

from .mart_artifacts import _directory, _read, _relative_parts, _valid_id
from .targets import TargetRegistry, UnknownTargetError


_BINDING_FIELDS = {"connection", "schema", "table", "original", "changes"}
_SOURCE_FIELDS = {"file", "sha256"}
_CHANGE_FIELDS = _SOURCE_FIELDS | {"revision"}
_SHA256 = re.compile(r"[0-9a-fA-F]{64}")
_MAX_BINDINGS = 1024
_MAX_FILES = 4096
_MAX_FILES_PER_TABLE = 64
_MAX_FILE_BYTES = 1024 * 1024
_MAX_TABLE_BYTES = 8 * _MAX_FILE_BYTES
_MAX_PATH_LENGTH = 4096


@dataclass(frozen=True, slots=True)
class _Source:
    path: tuple[str, ...]
    digest: str
    revision: str | None


def _source(entry: object, *, change: bool) -> _Source:
    fields = _CHANGE_FIELDS if change else _SOURCE_FIELDS
    if type(entry) is not dict or entry.keys() != fields:
        raise ValueError("invalid DDL source fields")
    path, digest = entry["file"], entry["sha256"]
    if type(path) is not str or len(path) > _MAX_PATH_LENGTH or ntpath.splitdrive(path)[0]:
        raise ValueError("invalid DDL source path")
    if type(digest) is not str or not _SHA256.fullmatch(digest):
        raise ValueError("invalid DDL source SHA256")
    revision = entry.get("revision")
    if change and not _valid_id(revision):
        raise ValueError("invalid DDL revision")
    return _Source(_relative_parts(path), digest.lower(), revision)


def _result(status: str, original: dict | None = None, changes: list[dict] | None = None) -> dict:
    return {
        "source": "registered_table_ddl",
        "status": status,
        "original": original,
        "changes": [] if changes is None else changes,
    }


class DDLHistoryProvider:
    """Validate installation bindings and verify each table's files on every lookup.

    An absent binding is missing. An unreadable or invalid registered file makes
    the entire binding unavailable. An ok response lists only the supplied
    sources. An empty list gives no assurance about the table's change history.
    """

    def __init__(
        self, registry: TargetRegistry, root: str | os.PathLike[str], bindings: object,
    ) -> None:
        root_path = os.fspath(root)
        if type(root_path) is not str or not root_path.startswith("/"):
            raise ValueError("DDL source root must be a dedicated absolute directory")
        self._root = _relative_parts(root_path[1:])
        if type(bindings) is not list or len(bindings) > _MAX_BINDINGS:
            raise ValueError("invalid DDL bindings array")

        self._bindings: dict[tuple[str, str, str], tuple[_Source, ...]] = {}
        file_count = 0
        for entry in bindings:
            if type(entry) is not dict or entry.keys() != _BINDING_FIELDS:
                raise ValueError("invalid DDL binding fields")
            try:
                target = registry.resolve(entry["connection"])
            except UnknownTargetError:
                raise ValueError("unknown DDL connection") from None
            if target.tab != "operational" or target.engine != "postgresql":
                raise ValueError("DDL history requires an operational PostgreSQL connection")
            schema, table = entry["schema"], entry["table"]
            if not _valid_id(schema) or not _valid_id(table):
                raise ValueError("invalid DDL table identity")
            key = (target.id, schema, table)
            if key in self._bindings:
                raise ValueError("duplicate DDL table binding")

            original, changes = entry["original"], entry["changes"]
            if type(changes) is not list:
                raise ValueError("DDL changes must be an array")
            binding_files = len(changes) + (original is not None)
            file_count += binding_files
            if binding_files > _MAX_FILES_PER_TABLE or file_count > _MAX_FILES:
                raise ValueError("too many registered DDL files")
            sources = [] if original is None else [_source(original, change=False)]
            sources.extend(_source(row, change=True) for row in changes)
            self._bindings[key] = tuple(sources)

    def __call__(self, connection_id: str, schema: str, table: str) -> dict:
        if not all(_valid_id(value) for value in (connection_id, schema, table)):
            return _result("missing")
        sources = self._bindings.get((connection_id, schema, table))
        if sources is None:
            return _result("missing")
        if not sources:
            return _result("ok")

        original = None
        changes = []
        remaining = _MAX_TABLE_BYTES
        try:
            with _directory(self._root) as root:
                for source in sources:
                    data = _read(root, source.path, min(remaining, _MAX_FILE_BYTES))
                    if data is None or sha256(data).hexdigest() != source.digest:
                        return _result("unavailable")
                    remaining -= len(data)
                    artifact = {"text": data.decode("utf-8"), "sha256": source.digest}
                    if source.revision is None:
                        original = artifact
                    else:
                        changes.append({"revision": source.revision, **artifact})
        except (OSError, UnicodeDecodeError):
            return _result("unavailable")
        return _result("ok", original, changes)

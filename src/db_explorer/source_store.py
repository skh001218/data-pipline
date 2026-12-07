"""Private, append-only source configuration and collection credential storage."""

import hashlib
import json
import os
import sqlite3
import stat
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, auto
from pathlib import Path
from tempfile import NamedTemporaryFile

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class VersionConflict(Exception):
    """The source changed since the caller read it."""

    def __init__(self, expected_version: int, current_version: int):
        self.expected_version = expected_version
        self.current_version = current_version
        super().__init__(
            f"Expected source version {expected_version}, found {current_version}"
        )


class CredentialError(Exception):
    """The credential key is unavailable or the ciphertext failed authentication."""


@dataclass(frozen=True)
class SourceVersion:
    source_id: str
    version: int
    config_sha256: str
    actor: str
    created_at: str
    canonical_config: bytes = field(repr=False)

    @property
    def config(self) -> dict:
        return json.loads(self.canonical_config)


class _CredentialUpdate(Enum):
    KEEP = auto()


_SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS source_versions (
    source_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    config_sha256 TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at TEXT NOT NULL,
    canonical_config BLOB NOT NULL,
    PRIMARY KEY (source_id, version)
);
CREATE TABLE IF NOT EXISTS collection_credentials (
    source_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    nonce BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    PRIMARY KEY (source_id, version),
    FOREIGN KEY (source_id, version) REFERENCES source_versions (source_id, version)
);
CREATE TABLE IF NOT EXISTS source_loads (
    source_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'failed')),
    PRIMARY KEY (source_id, version),
    FOREIGN KEY (source_id, version) REFERENCES source_versions (source_id, version)
);
COMMIT;
"""
_VERSION_COLUMNS = "source_id, version, config_sha256, actor, created_at, canonical_config"


def _validate_json(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("Source config object keys must be strings")
            _validate_json(item)
    elif isinstance(value, list):
        for item in value:
            _validate_json(item)
    elif value is not None and not isinstance(value, (str, bool, int, float)):
        raise ValueError("Source config must contain only JSON values")


def _canonical_json(value) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _open_private(path: Path, flags: int) -> int:
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise PermissionError(f"Expected a private file owned by this user: {path}")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read_or_create_key(key_path: Path, database_path: Path) -> bytes:
    try:
        fd = _open_private(key_path, os.O_RDONLY)
    except FileNotFoundError:
        # Publish a complete key in one step, including when two processes initialize.
        # The key must reach disk before any database can depend on it.
        if not database_path.exists():
            with NamedTemporaryFile(dir=key_path.parent, delete=False) as temporary_key:
                pending_key = Path(temporary_key.name)
                try:
                    temporary_key.write(AESGCM.generate_key(bit_length=256))
                    temporary_key.flush()
                    os.fsync(temporary_key.fileno())
                    try:
                        os.link(pending_key, key_path)
                    except FileExistsError:
                        pass
                finally:
                    pending_key.unlink()
        try:
            fd = _open_private(key_path, os.O_RDONLY)
        except FileNotFoundError:
            raise CredentialError("Collection credential key is missing") from None

    with os.fdopen(fd, "rb") as key_file:
        key = key_file.read(33)
    if len(key) != 32:
        raise CredentialError("Collection credential key has an invalid size")
    directory_fd = os.open(key_path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    return key


class SourceStore:
    """Store independent source histories in SQLite.

    Use separate, user-controlled paths for the database and the encryption key.
    Pass collection credentials only through `collection_credential` on save.
    """

    def __init__(self, database_path: str | Path, key_path: str | Path):
        self.database_path = Path(database_path).absolute()
        self.key_path = Path(key_path).absolute()
        if self.database_path.resolve() == self.key_path.resolve():
            raise ValueError("The database and credential key require separate files")
        self._cipher = AESGCM(_read_or_create_key(self.key_path, self.database_path))
        os.close(_open_private(self.database_path, os.O_RDWR | os.O_CREAT))
        if self.database_path.samefile(self.key_path):
            raise ValueError("The database and credential key require separate files")
        with closing(self._connect()) as connection:
            connection.executescript(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path)
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    def save(
        self,
        source_id: str,
        config: dict,
        *,
        actor: str,
        expected_version: int,
        collection_credential: str | None | _CredentialUpdate = _CredentialUpdate.KEEP,
        load_status: str | None = None,
    ) -> SourceVersion:
        """Append a version; use expected version 0 for a new source.

        Omit the credential to carry it forward or pass None to clear it for the
        new version. Earlier versions retain their original credentials.
        Set load_status when the new version already has a known load outcome.
        """
        if not isinstance(source_id, str) or not source_id.strip():
            raise ValueError("A source ID is required")
        if not isinstance(actor, str) or not actor.strip():
            raise ValueError("An actor is required")
        if type(expected_version) is not int or expected_version < 0:
            raise ValueError("Expected version must be a nonnegative integer")
        if not isinstance(config, dict):
            raise ValueError("Source config must be a JSON object")
        if collection_credential is not _CredentialUpdate.KEEP and (
            collection_credential is not None and not isinstance(collection_credential, str)
        ):
            raise TypeError("Collection credential must be a string or None")
        _validate_json(config)
        canonical_config = _canonical_json(config)
        config_sha256 = hashlib.sha256(canonical_config).hexdigest()

        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            previous = self._get_version(connection, source_id, None)
            current_version = previous.version if previous else 0
            if expected_version != current_version:
                raise VersionConflict(expected_version, current_version)

            credential = collection_credential
            if credential is _CredentialUpdate.KEEP:
                credential = self._get_credential(connection, previous) if previous else None
            version = SourceVersion(
                source_id,
                current_version + 1,
                config_sha256,
                actor,
                datetime.now(timezone.utc).isoformat(),
                canonical_config,
            )
            connection.execute(
                f"INSERT INTO source_versions ({_VERSION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    version.source_id,
                    version.version,
                    version.config_sha256,
                    version.actor,
                    version.created_at,
                    version.canonical_config,
                ),
            )
            if credential is not None:
                nonce = os.urandom(12)
                try:
                    plaintext = credential.encode("utf-8")
                except UnicodeError:
                    raise ValueError("Collection credential must be valid UTF-8 text") from None
                ciphertext = self._cipher.encrypt(nonce, plaintext, self._credential_aad(version))
                connection.execute(
                    """INSERT INTO collection_credentials (source_id, version, nonce, ciphertext)
                       VALUES (?, ?, ?, ?)""",
                    (source_id, version.version, nonce, ciphertext),
                )
            if load_status is not None:
                connection.execute(
                    'INSERT INTO source_loads VALUES (?, ?, ?)',
                    (source_id, version.version, load_status),
                )
        return version

    @staticmethod
    def _get_version(
        connection: sqlite3.Connection, source_id: str, version: int | None
    ) -> SourceVersion | None:
        query = f"SELECT {_VERSION_COLUMNS} FROM source_versions WHERE source_id = ?"
        if version is None:
            row = connection.execute(f"{query} ORDER BY version DESC LIMIT 1", (source_id,))
        else:
            row = connection.execute(f"{query} AND version = ?", (source_id, version))
        record = row.fetchone()
        return SourceVersion(*record) if record is not None else None

    def get(self, source_id: str, version: int | None = None) -> SourceVersion | None:
        """Read the latest or an exact historical config version."""
        with closing(self._connect()) as connection:
            return self._get_version(connection, source_id, version)

    def history(self, source_id: str) -> list[SourceVersion]:
        """Read the source's config history in ascending version order."""
        with closing(self._connect()) as connection:
            rows = connection.execute(
                f"""SELECT {_VERSION_COLUMNS} FROM source_versions
                    WHERE source_id = ? ORDER BY version""",
                (source_id,),
            )
            return [SourceVersion(*row) for row in rows]

    def latest(self) -> list[SourceVersion]:
        """List current configurations, without joining encrypted credentials."""
        with closing(self._connect()) as connection:
            rows = connection.execute(f"""
                SELECT {_VERSION_COLUMNS} FROM source_versions
                WHERE (source_id, version) IN (
                    SELECT source_id, max(version) FROM source_versions GROUP BY source_id
                ) ORDER BY source_id
            """)
            return [SourceVersion(*row) for row in rows]

    def record_load(self, source_id: str, version: int, status: str) -> None:
        # Loading does not mutate the already hashed configuration version.
        with closing(self._connect()) as connection, connection:
            connection.execute('INSERT INTO source_loads VALUES (?, ?, ?)', (source_id, version, status))

    def operational_scope(self) -> dict[str, set[tuple[str, str]]]:
        """Project current loaded registrations in one SQLite read snapshot."""
        with closing(self._connect()) as connection:
            rows = connection.execute("""
                SELECT v.canonical_config FROM source_versions AS v
                JOIN (SELECT source_id, max(version) AS version FROM source_versions GROUP BY source_id)
                    USING (source_id, version)
                JOIN source_loads AS l USING (source_id, version)
                WHERE l.status = 'active'
            """).fetchall()
        scope = {}
        for (canonical_config,) in rows:
            config = json.loads(canonical_config)
            # The load outcome is separate from the immutable configuration, so
            # a successful initial version can still say 'connecting'.
            if config['status'] not in ('active', 'connecting'):
                continue
            scope.setdefault(config['target_id'], set()).update(
                (table['schema'], table['name']) for table in config['tables']
            )
        return scope

    def load_state(self, source_id: str, version: int) -> str | None:
        with closing(self._connect()) as connection:
            row = connection.execute('SELECT status FROM source_loads WHERE source_id = ? AND version = ?',
                                     (source_id, version)).fetchone()
            return row[0] if row else None

    def get_collection_credential(self, source_id: str, version: int | None = None) -> str | None:
        """Decrypt the credential for an exact or latest version for collection."""
        with closing(self._connect()) as connection:
            record = self._get_version(connection, source_id, version)
            return self._get_credential(connection, record) if record else None

    @staticmethod
    def _credential_aad(version: SourceVersion) -> bytes:
        return _canonical_json([version.source_id, version.version, version.config_sha256])

    def _get_credential(self, connection: sqlite3.Connection, version: SourceVersion) -> str | None:
        row = connection.execute(
            """SELECT nonce, ciphertext FROM collection_credentials
               WHERE source_id = ? AND version = ?""",
            (version.source_id, version.version),
        ).fetchone()
        if row is None:
            return None
        nonce, ciphertext = row
        try:
            return self._cipher.decrypt(nonce, ciphertext, self._credential_aad(version)).decode(
                "utf-8"
            )
        except (InvalidTag, TypeError, ValueError):
            raise CredentialError("Collection credential could not be authenticated") from None

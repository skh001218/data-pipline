"""Private storage for connections owned by authenticated viewer subjects."""

import hashlib
import json
import os
import re
import sqlite3
import stat
from contextlib import closing
from dataclasses import asdict, dataclass
from pathlib import Path

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from db_explorer.source_store import (
    CredentialError,
    _canonical_json,
    _open_private,
    _read_or_create_key,
)
from db_explorer.targets import Target


MAX_CONNECTIONS_PER_OWNER = 32
_USER_ID = re.compile(r"ux-[0-9a-fA-F]+")
_SQLITE_SUFFIXES = ("-journal", "-wal", "-shm")
_SCHEMA = """
CREATE TABLE user_connections (
    owner TEXT NOT NULL,
    id TEXT NOT NULL,
    metadata BLOB NOT NULL,
    nonce BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    PRIMARY KEY (owner, id)
)
"""
_SELECT = "SELECT id, metadata, nonce, ciphertext FROM user_connections WHERE owner = ?"
_KEY_TABLE = "user_connection_key"


class ConnectionCapacityError(ValueError):
    """The owner already has the maximum number of saved connections."""


@dataclass(frozen=True, slots=True)
class UserConnection:
    target: Target
    pin: str
    ca_pem: str | None
    installed_id: str | None


def _check_directory(directory: Path) -> None:
    # SQLite reopens paths by name. A writable parent would let another user
    # replace the checked files or plant a journal. Sticky ancestors such as
    # /tmp protect the owned directory below them from replacement.
    for path in (*reversed(directory.parents), directory):
        info = path.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid not in (0, os.geteuid())
            or (info.st_mode & 0o022 and (path == directory or not info.st_mode & stat.S_ISVTX))
        ):
            raise PermissionError(f"Expected a secure storage directory: {path}")


def _check_private_file(path: Path, *, required: bool = False) -> None:
    try:
        os.close(_open_private(path, os.O_RDONLY))
    except FileNotFoundError:
        if required:
            raise


def _same_file(left: Path, right: Path) -> bool:
    if left.resolve() == right.resolve():
        return True
    try:
        return left.samefile(right)
    except FileNotFoundError:
        return False


def _validate_text(value: str, label: str) -> None:
    if type(value) is not str or not value or "\x00" in value:
        raise ValueError(f"Invalid {label}")
    try:
        value.encode("utf-8")
    except UnicodeError:
        raise ValueError(f"Invalid {label}") from None


def _validate_owner(owner: str) -> None:
    if type(owner) is not str or not owner:
        raise ValueError("A connection owner is required")


def _aad(owner: str, connection_id: str, metadata: bytes) -> bytes:
    return _canonical_json(["db_explorer.user_connection.v1", owner, connection_id]) + b"\0" + metadata


class UserConnectionStore:
    """Save immutable connections under an exact, trusted auth subject."""

    def __init__(self, db_path: str | Path, key_path: str | Path):
        self._db_path = Path(db_path).absolute()
        self._key_path = Path(key_path).absolute()
        self._check_database_files(required=False)
        _check_directory(self._key_path.parent)
        _check_private_file(self._key_path)
        for path in (self._db_path, *self._sidecars()):
            if _same_file(path, self._key_path):
                raise ValueError("The database and credential key require separate files")

        key = _read_or_create_key(self._key_path, self._db_path)
        self._key_digest = hashlib.sha256(key).digest()
        self._cipher = AESGCM(key)
        os.close(_open_private(self._db_path, os.O_RDWR | os.O_CREAT))
        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                "SELECT name FROM sqlite_schema WHERE type = 'table'"
                " AND name IN ('user_connections', 'user_connection_key')",
            )
            tables = {name for (name,) in rows}
            if not tables:
                connection.execute(_SCHEMA)
                connection.execute(f"CREATE TABLE {_KEY_TABLE} (digest BLOB NOT NULL)")
                connection.execute(f"INSERT INTO {_KEY_TABLE} VALUES (?)", (self._key_digest,))
            elif tables != {"user_connections", _KEY_TABLE}:
                raise CredentialError("Connection storage could not be verified with this key")
            else:
                self._verify_database_key(connection)

    def _verify_database_key(self, connection: sqlite3.Connection) -> None:
        rows = connection.execute(f"SELECT digest FROM {_KEY_TABLE} LIMIT 2").fetchall()
        if rows != [(self._key_digest,)]:
            raise CredentialError("Connection storage could not be verified with this key")

    def _check_database_files(self, *, required: bool) -> None:
        _check_directory(self._db_path.parent)
        _check_private_file(self._db_path, required=required)
        for path in self._sidecars():
            _check_private_file(path)

    def _sidecars(self) -> tuple[Path, ...]:
        return tuple(self._db_path.with_name(self._db_path.name + suffix) for suffix in _SQLITE_SUFFIXES)

    def _connect(self) -> sqlite3.Connection:
        self._check_database_files(required=True)
        _check_directory(self._key_path.parent)
        try:
            fd = _open_private(self._key_path, os.O_RDONLY)
        except FileNotFoundError:
            raise CredentialError("Connection credential key is missing") from None
        with os.fdopen(fd, "rb") as key_file:
            if hashlib.sha256(key_file.read(33)).digest() != self._key_digest:
                raise CredentialError("Connection credential key has changed")
        return sqlite3.connect(f"{self._db_path.as_uri()}?mode=rw", uri=True)

    def create(
        self,
        owner: str,
        target: Target,
        *,
        pin: str,
        ca_pem: str | None,
        installed_id: str | None,
        username: str,
        password: str,
    ) -> None:
        _validate_owner(owner)
        if type(target) is not Target or not _USER_ID.fullmatch(target.id):
            raise ValueError("Expected a user connection target with a ux-<hex> ID")
        _validate_text(pin, "connection pin")
        if ca_pem is not None:
            _validate_text(ca_pem, "connection CA")
        if installed_id is not None:
            _validate_text(installed_id, "installed connection ID")
        _validate_text(username, "connection username")
        _validate_text(password, "connection password")

        metadata = _canonical_json(asdict(UserConnection(target, pin, ca_pem, installed_id)))
        associated_data = _aad(owner, target.id, metadata)
        nonce = os.urandom(12)
        ciphertext = self._cipher.encrypt(nonce, _canonical_json([username, password]), associated_data)
        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            self._verify_database_key(connection)
            (count,) = connection.execute(
                "SELECT count(*) FROM user_connections WHERE owner = ?", (owner,)
            ).fetchone()
            if count >= MAX_CONNECTIONS_PER_OWNER:
                raise ConnectionCapacityError("Saved connection limit reached")
            connection.execute(
                "INSERT INTO user_connections VALUES (?, ?, ?, ?, ?)",
                (owner, target.id, metadata, nonce, ciphertext),
            )

    def list(self, owner: str) -> list[UserConnection]:
        _validate_owner(owner)
        with closing(self._connect()) as connection:
            return [
                self._metadata(owner, row)
                for row in connection.execute(f"{_SELECT} ORDER BY id", (owner,))
            ]

    def get(self, owner: str, id: str) -> UserConnection | None:
        row = self._get_row(owner, id)
        return self._metadata(owner, row) if row is not None else None

    def credentials(self, owner: str, id: str) -> tuple[str, str] | None:
        row = self._get_row(owner, id)
        if row is None:
            return None
        username, password = json.loads(self._authenticate(owner, row))
        return username, password

    def _get_row(self, owner: str, connection_id: str) -> tuple | None:
        _validate_owner(owner)
        with closing(self._connect()) as connection:
            return connection.execute(
                f"{_SELECT} AND id = ?", (owner, connection_id)
            ).fetchone()

    def _authenticate(self, owner: str, row: tuple) -> bytes:
        connection_id, metadata, nonce, ciphertext = row
        try:
            return self._cipher.decrypt(nonce, ciphertext, _aad(owner, connection_id, metadata))
        except (InvalidTag, TypeError, ValueError):
            raise CredentialError("Saved connection could not be authenticated") from None

    def _metadata(self, owner: str, row: tuple) -> UserConnection:
        self._authenticate(owner, row)
        fields = json.loads(row[1])
        fields["target"] = Target(**fields["target"])
        return UserConnection(**fields)

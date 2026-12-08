import json
import sqlite3
import stat
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import FrozenInstanceError, asdict, replace
from threading import Barrier

import pytest

from db_explorer.source_store import CredentialError
from db_explorer.targets import Target
from db_explorer.user_connection_store import (
    MAX_CONNECTIONS_PER_OWNER,
    ConnectionCapacityError,
    UserConnectionStore,
)


OWNER = "Viewer: Alice "
OTHER = "viewer: alice"
USERNAME = "synthetic-user-한글"
PASSWORD = 'synthetic-password-"한글"'
TARGET = Target("ux-a1", "Reporting", "postgresql", "operational", "db.example", 5432,
                "reports", "verify-full")
DETAILS = {"pin": "192.0.2.8", "ca_pem": "synthetic CA\n", "installed_id": "installed-1"}


@pytest.fixture
def storage(tmp_path):
    database = tmp_path / "connections.sqlite"
    key = tmp_path / "connections.key"
    return UserConnectionStore(database, key), database, key


def save(store, owner=OWNER, target=TARGET, **overrides):
    return store.create(owner, target, **{
        **DETAILS, "username": USERNAME, "password": PASSWORD, **overrides,
    })


def test_owner_scope_same_display_names_and_persistence(storage):
    store, database, key = storage
    second = replace(TARGET, id="ux-b2")
    other = replace(TARGET, host="other.example")
    assert save(store) is None
    save(store, OTHER, other, pin="192.0.2.9", username="other-user", ca_pem=None)
    save(store, OWNER, second, ca_pem=None, installed_id=None)

    reopened = UserConnectionStore(database, key)
    first, last = reopened.list(OWNER)
    assert (first.target, first.pin, first.ca_pem, first.installed_id) == (
        TARGET, DETAILS["pin"], DETAILS["ca_pem"], DETAILS["installed_id"],
    )
    assert (last.target, last.ca_pem, last.installed_id) == (second, None, None)
    assert reopened.get(OWNER, TARGET.id) == first
    assert [record.target for record in reopened.list(OTHER)] == [other]
    assert reopened.get(OTHER, second.id) is None
    assert reopened.credentials(OTHER, second.id) is None
    assert reopened.list("admin") == []
    assert reopened.get("admin", TARGET.id) is None
    assert reopened.credentials("admin", TARGET.id) is None
    assert reopened.credentials(OWNER, TARGET.id) == (USERNAME, PASSWORD)
    assert reopened.credentials(OTHER, TARGET.id) == ("other-user", PASSWORD)


def test_metadata_is_immutable_and_plaintext_is_never_persisted(storage, caplog):
    store, database, key = storage
    save(store)
    metadata = store.get(OWNER, TARGET.id)
    with pytest.raises(FrozenInstanceError):
        metadata.pin = "192.0.2.9"
    with pytest.raises(FrozenInstanceError):
        metadata.target.host = "other.example"

    assert set(asdict(metadata)) == {"target", "pin", "ca_pem", "installed_id"}
    assert stat.S_IMODE(database.stat().st_mode) == stat.S_IMODE(key.stat().st_mode) == 0o600
    persisted = [file.read_bytes() for file in database.parent.iterdir() if file.is_file()]
    for value in (USERNAME, PASSWORD, "synthetic-password-"):
        assert all(value.encode() not in contents for contents in persisted)
        assert value not in repr(metadata)
        assert value not in json.dumps(asdict(metadata), ensure_ascii=False)
        assert value not in caplog.text
    assert key.read_bytes() not in database.read_bytes()


@pytest.mark.parametrize("field", ["owner", "id", "host", "pin", "ca_pem", "installed_id", "ciphertext"])
def test_tampering_fails_closed_for_every_read(storage, field):
    store, database, _ = storage
    save(store)
    owner, connection_id = OWNER, TARGET.id
    with closing(sqlite3.connect(database)) as connection, connection:
        if field == "owner":
            owner = OTHER
            connection.execute("UPDATE user_connections SET owner = ?", (owner,))
        elif field == "id":
            connection_id = "ux-b2"
            connection.execute("UPDATE user_connections SET id = ?", (connection_id,))
        elif field == "ciphertext":
            (payload,) = connection.execute("SELECT ciphertext FROM user_connections").fetchone()
            corrupted = bytes([payload[0] ^ 1]) + payload[1:]
            connection.execute("UPDATE user_connections SET ciphertext = ?", (corrupted,))
        else:
            (payload,) = connection.execute("SELECT metadata FROM user_connections").fetchone()
            metadata = json.loads(payload)
            fields = metadata["target"] if field == "host" else metadata
            fields[field] = "changed.example"
            connection.execute(
                "UPDATE user_connections SET metadata = ?", (json.dumps(metadata).encode(),)
            )

    with pytest.raises(CredentialError, match="could not be authenticated"):
        store.list(owner)
    with pytest.raises(CredentialError, match="could not be authenticated"):
        store.get(owner, connection_id)
    with pytest.raises(CredentialError, match="could not be authenticated"):
        store.credentials(owner, connection_id)


def test_capacity_is_atomic_and_owner_scoped(storage):
    store, database, key = storage
    for index in range(MAX_CONNECTIONS_PER_OWNER - 1):
        save(store, target=replace(TARGET, id=f"ux-{index:x}"))
    barrier = Barrier(2, timeout=10)

    def attempt(connection_id):
        reopened = UserConnectionStore(database, key)
        barrier.wait()
        try:
            save(reopened, target=replace(TARGET, id=connection_id))
        except ConnectionCapacityError:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(attempt, ("ux-ca", "ux-cb"))) == [False, True]

    assert len(store.list(OWNER)) == MAX_CONNECTIONS_PER_OWNER
    save(store, OTHER)
    assert len(store.list(OTHER)) == 1


def test_invalid_input_and_failed_insert_leave_database_unchanged(storage):
    store, database, _ = storage
    original = database.read_bytes()
    for overrides in ({"password": "\ud800"}, {"username": None}, {"pin": ""}):
        with pytest.raises(ValueError):
            save(store, **overrides)
    with pytest.raises(ValueError, match="ux-"):
        save(store, target=replace(TARGET, id="installation"))
    assert database.read_bytes() == original

    save(store)
    with pytest.raises(sqlite3.IntegrityError):
        save(store, password="replacement")
    assert len(store.list(OWNER)) == 1
    assert store.credentials(OWNER, TARGET.id) == (USERNAME, PASSWORD)


@pytest.mark.parametrize("file_index", [1, 2])
def test_rejects_insecure_permissions_on_open_and_after_open(storage, file_index):
    store, database, key = storage
    storage[file_index].chmod(0o644)
    with pytest.raises(PermissionError):
        UserConnectionStore(database, key)
    with pytest.raises(PermissionError):
        store.list(OWNER)


def test_rejects_insecure_database_before_generating_key(tmp_path):
    database = tmp_path / "connections.sqlite"
    key = tmp_path / "connections.key"
    database.touch(mode=0o644)
    with pytest.raises(PermissionError):
        UserConnectionStore(database, key)
    assert not key.exists()


def test_rejects_symlinks_and_writable_directories(tmp_path):
    private_file = tmp_path / "private"
    private_file.touch(mode=0o600)
    symlink = tmp_path / "linked"
    symlink.symlink_to(private_file)
    with pytest.raises(OSError):
        UserConnectionStore(symlink, tmp_path / "unused-key")
    with pytest.raises(OSError):
        UserConnectionStore(tmp_path / "unused-db", symlink)
    with pytest.raises(ValueError, match="separate files"):
        UserConnectionStore(tmp_path / "unused-db", tmp_path / "unused-db-journal")
    sidecar = tmp_path / "unused-db-wal"
    sidecar.symlink_to(private_file)
    with pytest.raises(OSError):
        UserConnectionStore(tmp_path / "unused-db", tmp_path / "unused-key")
    sidecar.unlink()
    tmp_path.chmod(0o777)
    try:
        with pytest.raises(PermissionError):
            UserConnectionStore(tmp_path / "unused-db", tmp_path / "unused-key")
    finally:
        tmp_path.chmod(0o700)
    assert not (tmp_path / "unused-db").exists()
    assert not (tmp_path / "unused-key").exists()


def test_missing_key_is_not_regenerated(storage):
    store, database, key = storage
    save(store)
    key.unlink()
    with pytest.raises(CredentialError, match="key is missing"):
        store.credentials(OWNER, TARGET.id)
    with pytest.raises(CredentialError, match="key is missing"):
        UserConnectionStore(database, key)
    assert not key.exists()


def test_rejects_replacement_key_before_writing(storage):
    store, database, key = storage
    save(store)
    original_database = database.read_bytes()
    original_key = key.read_bytes()
    key.write_bytes(bytes([original_key[0] ^ 1]) + original_key[1:])

    with pytest.raises(CredentialError, match="key has changed"):
        save(store, target=replace(TARGET, id="ux-b2"))
    with pytest.raises(CredentialError, match="could not be verified"):
        UserConnectionStore(database, key)
    assert database.read_bytes() == original_database


def test_open_store_rejects_writing_to_a_replacement_database(storage):
    store, database, _ = storage
    replacement_db = database.with_name("replacement.sqlite")
    replacement_key = database.with_name("replacement.key")
    replacement = UserConnectionStore(replacement_db, replacement_key)
    save(replacement)
    replacement_db.replace(database)
    original_database = database.read_bytes()

    with pytest.raises(CredentialError, match="could not be verified"):
        save(store, target=replace(TARGET, id="ux-b2"))
    assert database.read_bytes() == original_database

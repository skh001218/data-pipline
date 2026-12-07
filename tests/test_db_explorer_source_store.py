import hashlib
import sqlite3
import stat
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from threading import Barrier

import pytest

from db_explorer.source_store import CredentialError, SourceStore, VersionConflict


def test_operational_scope_only_uses_latest_loaded_unsuspended_versions(tmp_path):
    store = SourceStore(tmp_path / 'sources.sqlite', tmp_path / 'collection.key')
    orders = {'schema': 'shop', 'name': 'orders'}
    items = {'schema': 'shop', 'name': 'items'}

    def save(source, base, status, tables, *, load=None):
        return store.save(source, {'status': status, 'target_id': 'source', 'tables': tables},
                          actor='admin', expected_version=base, load_status=load)

    save('orders', 0, 'connecting', [orders])
    assert store.operational_scope() == {}
    store.record_load('orders', 1, 'active')
    save('items', 0, 'active', [items], load='active')
    assert store.operational_scope() == {'source': {('shop', 'orders'), ('shop', 'items')}}
    save('orders', 1, 'suspended', [orders], load='active')
    assert store.operational_scope() == {'source': {('shop', 'items')}}
    save('items', 1, 'failed', [items], load='failed')
    assert store.operational_scope() == {}


def test_exact_canonical_sha_and_persistent_history(tmp_path):
    database = tmp_path / "sources.sqlite"
    key = tmp_path / "collection.key"
    store = SourceStore(database, key)
    config = {"z": {"b": 2, "a": [True, None]}, "a": "한글"}
    canonical = '{"a":"한글","z":{"a":[true,null],"b":2}}'.encode()
    before_save = datetime.now(timezone.utc)

    first = store.save("analytics", config, actor="alice", expected_version=0)
    second = store.save(
        "analytics",
        {"a": "한글", "z": {"a": [True, None], "b": 2}},
        actor="bob",
        expected_version=1,
    )
    third = store.save("analytics", {"host": "new"}, actor="alice", expected_version=2)
    reopened = SourceStore(database, key)

    assert first.canonical_config == canonical
    assert first.config_sha256 == second.config_sha256 == hashlib.sha256(canonical).hexdigest()
    assert third.config_sha256 == hashlib.sha256(b'{"host":"new"}').hexdigest()
    assert [record.actor for record in reopened.history("analytics")] == ["alice", "bob", "alice"]
    assert before_save <= datetime.fromisoformat(first.created_at) <= datetime.now(timezone.utc)
    assert reopened.history("analytics") == [first, second, third]
    assert reopened.get("analytics", 1).config == config
    assert reopened.get("analytics") == third
    assert reopened.get("analytics", 4) is None
    assert reopened.history("missing") == []
    with closing(sqlite3.connect(database)) as connection:
        assert connection.execute(
            "SELECT canonical_config FROM source_versions WHERE source_id = ? AND version = 1",
            ("analytics",),
        ).fetchone() == (canonical,)


def test_stale_concurrent_writer_conflicts_across_store_instances(tmp_path):
    database = tmp_path / "sources.sqlite"
    key = tmp_path / "collection.key"
    barrier = Barrier(2, timeout=10)

    def write(actor):
        barrier.wait()
        store = SourceStore(database, key)
        try:
            return store.save("analytics", {"writer": actor}, actor=actor, expected_version=0)
        except VersionConflict as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(write, ("alice", "bob")))

    (winner,) = [result for result in results if not isinstance(result, VersionConflict)]
    (conflict,) = [result for result in results if isinstance(result, VersionConflict)]
    assert (conflict.expected_version, conflict.current_version) == (0, 1)
    reopened = SourceStore(database, key)
    assert reopened.history("analytics") == [winner]
    assert reopened.save("reporting", {}, actor="bob", expected_version=0).version == 1


def test_credential_is_private_and_preserved_across_updates(tmp_path, caplog):
    database = tmp_path / "sources.sqlite"
    key = tmp_path / "collection.key"
    store = SourceStore(database, key)
    original = "secret-한글-credential"
    replacement = "replacement-credential"
    first = store.save(
        "analytics", {}, actor="alice", expected_version=0, collection_credential=original
    )
    store.save("analytics", {"host": "new"}, actor="alice", expected_version=1)
    store.save(
        "analytics", {}, actor="bob", expected_version=2, collection_credential=replacement
    )
    store.save("analytics", {}, actor="bob", expected_version=3, collection_credential=None)

    reopened = SourceStore(database, key)
    assert reopened.get_collection_credential("analytics") is None
    assert reopened.get_collection_credential("analytics", 1) == original
    assert reopened.get_collection_credential("analytics", 2) == original
    assert reopened.get_collection_credential("analytics", 3) == replacement
    assert first.config == {}
    assert stat.S_IMODE(database.stat().st_mode) == 0o600
    assert stat.S_IMODE(key.stat().st_mode) == 0o600
    database_bytes = database.read_bytes()
    assert key.read_bytes() not in database_bytes
    for secret in (original, replacement):
        assert secret.encode() not in database_bytes
        assert secret not in repr(reopened.history("analytics"))
        assert secret not in caplog.text
    with closing(sqlite3.connect(database)) as connection:
        rows = connection.execute(
            "SELECT nonce, ciphertext FROM collection_credentials ORDER BY version"
        ).fetchall()
    assert len(rows) == 3
    assert len({nonce for nonce, _ in rows}) == 3


def test_credential_is_bound_to_its_version(tmp_path):
    database = tmp_path / "sources.sqlite"
    store = SourceStore(database, tmp_path / "collection.key")
    store.save("analytics", {}, actor="alice", expected_version=0, collection_credential="secret")
    store.save("analytics", {}, actor="alice", expected_version=1)
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute(
            """UPDATE collection_credentials
               SET (nonce, ciphertext) = (
                   SELECT nonce, ciphertext FROM collection_credentials WHERE version = 1
               )
               WHERE version = 2"""
        )

    with pytest.raises(CredentialError, match="could not be authenticated"):
        store.get_collection_credential("analytics")
    assert store.get_collection_credential("analytics", 1) == "secret"


def test_failed_credential_write_rolls_back_version(tmp_path):
    database = tmp_path / "sources.sqlite"
    store = SourceStore(database, tmp_path / "collection.key")
    first = store.save(
        "analytics", {}, actor="alice", expected_version=0, collection_credential="original"
    )
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute(
            """CREATE TRIGGER fail_credential_write BEFORE INSERT ON collection_credentials
               WHEN NEW.version = 2
               BEGIN SELECT RAISE(ABORT, 'credential write failed'); END"""
        )

    with pytest.raises(sqlite3.IntegrityError, match="credential write failed"):
        store.save(
            "analytics",
            {"host": "updated"},
            actor="bob",
            expected_version=1,
            collection_credential="replacement",
        )

    assert store.history("analytics") == [first]
    assert store.get_collection_credential("analytics") == "original"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("DROP TRIGGER fail_credential_write")
    assert store.save("analytics", {}, actor="bob", expected_version=1).version == 2


def test_lost_key_does_not_get_replaced(tmp_path):
    database = tmp_path / "sources.sqlite"
    key = tmp_path / "collection.key"
    store = SourceStore(database, key)
    store.save("analytics", {}, actor="alice", expected_version=0, collection_credential="secret")
    key.unlink()

    with pytest.raises(CredentialError, match="key is missing"):
        SourceStore(database, key)
    assert not key.exists()


@pytest.mark.parametrize("filename", ["sources.sqlite", "collection.key"])
def test_store_rejects_files_readable_by_others(tmp_path, filename):
    database = tmp_path / "sources.sqlite"
    key = tmp_path / "collection.key"
    SourceStore(database, key)
    (tmp_path / filename).chmod(0o644)

    with pytest.raises(PermissionError):
        SourceStore(database, key)


@pytest.mark.parametrize("config", [{"x": float("nan")}, {"x": {1: "value"}}, {"x": (1, 2)}])
def test_invalid_json_config_is_rejected(tmp_path, config):
    store = SourceStore(tmp_path / "sources.sqlite", tmp_path / "collection.key")

    with pytest.raises(ValueError):
        store.save("analytics", config, actor="alice", expected_version=0)
    assert store.history("analytics") == []

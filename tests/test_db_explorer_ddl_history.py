from hashlib import sha256
import os

import pytest

from db_explorer import ddl_history
from db_explorer.ddl_history import DDLHistoryProvider
from db_explorer.targets import TargetRegistry


@pytest.fixture
def registry():
    return TargetRegistry([
        dict(id=connection, name=connection, engine=engine, tab=tab,
             host="192.0.2.1", port=5432, database="db", tls="disable")
        for connection, engine, tab in (
            ("ops", "postgresql", "operational"),
            ("other", "postgresql", "operational"),
            ("batch", "postgresql", "mart"),
            ("realtime", "clickhouse", "mart"),
        )
    ])


def _binding(**overrides):
    return dict(connection="ops", schema="public", table="Events", original=None, changes=[]) | overrides


def _source(file="original.sql", data=b"registered", **fields):
    return dict(file=file, sha256=sha256(data).hexdigest()) | fields


def _write(root, file, data, **fields):
    (root / file).write_bytes(data)
    return _source(file, data, **fields)


def _response(status, original=None, changes=None):
    return dict(source="registered_table_ddl", status=status, original=original,
                changes=[] if changes is None else changes)


def _read(provider):
    return provider("ops", "public", "Events")


def test_preserves_exact_text_order_and_lookup_identity(tmp_path, registry):
    (tmp_path / "history").mkdir()
    initial = b"\xef\xbb\xbf" + "CREATE TABLE 매출 (id bigint);\r\n".encode()
    first = b"-- opaque migration text\r\n"
    second = b"-- no final newline"
    original = _write(tmp_path, "history/original.sql", initial)
    change_10 = _write(tmp_path, "history/10.sql", first, revision="10")
    change_2 = _write(tmp_path, "history/2.sql", second, revision="2")
    entry = _binding(original=original, changes=[change_10, change_2])
    provider = DDLHistoryProvider(registry, tmp_path, [entry, _binding(connection="other")])
    expected = _response(
        "ok",
        dict(text=initial.decode(), sha256=sha256(initial).hexdigest()),
        [
            dict(revision="10", text=first.decode(), sha256=sha256(first).hexdigest()),
            dict(revision="2", text=second.decode(), sha256=sha256(second).hexdigest()),
        ],
    )
    original["sha256"] = "0" * 64
    entry["changes"].reverse()
    result = _read(provider)
    assert result == expected
    result["original"].clear()
    result["changes"][0].clear()
    assert _read(provider) == expected
    assert provider("other", "public", "Events") == _response("ok")
    for key in (
        ("unknown", "public", "Events"), ("batch", "public", "Events"),
        ("ops", "Public", "Events"), ("ops", "public", "events"),
        ("ops", "public", []), ("ops", "public", "Events\0"),
    ):
        assert provider(*key) == _response("missing")


def test_allows_changes_with_unknown_original_and_original_with_no_registered_changes(tmp_path, registry):
    data = b"-- a registered source\n"
    source = _write(tmp_path, "event.sql", data)
    artifact = dict(text=data.decode(), sha256=source["sha256"])
    provider = DDLHistoryProvider(registry, tmp_path, [
        _binding(changes=[source | {"revision": "r1"}]),
        _binding(table="OriginalOnly", original=source),
        _binding(table="NoRegisteredFiles"),
    ])
    assert _read(provider) == _response("ok", changes=[artifact | {"revision": "r1"}])
    assert provider("ops", "public", "OriginalOnly") == _response("ok", artifact)
    assert provider("ops", "public", "NoRegisteredFiles") == _response("ok")
    assert provider("ops", "public", "NoBinding") == _response("missing")


@pytest.mark.parametrize("bindings", [
    None, {}, [None], [{}], [_binding(), _binding()], [_binding(connection="unknown")],
    [_binding(connection="batch")], [_binding(connection="realtime")],
    [_binding(schema="")], [_binding(table=1)], [_binding(table="event\0")],
    [_binding(extra="unexpected")], [_binding(original={})], [_binding(changes=None)],
    [_binding(changes=[_source()])], [_binding(changes=[_source(revision="")])],
    [_binding(original=_source(revision="r1"))], [_binding(original=_source(sha256="g" * 64))],
    [_binding(original=_source(sha256="0" * 63))], [_binding(original=_source(sha256=42))],
    [_binding(), _binding(table="Later", changes=[_source(revision="r1"), None])],
])
def test_validates_all_bindings_at_startup(tmp_path, registry, bindings):
    with pytest.raises(ValueError):
        DDLHistoryProvider(registry, tmp_path, bindings)


@pytest.mark.parametrize("file", [
    "/outside.sql", "../outside.sql", "dir/../outside.sql", "./inside.sql", "dir//inside.sql",
    "dir/", "dir\\inside.sql", "C:/outside.sql", "C:outside.sql", "inside\0.sql", "", 42,
    "a" * 4097,
])
def test_rejects_unsafe_source_paths_at_startup(tmp_path, registry, file):
    with pytest.raises(ValueError, match="path"):
        DDLHistoryProvider(registry, tmp_path, [_binding(original=_source(file))])


@pytest.mark.parametrize("root", ["/", "relative", "/opt/../ddl"])
def test_rejects_invalid_root(registry, root):
    with pytest.raises(ValueError):
        DDLHistoryProvider(registry, root, [])


def test_fails_closed_when_registered_file_disappears_or_changes(tmp_path, registry, caplog):
    initial = b"CREATE TABLE Events (id bigint);"
    change = b"ALTER TABLE Events ADD COLUMN payload text;"
    original = _write(tmp_path, "original.sql", initial)
    change_path = tmp_path / "change.sql"
    revision = _source("change.sql", change, revision="r1")
    provider = DDLHistoryProvider(registry, tmp_path, [_binding(original=original, changes=[revision])])

    assert _read(provider) == _response("unavailable")
    change_path.write_bytes(change)
    assert _read(provider)["status"] == "ok"
    change_path.write_bytes(change + b" ")
    assert _read(provider) == _response("unavailable")
    change_path.write_bytes(change)
    (tmp_path / "original.sql").unlink()
    assert _read(provider) == _response("unavailable")
    assert caplog.records == []


def test_rejects_invalid_utf8_even_with_matching_digest(tmp_path, registry):
    original = _write(tmp_path, "original.sql", b"opaque\xed\xa0\x80")
    revision = _write(tmp_path, "change.sql", b"-- verified", revision="r1")
    provider = DDLHistoryProvider(registry, tmp_path, [_binding(original=original, changes=[revision])])
    assert _read(provider) == _response("unavailable")


def test_rejects_symlinks_and_nonregular_files_even_with_matching_digest(tmp_path, registry):
    root = tmp_path / "ddl"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _write(root, "original.sql", b"registered")
    _write(outside, "original.sql", b"registered")
    (root / "leaf.sql").symlink_to(outside / "original.sql")
    (root / "internal.sql").symlink_to("original.sql")
    (root / "nested").symlink_to(outside, target_is_directory=True)
    (tmp_path / "root-link").symlink_to(root, target_is_directory=True)
    (tmp_path / "parent-link").symlink_to(tmp_path, target_is_directory=True)
    (root / "directory").mkdir()
    os.mkfifo(root / "fifo")

    for file in ("leaf.sql", "internal.sql", "nested/original.sql", "directory", "fifo"):
        provider = DDLHistoryProvider(registry, root, [_binding(original=_source(file))])
        assert _read(provider) == _response("unavailable")
    for path in (tmp_path / "root-link", tmp_path / "parent-link/ddl", tmp_path / "missing"):
        provider = DDLHistoryProvider(registry, path, [_binding(original=_source())])
        assert _read(provider) == _response("unavailable")


def test_enforces_file_and_total_byte_limits(tmp_path, registry, monkeypatch):
    monkeypatch.setattr(ddl_history, "_MAX_FILE_BYTES", 4)
    monkeypatch.setattr(ddl_history, "_MAX_TABLE_BYTES", 6)
    original = _write(tmp_path, "original.sql", b"1234")
    fits = _write(tmp_path, "fits.sql", b"12", revision="fits")
    exceeds_total = _write(tmp_path, "total.sql", b"123", revision="total")
    exceeds_file = _write(tmp_path, "file.sql", b"12345", revision="file")
    provider = DDLHistoryProvider(registry, tmp_path, [
        _binding(original=original, changes=[fits]),
        _binding(table="TooManyBytes", original=original, changes=[exceeds_total]),
        _binding(table="OversizedFile", changes=[exceeds_file]),
    ])
    assert _read(provider)["status"] == "ok"
    assert provider("ops", "public", "TooManyBytes") == _response("unavailable")
    assert provider("ops", "public", "OversizedFile") == _response("unavailable")


def test_enforces_binding_and_file_counts(tmp_path, registry, monkeypatch):
    monkeypatch.setattr(ddl_history, "_MAX_BINDINGS", 2)
    monkeypatch.setattr(ddl_history, "_MAX_FILES", 3)
    monkeypatch.setattr(ddl_history, "_MAX_FILES_PER_TABLE", 2)
    original = _source()
    change = _source("change.sql", revision="r1")
    full = _binding(original=original, changes=[change])
    DDLHistoryProvider(registry, tmp_path, [full, _binding(table="B", original=original)])
    with pytest.raises(ValueError, match="bindings array"):
        DDLHistoryProvider(registry, tmp_path, [_binding(table=name) for name in "ABC"])
    with pytest.raises(ValueError, match="too many registered DDL files"):
        DDLHistoryProvider(registry, tmp_path, [full, full | {"table": "B"}])
    with pytest.raises(ValueError, match="too many registered DDL files"):
        DDLHistoryProvider(registry, tmp_path, [full | {"changes": [change, change]}])

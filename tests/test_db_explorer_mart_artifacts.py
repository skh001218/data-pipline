import os
from types import SimpleNamespace

import pytest

from db_explorer import mart_artifacts
from db_explorer.mart_artifacts import MartArtifactProvider
from db_explorer.targets import TargetRegistry
from generalization.cli import _load


@pytest.fixture
def registry():
    return TargetRegistry([
        dict(id=connection, name=connection, engine=engine, tab=tab,
             host="192.0.2.1", port=5432, database="db", tls="disable")
        for connection, engine, tab in (
            ("batch", "postgresql", "mart"), ("other", "postgresql", "mart"),
            ("operational", "postgresql", "operational"), ("realtime", "clickhouse", "mart"),
        )
    ])


def _binding(**overrides):
    return dict(connection="batch", binding_id="binding", mart_id="mart", source_config="source.yaml") | overrides


def test_returns_exact_catalog_kwargs_and_scopes_all_three_ids(tmp_path, registry):
    source = b"source_id: example\r\nmarts: []\r\n"
    model = "marts: []\nlabel: 매출\n".encode()
    statement = b"SELECT 1;\r\n"
    (tmp_path / "source.yaml").write_bytes(source)
    (tmp_path / "aux").mkdir()
    (tmp_path / "aux/model.yaml").write_bytes(model)
    (tmp_path / "aux/approved.sql").write_bytes(statement)
    (tmp_path / "other.yaml").write_bytes(b"source_id: other\n")
    bindings = [
        _binding(model_config="aux/model.yaml", approved_sql="aux/approved.sql"),
        _binding(connection="other", source_config="other.yaml"),
    ]
    provider = MartArtifactProvider(registry, tmp_path, bindings)
    bindings[0]["source_config"] = "other.yaml"

    received = provider("batch", "binding", "mart")
    assert received == dict(source_config=source, model_config=model, approved_sql=statement)
    assert _load(received["source_config"]) == {"source_id": "example", "marts": []}
    assert _load(received["model_config"]) == {"marts": [], "label": "매출"}
    received.clear()
    assert provider("batch", "binding", "mart")["source_config"] == source
    assert provider("other", "binding", "mart") == {"source_config": b"source_id: other\n"}

    for key in (("unknown", "binding", "mart"), ("batch", "other", "mart"),
                ("batch", "binding", "source.yaml"), ("batch", "binding", "../mart"),
                ("batch", "binding", []), ("batch", "binding", "mart\0")):
        assert provider(*key) == {}
    with pytest.raises(TypeError):
        provider("batch", "binding", "mart", path="other.yaml")


@pytest.mark.parametrize("entries", [
    None, {}, [None], [{}], [_binding(), _binding()], [_binding(connection="unknown")],
    [_binding(connection="operational")], [_binding(connection="realtime")],
    [_binding(binding_id="")], [_binding(mart_id="mart\0")], [_binding(mart_id=1)],
    [_binding(path="source.yaml")], [_binding(model_config=None)],
    [{"connection": "batch", "binding_id": "binding", "mart_id": "mart"}],
])
def test_rejects_invalid_or_duplicate_bindings(tmp_path, registry, entries):
    with pytest.raises(ValueError):
        MartArtifactProvider(registry, tmp_path, entries)


@pytest.mark.parametrize("path", [
    "/source.yaml", "../source.yaml", "dir/../source.yaml", "./source.yaml", "dir//source.yaml",
    "dir/", "dir\\source.yaml", "source\0.yaml", "", 1,
])
def test_rejects_invalid_installation_paths(tmp_path, registry, path):
    with pytest.raises(ValueError, match="invalid artifact path"):
        MartArtifactProvider(registry, tmp_path, [_binding(source_config=path)])


@pytest.mark.parametrize("root", ["relative", "/", "/opt/../artifacts"])
def test_rejects_invalid_root(registry, root):
    with pytest.raises(ValueError):
        MartArtifactProvider(registry, root, [])


def test_rejects_symlinks_in_root_and_artifact_paths(tmp_path, registry):
    root = tmp_path / "artifacts"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "source.yaml").write_bytes(b"outside")
    (root / "source.yaml").write_bytes(b"inside")
    (root / "leaf.yaml").symlink_to(outside / "source.yaml")
    (root / "internal.yaml").symlink_to("source.yaml")
    (root / "nested").symlink_to(outside, target_is_directory=True)
    (tmp_path / "root-link").symlink_to(root, target_is_directory=True)
    (tmp_path / "parent-link").symlink_to(tmp_path, target_is_directory=True)

    provider = MartArtifactProvider(registry, root, [
        _binding(source_config="leaf.yaml", model_config="nested/source.yaml", approved_sql="internal.yaml"),
    ])
    assert provider("batch", "binding", "mart") == {}
    for path in (tmp_path / "root-link", tmp_path / "parent-link/artifacts", tmp_path / "missing"):
        provider = MartArtifactProvider(registry, path, [_binding()])
        assert provider("batch", "binding", "mart") == {}


@pytest.mark.parametrize("limit", [0, -1, True, "4", 1024 * 1024 + 1])
def test_rejects_invalid_limit(tmp_path, registry, limit):
    with pytest.raises(ValueError, match="invalid artifact size limit"):
        MartArtifactProvider(registry, tmp_path, [], max_artifact_bytes=limit)


def test_omits_missing_oversized_and_nonregular_artifacts(tmp_path, registry):
    (tmp_path / "source.yaml").write_bytes(b"1234")
    (tmp_path / "oversized.sql").write_bytes(b"12345")
    (tmp_path / "directory").mkdir()
    os.mkfifo(tmp_path / "fifo")
    provider = MartArtifactProvider(registry, tmp_path, [
        _binding(model_config="missing", approved_sql="oversized.sql"),
        _binding(mart_id="special", model_config="directory", approved_sql="fifo"),
    ], max_artifact_bytes=4)
    assert provider("batch", "binding", "mart") == {"source_config": b"1234"}
    assert provider("batch", "binding", "special") == {"source_config": b"1234"}
    (tmp_path / "source.yaml").write_bytes(b"")
    assert provider("batch", "binding", "mart") == {"source_config": b""}


def test_enforces_byte_limit_when_file_grows_after_stat(tmp_path, registry, monkeypatch):
    (tmp_path / "source.yaml").write_bytes(b"12345")
    original_fstat = os.fstat

    def stale_fstat(fd):
        info = original_fstat(fd)
        return SimpleNamespace(st_mode=info.st_mode, st_size=4)

    monkeypatch.setattr(mart_artifacts.os, "fstat", stale_fstat)
    provider = MartArtifactProvider(registry, tmp_path, [_binding()], max_artifact_bytes=4)
    assert provider("batch", "binding", "mart") == {}

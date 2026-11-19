"""v14에서 spill 경로가 data와 다른 파일시스템이면 거부하는지 검증한다."""
from pathlib import Path
from types import SimpleNamespace

import pytest

from lake_io import DatasetPolicy, LocalBackend, PathEscapeError
from lake_io.staging_reader import staging_spill_directory


@pytest.mark.parametrize("different_at", ["run", "spill"])
def test_spill_uses_data_filesystem_only(tmp_path, monkeypatch, different_at):
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))
    directory = backend.staging_dir("bronze_real", "source_file_id=" + "a" * 64, "analysis")
    root = directory.parents[1]
    original = Path.lstat
    device = backend.data.lstat().st_dev

    def lstat(path):
        metadata = original(path)
        different = path == root if different_at == "run" else path.parent == root and path.name.startswith("probe-")
        if different:
            return SimpleNamespace(st_mode=metadata.st_mode, st_dev=device + 1)
        return metadata

    # 모의 장치 번호만 바꾸며 실제 마운트를 만들거나 기존 파일을 변경하지 않는다.
    monkeypatch.setattr(Path, "lstat", lstat)
    with pytest.raises(PathEscapeError):
        with staging_spill_directory(backend, "analysis", "probe"):
            pass
    assert {path.name for path in root.iterdir()} == {"bronze_real"}

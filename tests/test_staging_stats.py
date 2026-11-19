import os
import shutil
from dataclasses import FrozenInstanceError
from types import SimpleNamespace

import pytest

from lake_io import DatasetPolicy
from lake_io.local import LocalBackend, PathEscapeError
from lake_io.staging_stats import measure_staging


DATASET = "bronze_real"
PARTITION = "event_date=2019-10-01"
RUN_ID = "r1"


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))


@pytest.fixture
def stage(backend):
    return backend.staging_dir(DATASET, PARTITION, RUN_ID)


def test_measures_only_nested_files_in_requested_partition(backend, stage):
    nested = stage / "nested" / "deep"
    nested.mkdir(parents=True)
    (stage / "part-0.parquet").write_bytes(b"abc")
    (nested / "part-1.parquet").write_bytes(b"1234567")
    (nested / "empty.parquet").touch()
    other = backend.staging_dir(DATASET, "event_date=2019-10-02", RUN_ID)
    (other / "part-0.parquet").write_bytes(b"other partition")

    stats = measure_staging(backend, DATASET, PARTITION, RUN_ID)

    assert stats.output_bytes == 10


def test_empty_stage_has_zero_bytes(backend):
    stats = measure_staging(backend, DATASET, PARTITION, RUN_ID)

    assert stats.output_bytes == 0
    assert backend.staging_dir(DATASET, PARTITION, RUN_ID).is_dir()


def test_free_bytes_come_from_disk_usage_for_staging_path(backend, stage, monkeypatch):
    calls = []

    def disk_usage(path):
        calls.append(path)
        return SimpleNamespace(total=1000, used=777, free=223)

    monkeypatch.setattr(shutil, "disk_usage", disk_usage)

    stats = measure_staging(backend, DATASET, PARTITION, RUN_ID)

    assert calls == [stage]
    assert stats.free_bytes == 223


@pytest.mark.parametrize("kind", ["file", "directory", "dangling"])
def test_rejects_symlinks_inside_stage(backend, stage, tmp_path, kind):
    target = tmp_path / "target"
    if kind == "file":
        target.touch()
    elif kind == "directory":
        target.mkdir()
    (stage / "link").symlink_to(target, target_is_directory=kind == "directory")

    with pytest.raises(PathEscapeError):
        measure_staging(backend, DATASET, PARTITION, RUN_ID)


def test_rejects_fifo_inside_stage(backend, stage):
    os.mkfifo(stage / "pipe")

    with pytest.raises(PathEscapeError):
        measure_staging(backend, DATASET, PARTITION, RUN_ID)


@pytest.mark.parametrize(
    ("dataset", "partition", "run_id"),
    [
        ("../bronze_real", PARTITION, RUN_ID),
        (DATASET, "../../outside", RUN_ID),
        (DATASET, PARTITION, "r1/nested"),
    ],
)
def test_rejects_unsafe_staging_path_parts(backend, dataset, partition, run_id):
    with pytest.raises(PathEscapeError):
        measure_staging(backend, dataset, partition, run_id)

    assert not backend.data.exists()


def test_rejects_stage_resolving_outside_backend_data(backend, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    staging_root = backend.data / "_staging"
    staging_root.parent.mkdir(parents=True)
    staging_root.symlink_to(outside, target_is_directory=True)

    with pytest.raises(PathEscapeError):
        measure_staging(backend, DATASET, PARTITION, RUN_ID)

    assert list(outside.iterdir()) == []


def test_rejects_file_replaced_with_symlink_after_scan(backend, stage, monkeypatch):
    staged_file = stage / "output"
    staged_file.touch()
    target = stage / "target"
    target.touch()
    scan_staging = backend._scan_staging

    def scan_then_replace(path):
        files = scan_staging(path)
        staged_file.unlink()
        staged_file.symlink_to(target)
        return files

    monkeypatch.setattr(backend, "_scan_staging", scan_then_replace)

    with pytest.raises(PathEscapeError):
        measure_staging(backend, DATASET, PARTITION, RUN_ID)


@pytest.mark.parametrize("field", ["output_bytes", "free_bytes"])
def test_result_is_immutable(backend, field):
    stats = measure_staging(backend, DATASET, PARTITION, RUN_ID)

    with pytest.raises(FrozenInstanceError):
        setattr(stats, field, 100)


@pytest.mark.parametrize("location", ["root", "nested"])
def test_scan_error_is_not_reported_as_partial_measurement(backend, stage, monkeypatch, location):
    # 탐색 실패를 주입해 0 또는 부분 합계를 정상 측정으로 돌려주지 않는지 검사한다.
    nested = stage / "blocked"
    nested.mkdir()
    (nested / "seven").write_bytes(b"1234567")
    (stage / "visible").write_bytes(b"123")
    blocked = stage if location == "root" else nested
    original_scandir = os.scandir

    def fail_scandir(path):
        if os.fspath(path) == os.fspath(blocked):
            raise PermissionError("fixture: unreadable staging directory")
        return original_scandir(path)

    monkeypatch.setattr(os, "scandir", fail_scandir)
    with pytest.raises(PermissionError, match="unreadable"):
        measure_staging(backend, DATASET, PARTITION, RUN_ID)

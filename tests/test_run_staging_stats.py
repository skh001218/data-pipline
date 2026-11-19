"""같은 run의 staging 사용량을 분리해 검증한다."""
import pytest

from lake_io import DatasetPolicy, LocalBackend


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "storage", policy=DatasetPolicy("real"))


def test_run_stats_include_other_partitions_and_intermediate_only_in_same_run(backend):
    from lake_io.staging_stats import measure_run_staging

    date = backend.staging_dir("bronze_real", "event_date=2020-01-01", "r1")
    quarantine = backend.staging_dir("quarantine_bronze_split", "source_file_id=" + "a" * 64, "r1")
    other_run = backend.staging_dir("bronze_real", "event_date=2020-01-02", "other")
    (date / "part").write_bytes(b"abc")
    (quarantine / "part").write_bytes(b"defg")
    (other_run / "part").write_bytes(b"ignored")
    intermediate = date.parents[1] / "intermediate"
    intermediate.mkdir()
    (intermediate / "records.parquet").write_bytes(b"12345")

    stats = measure_run_staging(backend, "r1")

    assert stats.output_bytes == 12
    assert stats.free_bytes >= 0


@pytest.mark.parametrize("name", ["../escape", "sub/run", "r1\n", True])
def test_run_stats_reject_unsafe_names_before_creation(backend, name):
    from lake_io.local import PathEscapeError
    from lake_io.staging_stats import measure_run_staging

    with pytest.raises(PathEscapeError):
        measure_run_staging(backend, name)
    assert not backend.data.exists()


def test_missing_run_uses_nearest_existing_filesystem_without_creating_it(backend, monkeypatch):
    from types import SimpleNamespace
    from lake_io import staging_stats

    backend.data.mkdir(parents=True)
    calls = []

    def disk_usage(path):
        calls.append(path)
        return SimpleNamespace(free=4321)

    monkeypatch.setattr(staging_stats.shutil, "disk_usage", disk_usage)
    stats = staging_stats.measure_run_staging(backend, "new")
    assert (stats.output_bytes, stats.free_bytes) == (0, 4321)
    assert calls == [backend.data]
    assert not (backend.data / "_staging").exists()


@pytest.mark.parametrize("at_root", [True, False], ids=["run-root", "nested"])
def test_run_stats_reject_aliases(backend, tmp_path, at_root):
    from lake_io.local import PathEscapeError
    from lake_io.staging_stats import measure_run_staging

    target = tmp_path / "target"
    target.mkdir()
    if at_root:
        root = backend.data / "_staging" / "r1"
        root.parent.mkdir(parents=True)
        root.symlink_to(target, target_is_directory=True)
    else:
        directory = backend.staging_dir("bronze_real", "event_date=2020-01-01", "r1")
        (directory / "alias").symlink_to(target, target_is_directory=True)
    with pytest.raises(PathEscapeError):
        measure_run_staging(backend, "r1")
    assert list(target.iterdir()) == []


@pytest.mark.parametrize("error_type", [PermissionError, FileNotFoundError])
def test_nested_run_scan_failure_does_not_return_partial_sum(backend, monkeypatch, error_type):
    import os

    from lake_io.staging_stats import measure_run_staging

    blocked = backend.staging_dir("bronze_real", "event_date=2020-01-01", "r1") / "blocked"
    blocked.mkdir()
    (blocked.parent / "visible").write_bytes(b"123")
    (blocked / "hidden").write_bytes(b"456")
    scandir = os.scandir
    error = error_type("fixture staging scan error")

    def fail_scandir(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(blocked):
            raise error
        return scandir(path)

    monkeypatch.setattr(os, "scandir", fail_scandir)
    with pytest.raises(error_type) as caught:
        measure_run_staging(backend, "r1")
    assert caught.value is error


def test_disappearance_after_scan_does_not_return_partial_sum(backend, monkeypatch):
    from lake_io.staging_stats import measure_run_staging

    directory = backend.staging_dir("bronze_real", "event_date=2020-01-01", "r1")
    removed = directory / "removed"
    removed.write_bytes(b"456")
    (directory / "visible").write_bytes(b"123")
    scanner = backend._scan_staging

    def scan_then_remove(path):
        files = scanner(path)
        removed.unlink()
        return files

    monkeypatch.setattr(backend, "_scan_staging", scan_then_remove)
    with pytest.raises(FileNotFoundError):
        measure_run_staging(backend, "r1")

"""승인 기획 v14의 run 출력 합계와 data 가용 공간을 검증한다."""

import shutil

import pytest

from lake_io import DatasetPolicy, LocalBackend
from lake_io.run_budget import RunOutputStats, measure_run_outputs


RUN = "candidate"
BRONZE = "bronze_real", "event_date=2020-01-01"


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))


def test_measures_staging_and_actual_data_free_bytes(backend):
    stage = backend.staging_dir(*BRONZE, RUN)
    (stage / "part.parquet").write_bytes(b"abc")
    free_before = shutil.disk_usage(backend.data).free

    result = measure_run_outputs(backend, RUN, expected_partitions=[BRONZE], spill_paths=())

    free_after = shutil.disk_usage(backend.data).free
    assert isinstance(result, RunOutputStats)
    assert result.output_bytes == 3
    assert min(free_before, free_after) <= result.free_bytes <= max(free_before, free_after)


def write_output(directory, contents):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "part.parquet").write_bytes(contents)


def measure(backend, *, expected_partitions=(), spill_paths=()):
    return measure_run_outputs(
        backend, RUN, expected_partitions=expected_partitions, spill_paths=spill_paths,
    )


def test_measures_actual_partitions_before_during_and_after_rename(backend):
    from lake_io.policy import fault_dataset

    extra = "quarantine_bronze_split", "source_file_id=" + "a" * 64
    fault = fault_dataset("b" * 64, "eval"), "batch=1"
    stage = backend.staging_dir(*BRONZE, RUN)
    quarantine_stage = backend.staging_dir(*extra, RUN)
    write_output(stage / "nested", b"abc")
    write_output(quarantine_stage, b"12345")
    write_output(backend.staging_dir("bronze_real", extra[1], RUN), b"record")
    write_output(stage.parents[1] / "intermediate", b"legacy")
    write_output(backend.data / fault[0] / fault[1] / f"v={RUN}", b"xy")
    write_output(backend.staging_dir(*BRONZE, "other_run"), b"ignored staging")
    write_output(backend.data / BRONZE[0] / BRONZE[1] / "v=failed", b"ignored version")

    assert measure(backend, expected_partitions=[BRONZE]).output_bytes == 22

    # 실제 파일 이동 중간과 이후에도 호출은 쓰기가 멈춘 경계에서만 수행한다.
    stage.rename(backend.data / BRONZE[0] / BRONZE[1] / f"v={RUN}")
    assert measure(backend, expected_partitions=[BRONZE]).output_bytes == 22

    target = backend.data / extra[0] / extra[1] / f"v={RUN}"
    target.parent.mkdir(parents=True)
    quarantine_stage.rename(target)
    assert measure(backend, expected_partitions=[BRONZE, extra]).output_bytes == 22


def test_metadata_raw_spill_and_failed_candidate_only_affect_real_filesystem_usage(backend, monkeypatch):
    stage = backend.staging_dir(*BRONZE, RUN)
    write_output(stage, b"abc")
    spill = stage.parents[1] / "_duckdb_spill"
    write_output(spill, b"spill")
    write_output(backend.raw, b"raw")
    for name in ("_readers", "_tombstones", "bronze_runs", "bronze_real"):
        write_output(backend.data / "_manifests" / name, b"metadata")
    failed = backend.data / BRONZE[0] / BRONZE[1] / "v=failed"
    write_output(failed, b"older candidate")

    real_disk_usage = shutil.disk_usage
    readings = []

    def record_disk_usage(path):
        result = real_disk_usage(path)
        readings.append((path, result.free))
        return result

    monkeypatch.setattr(shutil, "disk_usage", record_disk_usage)
    result = measure(backend, expected_partitions=[BRONZE], spill_paths=[spill])

    assert result.output_bytes == 3
    assert readings == [(backend.data, result.free_bytes)]
    assert (failed / "part.parquet").read_bytes() == b"older candidate"


def test_uses_data_mount_free_and_pure_budget_boundaries(backend, monkeypatch):
    from types import SimpleNamespace

    from lake_io.run_budget import check_run_budget

    stage = backend.staging_dir(*BRONZE, RUN)
    write_output(stage, b"abc")
    simulated_free = {backend.root: 999, backend.data: 17, stage: 555}
    calls = []

    def disk_usage(path):
        calls.append(path)
        return SimpleNamespace(free=simulated_free[path])

    monkeypatch.setattr(shutil, "disk_usage", disk_usage)

    def check(upper, lower):
        return check_run_budget(
            backend, RUN, expected_partitions=[BRONZE], spill_paths=(),
            max_output_bytes=upper, min_free_bytes=lower,
        )

    assert check(3, 17) == RunOutputStats(3, 17)
    with pytest.raises(ValueError, match="출력량"):
        check(2, 17)
    with pytest.raises(ValueError, match="가용 디스크"):
        check(3, 18)
    with pytest.raises(ValueError, match="max_output_bytes"):
        check(True, 17)
    with pytest.raises(ValueError, match="min_free_bytes"):
        check(3, False)
    assert calls == [backend.data] * 5


def test_absent_data_fails_without_probing_root(backend, monkeypatch):
    backend.root.mkdir()
    monkeypatch.setattr(shutil, "disk_usage", lambda _: pytest.fail("잘못된 파일시스템 조회"))
    with pytest.raises(FileNotFoundError, match="data"):
        measure(backend)
    assert not backend.data.exists()


def test_empty_new_run_with_prepared_data(backend):
    backend.data.mkdir(parents=True)
    assert measure(backend).output_bytes == 0
    assert list(backend.data.iterdir()) == []


def test_same_partition_in_both_locations_fails_even_when_not_expected(backend):
    stage = backend.staging_dir(*BRONZE, RUN)
    write_output(stage, b"staged")
    write_output(backend.data / BRONZE[0] / BRONZE[1] / f"v={RUN}", b"moved")
    with pytest.raises(ValueError, match="공존"):
        measure(backend)


def test_expected_partition_absent_from_both_locations_fails(backend):
    write_output(backend.staging_dir(*BRONZE, "other_run"), b"ignored")
    write_output(backend.data / BRONZE[0] / BRONZE[1] / "v=older", b"ignored")
    with pytest.raises(FileNotFoundError, match=BRONZE[1]):
        measure(backend, expected_partitions=[BRONZE])


@pytest.mark.parametrize("location", ["staging", "version"])
def test_expected_partition_fails_after_its_last_file_disappears(backend, location):
    directory = backend.staging_dir(*BRONZE, RUN)
    write_output(directory, b"")
    if location == "version":
        target = backend.data / BRONZE[0] / BRONZE[1] / f"v={RUN}"
        target.parent.mkdir(parents=True)
        directory.rename(target)
        directory = target

    # 0바이트 일반 파일도 존재 조건은 충족한다.
    assert measure(backend, expected_partitions=[BRONZE]).output_bytes == 0
    (directory / "part.parquet").unlink()
    assert directory.is_dir()
    assert measure(backend).output_bytes == 0

    with pytest.raises(FileNotFoundError, match=BRONZE[1]):
        measure(backend, expected_partitions=[BRONZE])


@pytest.mark.parametrize("place", ["stage", "version"])
@pytest.mark.parametrize("error_type", [PermissionError, FileNotFoundError])
def test_scan_failure_does_not_return_partial_bytes(backend, monkeypatch, place, error_type):
    import os

    if place == "stage":
        directory = backend.staging_dir(*BRONZE, RUN)
    else:
        directory = backend.data / BRONZE[0] / BRONZE[1] / f"v={RUN}"
    write_output(directory, b"visible")
    blocked = directory / "blocked"
    write_output(blocked, b"hidden")
    real_scandir = os.scandir
    failure = error_type("fixture scan failure")

    def scandir(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(blocked):
            raise failure
        return real_scandir(path)

    monkeypatch.setattr(os, "scandir", scandir)
    with pytest.raises(error_type) as caught:
        measure(backend, expected_partitions=[BRONZE])
    assert caught.value is failure


def test_version_partition_enumeration_permission_failure(backend, monkeypatch):
    import os

    partition = backend.data / BRONZE[0] / BRONZE[1]
    write_output(partition / "v=old", b"older output")
    real_scandir = os.scandir

    def scandir(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(partition):
            raise PermissionError("fixture version listing failure")
        return real_scandir(path)

    monkeypatch.setattr(os, "scandir", scandir)
    with pytest.raises(PermissionError, match="version listing"):
        measure(backend)


@pytest.mark.parametrize("place", ["data", "staging", "run", "dataset", "partition", "version", "file", "metadata"])
def test_symlinks_on_scan_paths_are_rejected(backend, tmp_path, place):
    from lake_io.local import PathEscapeError

    stage = backend.data / "_staging" / RUN
    partition = backend.data / BRONZE[0] / BRONZE[1]
    link = {
        "data": backend.data,
        "staging": stage.parent,
        "run": stage,
        "dataset": backend.data / BRONZE[0],
        "partition": partition,
        "version": partition / f"v={RUN}",
        "file": stage / BRONZE[0] / BRONZE[1] / "alias",
        "metadata": backend.data / "_manifests",
    }[place]
    target = tmp_path / "target"
    target.mkdir()
    link.parent.mkdir(parents=True)
    link.symlink_to(target, target_is_directory=True)
    with pytest.raises(PathEscapeError):
        measure(backend)
    assert list(target.iterdir()) == []


@pytest.mark.parametrize("place", ["stage", "version", "spill"])
def test_special_files_are_rejected_without_opening(backend, place):
    import os

    from lake_io.local import PathEscapeError

    stage = backend.staging_dir(*BRONZE, RUN)
    directory = {
        "stage": stage,
        "version": backend.data / BRONZE[0] / BRONZE[1] / f"v={RUN}",
        "spill": stage.parents[1] / "_duckdb_spill",
    }[place]
    directory.mkdir(parents=True, exist_ok=True)
    os.mkfifo(directory / "pipe")
    spill_paths = [directory] if place == "spill" else ()
    with pytest.raises(PathEscapeError):
        measure(backend, spill_paths=spill_paths)


@pytest.mark.parametrize("path", ["dataset", "partition", "intermediate", "other-run", "raw", "alias", "missing"])
def test_spill_paths_cannot_exempt_output_or_use_an_alias(backend, path):
    stage = backend.staging_dir(*BRONZE, RUN)
    run = stage.parents[1]
    other_stage = backend.staging_dir(*BRONZE, "other")
    write_output(stage, b"part")
    write_output(run / "intermediate", b"intermediate")
    write_output(other_stage.parents[1] / "_duckdb_spill", b"other spill")
    write_output(backend.raw, b"raw")
    alias = run / "_duckdb_spill"
    alias.symlink_to(stage, target_is_directory=True)

    spill = {
        "dataset": stage.parent,
        "partition": stage,
        "intermediate": run / "intermediate",
        "other-run": other_stage.parents[1] / "_duckdb_spill",
        "raw": backend.raw,
        "alias": alias,
        "missing": run / "absent",
    }[path]
    # 별칭 시험 이외에는 대상 경로 자체가 거부 원인인지 확인한다.
    if path != "alias":
        alias.unlink()
    with pytest.raises((ValueError, FileNotFoundError)):
        measure(backend, spill_paths=[spill])


@pytest.mark.parametrize("under_run", [True, False], ids=["staging", "data"])
def test_undeclared_paths_with_reserved_prefix_are_not_ignored(backend, under_run):
    stage = backend.staging_dir(*BRONZE, RUN)
    root = stage.parents[1] if under_run else backend.data
    write_output(root / ("_duckdb_spill_extra" if under_run else "_manifests_extra"), b"ambiguous")
    with pytest.raises(ValueError, match="등록되지 않은"):
        measure(backend)


@pytest.mark.parametrize("run_id", [True, "../escape", "r\n"])
def test_rejects_invalid_run_id(backend, run_id):
    from lake_io.local import PathEscapeError

    with pytest.raises(PathEscapeError):
        measure_run_outputs(backend, run_id, expected_partitions=(), spill_paths=())


@pytest.mark.parametrize("expected", [[("bronze_real", True)], [(True, "part")], [("bronze_real", "../escape")]])
def test_rejects_invalid_expected_partitions(backend, expected):
    with pytest.raises(ValueError):
        measure(backend, expected_partitions=expected)


def test_declaring_spill_does_not_exempt_a_sibling_with_the_same_prefix(backend):
    stage = backend.staging_dir(*BRONZE, RUN)
    spill = stage.parents[1] / "_duckdb_spill"
    write_output(spill, b"declared")
    write_output(spill.with_name("_duckdb_spill_extra"), b"ambiguous")

    with pytest.raises(ValueError, match="등록되지 않은"):
        measure(backend, spill_paths=[spill])


def test_declared_spill_on_another_filesystem_is_rejected(backend, monkeypatch):
    from pathlib import Path
    from types import SimpleNamespace

    from lake_io.local import PathEscapeError

    stage = backend.staging_dir(*BRONZE, RUN)
    spill = stage.parents[1] / "_duckdb_spill"
    write_output(spill / "nested", b"spill")
    real_lstat = Path.lstat

    def lstat(path):
        result = real_lstat(path)
        if path == spill / "nested":
            return SimpleNamespace(st_mode=result.st_mode, st_dev=result.st_dev + 1)
        return result

    monkeypatch.setattr(Path, "lstat", lstat)
    with pytest.raises(PathEscapeError, match="다른 파일시스템"):
        measure(backend, spill_paths=[spill])

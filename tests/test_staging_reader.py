"""staging 열거가 정확한 run·데이터셋·파티션에 한정되는지 확인한다."""
import pytest

from lake_io import DatasetPolicy, LocalBackend, PathEscapeError


DATASET = "bronze_real"
PART = "event_date=2020-01-01"
RUN = "r1"


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "storage", policy=DatasetPolicy("real"))


def test_lists_only_expected_staging_files_and_never_creates_missing_data(backend):
    from lake_io.staging_reader import list_staging_parquets

    stage = backend.staging_dir(DATASET, PART, RUN)
    other_run = backend.staging_dir(DATASET, PART, "other")
    other_dataset = backend.staging_dir("silver_events", PART, RUN)
    version = backend.data / DATASET / PART / "v=r1"
    version.mkdir(parents=True)
    for directory in (stage, other_run, other_dataset, version):
        (directory / "part.parquet").write_bytes(b"fixture")

    result = list_staging_parquets(backend, RUN, DATASET, {PART: 1})
    assert [file.path for file in result[PART]] == [stage / "part.parquet"]
    assert list_staging_parquets(backend, "missing", DATASET, {}) == {}
    assert not (backend.data / "_staging" / "missing").exists()


@pytest.mark.parametrize("kind", ["run", "dataset", "partition"])
def test_flat_and_registered_names_are_required(backend, kind):
    from lake_io.staging_reader import list_staging_parquets

    run = "r1\n" if kind == "run" else RUN
    dataset = "bronze_real_x" if kind == "dataset" else DATASET
    parts = {"../other": 1} if kind == "partition" else {}
    with pytest.raises(ValueError):
        list_staging_parquets(backend, run, dataset, parts)
    assert not backend.data.exists()


@pytest.mark.parametrize("kind", ["symlink", "fifo", "wildcard", "non-parquet"])
def test_nonliteral_or_nonregular_staging_file_is_rejected(backend, tmp_path, kind):
    import os

    from lake_io.staging_reader import list_staging_parquets

    stage = backend.staging_dir(DATASET, PART, RUN)
    file = stage / "part.parquet"
    if kind == "symlink":
        outside = tmp_path / "fixture"
        outside.write_bytes(b"outside")
        file.symlink_to(outside)
    elif kind == "fifo":
        os.mkfifo(file)
    else:
        file.with_name("p[0].parquet" if kind == "wildcard" else "not.parquet.txt").touch()

    with pytest.raises(PathEscapeError):
        list_staging_parquets(backend, RUN, DATASET, {PART: 1})


@pytest.mark.parametrize("kind", ["missing-partition", "extra-partition", "missing-file", "extra-file"])
def test_fails_closed_on_staging_inventory_mismatch(backend, kind):
    from lake_io.staging_reader import list_staging_parquets

    parts = {PART: 1}
    if kind != "missing-partition":
        stage = backend.staging_dir(DATASET, PART, RUN)
        if kind != "missing-file":
            (stage / "one.parquet").touch()
        if kind == "extra-file":
            (stage / "two.parquet").touch()
        if kind == "extra-partition":
            backend.staging_dir(DATASET, "event_date=2020-01-02", RUN)
    with pytest.raises((ValueError, FileNotFoundError)):
        list_staging_parquets(backend, RUN, DATASET, parts)


@pytest.mark.parametrize("error_type", [PermissionError, FileNotFoundError])
def test_strict_scanner_errors_are_not_treated_as_an_empty_list(backend, monkeypatch, error_type):
    import os

    from lake_io.staging_reader import list_staging_parquets

    stage = backend.staging_dir(DATASET, PART, RUN)
    blocked = stage / "blocked"
    blocked.mkdir()
    (blocked / "part.parquet").touch()
    scandir = os.scandir
    error = error_type("staging scan failed")

    def fail(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(blocked):
            raise error
        return scandir(path)

    monkeypatch.setattr(os, "scandir", fail)
    with pytest.raises(error_type) as caught:
        list_staging_parquets(backend, RUN, DATASET, {PART: 1})
    assert caught.value is error


def test_file_disappearing_after_scan_is_not_accepted(backend, monkeypatch):
    from lake_io.staging_reader import list_staging_parquets

    stage = backend.staging_dir(DATASET, PART, RUN)
    file = stage / "part.parquet"
    file.touch()
    original = backend._scan_staging

    def scan_then_remove(path):
        files = original(path)
        file.unlink()
        return files

    monkeypatch.setattr(backend, "_scan_staging", scan_then_remove)
    with pytest.raises(FileNotFoundError):
        list_staging_parquets(backend, RUN, DATASET, {PART: 1})


_SOURCE = "a" * 64


def test_only_explicit_intermediate_partition_is_excluded_and_preserved(backend):
    from lake_io.staging_reader import list_staging_parquets

    stage = backend.staging_dir(DATASET, PART, RUN)
    final = stage / "part.parquet"
    final.touch()
    middle = backend.staging_dir(DATASET, f"source_file_id={_SOURCE}", RUN)
    file = middle / "part-000000.parquet"
    file.write_bytes(b"intermediate stays")

    with pytest.raises(ValueError, match="partitions"):
        list_staging_parquets(backend, RUN, DATASET, {PART: 1})
    found = list_staging_parquets(
        backend, RUN, DATASET, {PART: 1}, intermediate_source_file_id=_SOURCE,
    )
    assert [item.path for item in found[PART]] == [final]
    assert set(found) == {PART}
    assert file.read_bytes() == b"intermediate stays"


@pytest.mark.parametrize(
    "source", ["A" * 64, "a" * 63, "a" * 64 + "\n", "../" + "a" * 64],
)
def test_intermediate_context_requires_exact_lowercase_hex(backend, source):
    from lake_io.staging_reader import list_staging_parquets

    with pytest.raises(ValueError, match="source_file_id"):
        list_staging_parquets(backend, RUN, DATASET, {}, intermediate_source_file_id=source)
    assert not backend.data.exists()


def test_intermediate_context_is_only_available_for_bronze_real(backend):
    from lake_io.staging_reader import list_staging_parquets

    with pytest.raises(ValueError, match="bronze_real"):
        list_staging_parquets(
            backend, RUN, "quarantine_bronze_split", {}, intermediate_source_file_id=_SOURCE,
        )


@pytest.mark.parametrize("kind", ["directory-link", "file-link", "extra-file", "nested", "missing-index"])
def test_intermediate_partition_still_rejects_unsafe_inventory(backend, tmp_path, kind):
    from lake_io.staging_reader import list_staging_parquets

    path = backend.data / "_staging" / RUN / DATASET / f"source_file_id={_SOURCE}"
    if kind == "directory-link":
        path.parent.mkdir(parents=True)
        outside = tmp_path / "outside"
        outside.mkdir()
        path.symlink_to(outside, target_is_directory=True)
    else:
        path.mkdir(parents=True)
        if kind == "file-link":
            target = tmp_path / "file"
            target.touch()
            (path / "part-000000.parquet").symlink_to(target)
        elif kind == "extra-file":
            (path / "part-000000.parquet").touch()
            (path / "unexpected.parquet").touch()
        elif kind == "nested":
            (path / "part-000000.parquet").mkdir()
        else:
            (path / "part-000001.parquet").touch()

    with pytest.raises(PathEscapeError):
        list_staging_parquets(backend, RUN, DATASET, {}, intermediate_source_file_id=_SOURCE)


@pytest.mark.parametrize("error_type", [PermissionError, FileNotFoundError])
def test_intermediate_directory_scan_failure_is_not_ignored(backend, monkeypatch, error_type):
    import os

    from lake_io.staging_reader import list_staging_parquets

    middle = backend.staging_dir(DATASET, f"source_file_id={_SOURCE}", RUN)
    scandir = os.scandir
    error = error_type("중간 staging 탐색 실패")

    def fail(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(middle):
            raise error
        return scandir(path)

    monkeypatch.setattr(os, "scandir", fail)
    with pytest.raises(error_type) as caught:
        list_staging_parquets(backend, RUN, DATASET, {}, intermediate_source_file_id=_SOURCE)
    assert caught.value is error

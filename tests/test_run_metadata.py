"""실제 임시 파일시스템에서 기획서 6.1a의 run 메타데이터를 검증한다."""

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import asdict
from hashlib import sha256
import json
import os
from threading import Barrier

import pytest

from lake_io import ActivationState, BronzeChecks, DatasetPolicy, LocalBackend, ManifestError, PathEscapeError, publish_bronze_run
from lake_io import run_metadata as metadata
from test_candidate_protection import local_lock_doubles


SOURCE = "a" * 64
OTHER = "b" * 64
BRONZE = "bronze_real"
QUARANTINE = "quarantine_bronze_split"
DATE = "event_date=2019-10-01"
FILE_HASH = sha256(b"synthetic").hexdigest()


@pytest.fixture
def backend(lake):
    return LocalBackend(lake, policy=DatasetPolicy("real"))


def manifest(run_id="r1", source=SOURCE, *, empty=False):
    """합성 분할 결과를 만든다. 빈 출력도 하나의 유효한 run이다."""
    return {
        "run_id": run_id,
        "source_file_id": source,
        "partitions": [] if empty else [
            {"dataset": BRONZE, "partition": DATE, "version": run_id, "rows": 2,
             "files": [{"path": "part-0.parquet", "sha256": FILE_HASH, "bytes": 9}]},
            {"dataset": QUARANTINE, "partition": f"source_file_id={source}", "version": run_id,
             "rows": 1, "files": [{"path": "part-0.parquet", "sha256": FILE_HASH, "bytes": 9}]},
        ],
        "quarantine_rows": 0 if empty else 1,
        "source_records": 0 if empty else 3,
        "totals_verified": True,
    }


def run_path(backend, run_id="r1"):
    return backend.data / "_manifests" / "_runs" / f"{run_id}.json"


def test_manifest_round_trip_with_real_version_files(backend, local_lock_doubles):
    """A의 정상 게시 API가 만든 실제 파일·해시를 내부 저장 API로 왕복한다."""
    expected = manifest()
    for output in expected["partitions"]:
        dataset, partition = output["dataset"], output["partition"]
        staging = backend.staging_dir(dataset, partition, "r1")
        (staging / "part-0.parquet").write_bytes(b"synthetic")

    # bronze 직접 게시 금지를 우회하지 않는다. PG 연결만 기존 시험 대역을 쓴다.
    result = publish_bronze_run(
        backend, "r1", SOURCE, conninfo="fixture-lock-only",
        outputs={(output["dataset"], output["partition"]): output["rows"]
                 for output in expected["partitions"]},
        checks=BronzeChecks(expected["source_records"], True, True, True, True),
        max_output_bytes=1024, min_free_bytes=0,
    )
    assert result.state is ActivationState.CONFIRMED
    assert not result.diagnostics
    assert local_lock_doubles == []
    published = {(item.dataset, item.partition): item for item in result.run.outputs}
    for output in expected["partitions"]:
        item = published[output["dataset"], output["partition"]]
        assert [asdict(file) for file in item.files] == output["files"]
        assert item.version == output["version"]

    assert metadata.read_run_manifest(backend, "r1") is None
    metadata.write_run_manifest(backend, expected)
    reader = LocalBackend(backend.root, policy=DatasetPolicy("maintenance"))
    assert metadata.read_run_manifest(reader, "r1", source_file_id=SOURCE) == expected
    assert json.loads(run_path(backend).read_bytes()) == expected


@pytest.mark.parametrize("source", [SOURCE, OTHER])
def test_manifest_cannot_be_rewritten_even_by_another_source(backend, source):
    metadata.write_run_manifest(backend, manifest())
    before = run_path(backend).read_bytes()
    with pytest.raises(FileExistsError):
        metadata.write_run_manifest(backend, manifest(source=source, empty=True))
    assert run_path(backend).read_bytes() == before
    assert list(run_path(backend).parent.iterdir()) == [run_path(backend)]


def test_concurrent_manifest_writers_get_one_winner(backend):
    barrier = Barrier(2)

    def write(source):
        candidate = manifest(source=source, empty=True)
        barrier.wait(timeout=5)
        try:
            metadata.write_run_manifest(backend, candidate)
        except FileExistsError:
            return None
        return candidate

    with ThreadPoolExecutor(2) as pool:
        winners = [result for result in pool.map(write, (SOURCE, OTHER)) if result]
    assert len(winners) == 1
    assert metadata.read_run_manifest(backend, "r1") == winners[0]


@pytest.mark.parametrize("policy", [DatasetPolicy("maintenance"), DatasetPolicy("fault_test", OTHER)])
def test_manifest_write_policy_denies_creation(backend, policy):
    writer = LocalBackend(backend.root, policy=policy)
    with pytest.raises(ValueError):
        metadata.write_run_manifest(writer, manifest())
    assert not run_path(backend).parent.exists()


@pytest.mark.parametrize("bad_run", ["../r1", "r1\n", "/absolute", ".hidden", "x/y", "x\\y", ""])
def test_unsafe_run_id_is_rejected_for_read_and_write(backend, bad_run):
    with pytest.raises(PathEscapeError):
        metadata.write_run_manifest(backend, manifest(run_id=bad_run, empty=True))
    with pytest.raises(PathEscapeError):
        metadata.read_run_manifest(backend, bad_run)


@pytest.mark.parametrize("field,value", [
    ("source_file_id", SOURCE.upper()), ("quarantine_rows", 0),
    ("source_records", 2), ("source_records", True), ("totals_verified", False),
])
def test_invalid_manifest_totals_or_source_are_rejected(backend, field, value):
    with pytest.raises((ValueError, ManifestError)):
        metadata.write_run_manifest(backend, {**manifest(), field: value})
    assert not run_path(backend).exists()


@pytest.mark.parametrize("field,value", [
    ("dataset", "silver_events"), ("partition", "event_date=2019-02-30"),
    ("version", "r2"), ("rows", 0), ("files", []),
    ("files", [{"path": "../outside", "sha256": FILE_HASH}]),
    ("files", [{"path": "/outside", "sha256": FILE_HASH}]),
    ("files", [{"path": "a//b", "sha256": FILE_HASH}]),
    ("files", [{"path": "a", "sha256": "invalid"}]),
    ("files", [{"path": "a", "sha256": FILE_HASH, "bytes": -1}]),
    ("files", [{"path": "a", "sha256": FILE_HASH}] * 2),
])
def test_invalid_partition_entry_is_rejected(backend, field, value):
    expected = manifest()
    expected["partitions"][0][field] = value
    with pytest.raises((ValueError, ManifestError)):
        metadata.write_run_manifest(backend, expected)
    assert not run_path(backend).exists()


def test_duplicate_partition_and_foreign_quarantine_are_rejected(backend):
    expected = manifest()
    expected["partitions"].append(deepcopy(expected["partitions"][0]))
    expected["source_records"] += 2
    with pytest.raises(ManifestError):
        metadata.write_run_manifest(backend, expected)
    expected = manifest()
    expected["partitions"][1]["partition"] = f"source_file_id={OTHER}"
    with pytest.raises(ManifestError):
        metadata.write_run_manifest(backend, expected)


@pytest.mark.parametrize("contents", [b"{broken", b"\xff", b"[]", b'{"run_id":"r1","run_id":"r1"}'])
def test_read_manifest_distinguishes_corruption_from_missing(backend, contents):
    path = run_path(backend)
    path.parent.mkdir(parents=True)
    path.write_bytes(contents)
    with pytest.raises(ManifestError):
        metadata.read_run_manifest(backend, "r1")


def test_read_manifest_checks_identity_and_contents(backend):
    metadata.write_run_manifest(backend, manifest())
    with pytest.raises(ManifestError):
        metadata.read_run_manifest(backend, "r1", source_file_id=OTHER)
    for altered in (manifest(run_id="different"), {**manifest(), "source_records": 0}):
        run_path(backend).write_text(json.dumps(altered), encoding="utf-8")
        with pytest.raises(ManifestError):
            metadata.read_run_manifest(backend, "r1")


@pytest.mark.parametrize("part", ["_manifests", "_runs", "r1.json"])
def test_manifest_symlinks_are_rejected(backend, part):
    outside = backend.root.parent / "aliased"
    outside.mkdir()
    path = run_path(backend)
    link = next(p for p in [path, *path.parents] if p.name == part)
    link.parent.mkdir(parents=True, exist_ok=True)
    link.symlink_to(outside)
    with pytest.raises(PathEscapeError):
        metadata.read_run_manifest(backend, "r1")
    with pytest.raises(PathEscapeError):
        metadata.write_run_manifest(backend, manifest())
    assert list(outside.iterdir()) == []


def test_manifest_special_file_is_rejected_without_reading(backend):
    path = run_path(backend)
    path.parent.mkdir(parents=True)
    os.mkfifo(path)
    with pytest.raises(ManifestError):
        metadata.read_run_manifest(backend, "r1")
    with pytest.raises(FileExistsError):
        metadata.write_run_manifest(backend, manifest())
    assert path.is_fifo()


def active_path(backend, source=SOURCE):
    return backend.data / "_manifests" / "_active" / f"{source}.json"


def test_json_null_is_corruption_in_a_run_manifest(backend):
    path = run_path(backend)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"null")
    with pytest.raises(ManifestError):
        metadata.read_run_manifest(backend, "r1")


def test_active_pointer_is_per_source_and_switches_only_on_request(backend):
    """후보 기록은 활성 포인터를 바꾸지 않고, 빈 run으로 바꾸면 이전 날짜가 사라진다."""
    assert metadata.read_active_pointer(backend, SOURCE) is None
    assert metadata.list_active_pointers(backend) == []
    for candidate in (manifest(), manifest("other-r1", OTHER)):
        metadata.write_run_manifest(backend, candidate)
        metadata.write_active_pointer(backend, candidate["source_file_id"], candidate["run_id"])
    assert metadata.read_active_pointer(backend, SOURCE) == {"source_file_id": SOURCE, "run_id": "r1"}

    metadata.write_run_manifest(backend, manifest("r2", empty=True))
    assert metadata.read_active_pointer(backend, SOURCE)["run_id"] == "r1"
    metadata.write_active_pointer(backend, SOURCE, "r2")
    reader = LocalBackend(backend.root, policy=DatasetPolicy("maintenance"))
    assert metadata.list_active_pointers(reader) == [
        {"source_file_id": SOURCE, "run_id": "r2"},
        {"source_file_id": OTHER, "run_id": "other-r1"},
    ]
    assert metadata.read_run_manifest(reader, "r2")["partitions"] == []
    assert metadata.read_run_manifest(reader, "r1") == manifest()
    assert sorted(item.name for item in active_path(backend).parent.iterdir()) == [
        f"{SOURCE}.json", f"{OTHER}.json",
    ]


@pytest.mark.parametrize("policy", [DatasetPolicy("maintenance"), DatasetPolicy("fault_test", OTHER)])
def test_active_policy_denies_creation_and_replacement(backend, policy):
    writer = LocalBackend(backend.root, policy=policy)
    for run_id in ("r1", "r2"):
        metadata.write_run_manifest(backend, manifest(run_id, empty=True))
    with pytest.raises(ValueError):
        metadata.write_active_pointer(writer, SOURCE, "r1")
    assert not active_path(backend).parent.exists()
    metadata.write_active_pointer(backend, SOURCE, "r1")
    before = active_path(backend).read_bytes()
    with pytest.raises(ValueError):
        metadata.write_active_pointer(writer, SOURCE, "r2")
    assert active_path(backend).read_bytes() == before
    assert metadata.read_active_pointer(writer, SOURCE)["run_id"] == "r1"


@pytest.mark.parametrize("source", ["../outside", SOURCE.upper(), SOURCE + "\n", "/absolute"])
def test_invalid_active_source_is_rejected_for_reads_and_writes(backend, source):
    with pytest.raises(ManifestError):
        metadata.read_active_pointer(backend, source)
    with pytest.raises(ManifestError):
        metadata.write_active_pointer(backend, source, "r1")
    assert not active_path(backend).parent.exists()


@pytest.mark.parametrize("problem", ["missing", "other_source", "wrong_run", "corrupt", "bad_run_id"])
def test_active_write_rejects_invalid_target_and_keeps_current(backend, problem):
    metadata.write_run_manifest(backend, manifest(empty=True))
    metadata.write_active_pointer(backend, SOURCE, "r1")
    before = active_path(backend).read_bytes()
    if problem == "other_source":
        metadata.write_run_manifest(backend, manifest("r2", OTHER, empty=True))
    elif problem == "wrong_run":
        run_path(backend, "r2").write_text(json.dumps(manifest("r3", empty=True)), encoding="utf-8")
    elif problem == "corrupt":
        run_path(backend, "r2").write_bytes(b"}")
    run_id = "../r2" if problem == "bad_run_id" else "r2"
    with pytest.raises((ManifestError, PathEscapeError)):
        metadata.write_active_pointer(backend, SOURCE, run_id)
    assert active_path(backend).read_bytes() == before


@pytest.mark.parametrize("problem", [
    "broken_pointer", "null_pointer", "wrong_pointer_source", "bad_pointer_run",
    "missing_manifest", "corrupt_manifest", "wrong_manifest_run", "wrong_manifest_source",
])
def test_active_read_and_listing_fail_on_corruption_or_bad_reference(backend, problem):
    metadata.write_run_manifest(backend, manifest(empty=True))
    metadata.write_active_pointer(backend, SOURCE, "r1")
    pointer, target = active_path(backend), run_path(backend)
    if problem == "broken_pointer":
        pointer.write_bytes(b"{")
    elif problem == "null_pointer":
        pointer.write_bytes(b"null")
    elif problem == "wrong_pointer_source":
        pointer.write_text(json.dumps({"source_file_id": OTHER, "run_id": "r1"}), encoding="utf-8")
    elif problem == "bad_pointer_run":
        pointer.write_text(json.dumps({"source_file_id": SOURCE, "run_id": "../r1"}), encoding="utf-8")
    elif problem == "missing_manifest":
        target.unlink()
    elif problem == "corrupt_manifest":
        target.write_bytes(b"null")
    elif problem == "wrong_manifest_run":
        target.write_text(json.dumps(manifest("r2", empty=True)), encoding="utf-8")
    else:
        target.write_text(json.dumps(manifest(source=OTHER, empty=True)), encoding="utf-8")
    for operation in (lambda: metadata.read_active_pointer(backend, SOURCE),
                      lambda: metadata.list_active_pointers(backend)):
        with pytest.raises((ManifestError, PathEscapeError)):
            operation()


@pytest.mark.parametrize("leaf", [False, True], ids=["directory-link", "pointer-link"])
def test_active_symlinks_are_rejected(backend, leaf):
    metadata.write_run_manifest(backend, manifest(empty=True))
    outside = backend.root.parent / "aliased"
    outside.mkdir()
    path = active_path(backend)
    link = path if leaf else path.parent
    link.parent.mkdir(parents=True, exist_ok=True)
    link.symlink_to(outside)
    for operation in (lambda: metadata.read_active_pointer(backend, SOURCE),
                      lambda: metadata.list_active_pointers(backend),
                      lambda: metadata.write_active_pointer(backend, SOURCE, "r1")):
        with pytest.raises(PathEscapeError):
            operation()
    assert list(outside.iterdir()) == []


def test_active_listing_distinguishes_access_failure_from_missing(backend, monkeypatch):
    active_path(backend).parent.mkdir(parents=True)
    path_type = type(active_path(backend))
    real_iterdir = path_type.iterdir

    def deny_directory(path):
        if path == active_path(backend).parent:
            raise PermissionError("활성 포인터 열거 실패 주입")
        return real_iterdir(path)

    monkeypatch.setattr(path_type, "iterdir", deny_directory)
    with pytest.raises(PermissionError):
        metadata.list_active_pointers(backend)


def test_active_replace_fsyncs_before_visibility_and_skips_temp_on_listing(backend, monkeypatch):
    metadata.write_run_manifest(backend, manifest(empty=True))
    metadata.write_run_manifest(backend, manifest("r2", empty=True))
    metadata.write_active_pointer(backend, SOURCE, "r1")
    real_replace, real_fsync = os.replace, os.fsync
    steps = []

    def sync(fd):
        real_fsync(fd)
        steps.append("fsync")

    def observe_replace(source, destination):
        assert steps == ["fsync"]
        assert destination == active_path(backend)
        assert json.loads(source.read_bytes()) == {"source_file_id": SOURCE, "run_id": "r2"}
        assert metadata.list_active_pointers(backend) == [{"source_file_id": SOURCE, "run_id": "r1"}]
        real_replace(source, destination)
        steps.append("replace")

    monkeypatch.setattr(os, "fsync", sync)
    monkeypatch.setattr(os, "replace", observe_replace)
    metadata.write_active_pointer(backend, SOURCE, "r2")
    assert steps[:3] == ["fsync", "replace", "fsync"]
    assert metadata.read_active_pointer(backend, SOURCE)["run_id"] == "r2"


@pytest.mark.parametrize("operation", ["fsync", "link", "replace"])
def test_failed_write_leaves_no_partial_publication_or_temp(backend, monkeypatch, operation):
    metadata.write_run_manifest(backend, manifest(empty=True))
    metadata.write_run_manifest(backend, manifest("r2", empty=True))
    metadata.write_active_pointer(backend, SOURCE, "r1")
    before = active_path(backend).read_bytes()

    def fail(*args, **kwargs):
        raise OSError("원자 설치 전 실패 주입")

    monkeypatch.setattr(os, operation, fail)
    if operation in ("fsync", "link"):
        with pytest.raises(OSError, match="원자 설치 전"):
            metadata.write_run_manifest(backend, manifest("r3", empty=True))
        assert metadata.read_run_manifest(backend, "r3") is None
        assert {path.name for path in run_path(backend).parent.iterdir()} == {"r1.json", "r2.json"}
    if operation in ("fsync", "replace"):
        with pytest.raises(OSError, match="원자 설치 전"):
            metadata.write_active_pointer(backend, SOURCE, "r2")
        assert active_path(backend).read_bytes() == before
        assert list(active_path(backend).parent.iterdir()) == [active_path(backend)]


def test_failure_after_replace_can_leave_new_active_pointer(backend, monkeypatch):
    metadata.write_run_manifest(backend, manifest(empty=True))
    metadata.write_run_manifest(backend, manifest("r2", empty=True))
    metadata.write_active_pointer(backend, SOURCE, "r1")

    def fail_dir_sync(path):
        raise OSError("교체 이후 디렉터리 동기화 실패 주입")

    monkeypatch.setattr(metadata, "_fsync_dir", fail_dir_sync)
    with pytest.raises(OSError, match="교체 이후"):
        metadata.write_active_pointer(backend, SOURCE, "r2")
    assert metadata.read_active_pointer(backend, SOURCE)["run_id"] == "r2"
    assert list(active_path(backend).parent.iterdir()) == [active_path(backend)]

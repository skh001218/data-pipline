"""v15 run 예약의 내구성, 배타성 및 저장소 정책을 검증한다."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import json
import os
from threading import Barrier

import pytest

from lake_io import DatasetPolicy, LocalBackend, ManifestError, PathEscapeError
from lake_io import run_claims
from lake_io.run_claims import (
    RunClaimExistsError,
    RunClaimWriteError,
    create_run_claim,
    verify_run_claim,
)


SOURCE = "a" * 64


@pytest.fixture
def backend(tmp_path):
    warehouse = tmp_path / "task-a-run-claims"
    (warehouse / "data").mkdir(parents=True)
    return LocalBackend(warehouse, policy=DatasetPolicy("real"))


def claim(backend, run_id="oct-run", source_file_id=SOURCE, code_version="snapshot"):
    return create_run_claim(backend, run_id, source_file_id, code_version=code_version)


def claim_path(backend, run_id="oct-run"):
    return backend.data / "_manifests" / "_claims" / f"{run_id}.json"


def test_claim_is_immutable_and_tokens_are_fresh_and_hidden(backend):
    first = claim(backend)
    path = claim_path(backend)
    before = path.read_bytes()
    raw = json.loads(before)
    second = claim(backend, "oct-run-2")
    second_raw = json.loads(claim_path(backend, "oct-run-2").read_bytes())
    assert raw.keys() == {"run_id", "source_file_id", "claim_token", "created_at", "code_version"}
    assert raw["run_id"] == "oct-run"
    assert raw["source_file_id"] == SOURCE
    assert raw["code_version"] == "snapshot"
    assert datetime.fromisoformat(raw["created_at"]).utcoffset() == timedelta(0)
    token = raw["claim_token"]
    # 실패 진단에도 토큰이 표시되지 않도록 직접 비교의 pytest 재작성을 피한다.
    if (len(token) < 32 or len(token) % 2 or any(c not in "0123456789abcdef" for c in token)
            or token == second_raw["claim_token"] or token in repr(first)):
        pytest.fail("예약 토큰 형식·독립성·repr 계약 위반", pytrace=False)
    verify_run_claim(backend, first)
    verify_run_claim(backend, second)
    with pytest.raises(RunClaimExistsError):
        claim(backend, source_file_id="b" * 64)
    if path.read_bytes() != before:
        pytest.fail("기존 예약의 바이트가 변경됨", pytrace=False)


def test_barrier_race_at_link_has_one_winner(backend, monkeypatch):
    barrier = Barrier(2, timeout=5)
    actual_link = os.link

    def synchronized_link(src, dst):
        barrier.wait()
        actual_link(src, dst)

    monkeypatch.setattr(run_claims.os, "link", synchronized_link)

    def compete():
        try:
            claim(backend)
        except RunClaimExistsError:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(lambda _: compete(), range(2))).count(True) == 1
    assert list(claim_path(backend).parent.iterdir()) == [claim_path(backend)]


@pytest.mark.parametrize("directory", ["_claims", "_bronze_run_ids", "_bronze_runs", "_runs"])
def test_all_previous_run_id_entries_block_without_parsing(backend, directory):
    existing = backend.data / "_manifests" / directory / "oct-run.json"
    existing.parent.mkdir(parents=True)
    existing.write_text("legacy or damaged")
    with pytest.raises(RunClaimExistsError):
        claim(backend)
    assert existing.read_text() == "legacy or damaged"
    if directory != "_claims":
        assert not claim_path(backend).exists()


@pytest.mark.parametrize("policy", [DatasetPolicy("maintenance"), DatasetPolicy("fault_test", "f" * 64)])
def test_non_real_policy_creates_nothing(backend, policy):
    with pytest.raises(ValueError, match="real"):
        claim(LocalBackend(backend.root, policy=policy))
    assert not (backend.data / "_manifests").exists()


@pytest.mark.parametrize(
    "run_id,source,version", [
        ("../elsewhere", SOURCE, "v"), ("hidden/slash", SOURCE, "v"),
        (None, SOURCE, "v"), ("oct-run", "A" * 64, "v"), ("oct-run", SOURCE, ""),
    ],
)
def test_invalid_input_creates_nothing(backend, run_id, source, version):
    with pytest.raises(ValueError):
        claim(backend, run_id, source, version)
    assert not (backend.data / "_manifests").exists()


@pytest.mark.parametrize(
    "relative,kind", [
        ("_manifests", "link"), ("_manifests/_claims", "link"),
        ("_manifests/_runs", "link"), ("_manifests/_bronze_run_ids", "fifo"),
        ("_manifests/_claims", "fifo"), ("_manifests/_claims", "file"),
        ("_manifests/_claims/oct-run.json", "link"),
        ("_manifests/_claims/oct-run.json", "fifo"),
        ("_manifests/_claims/oct-run.json", "directory"),
    ],
)
def test_symlink_and_special_paths_are_refused(backend, relative, kind):
    target = backend.data / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    outside = backend.root / "outside"
    if kind == "link":
        target.symlink_to(outside)
    elif kind == "fifo":
        os.mkfifo(target)
    elif kind == "file":
        target.touch()
    else:
        target.mkdir()
    with pytest.raises((ManifestError, PathEscapeError)):
        claim(backend)
    assert not outside.exists()
    assert not (backend.data / "_staging").exists()


@pytest.mark.parametrize("phase,exists", [("file_fsync", False), ("after_link", True), ("dir_fsync", True)])
def test_recording_error_rechecks_and_grants_no_claim(backend, monkeypatch, phase, exists):
    path = claim_path(backend)
    actual_fsync_dir = run_claims._fsync_dir
    actual_link = os.link
    observed = []
    actual_exists = run_claims._entry_exists

    def fsync_dir(directory):
        if phase == "dir_fsync" and directory == path.parent:
            assert path.is_file()
            raise OSError("주입한 디렉터리 fsync 오류")
        actual_fsync_dir(directory)

    def fsync(fd):
        raise OSError("주입한 파일 fsync 오류")

    def link(src, dst):
        actual_link(src, dst)
        if phase == "after_link":
            raise OSError("주입한 hard link 이후 오류")

    def entry_exists(backend, entry):
        present = actual_exists(backend, entry)
        if entry == path:
            observed.append(present)
        return present

    monkeypatch.setattr(run_claims, "_fsync_dir", fsync_dir)
    monkeypatch.setattr(run_claims, "_entry_exists", entry_exists)
    monkeypatch.setattr(run_claims.os, "link", link)
    if phase == "file_fsync":
        # 초기 상위 디렉터리 fsync는 실제 호출을 유지한다.
        monkeypatch.setattr(run_claims, "_fsync_dir", lambda _: None)
        monkeypatch.setattr(run_claims.os, "fsync", fsync)
    with pytest.raises(RunClaimWriteError) as failure:
        claim(backend)
    assert failure.value.claim_exists is exists
    assert observed == [False, exists]
    assert path.is_file() is exists
    assert not list(path.parent.glob("*.tmp"))
    if exists:
        with pytest.raises(RunClaimExistsError):
            claim(backend)


def test_unknown_recording_status_still_grants_no_claim(backend, monkeypatch):
    path = claim_path(backend)
    actual_fsync_dir = run_claims._fsync_dir
    actual_exists = run_claims._entry_exists
    readbacks = []

    def fsync_dir(directory):
        if directory == path.parent:
            raise OSError("설치 후 디렉터리 fsync 실패")
        actual_fsync_dir(directory)

    def entry_exists(backend, entry):
        if entry == path and path.is_file():
            readbacks.append(entry)
            raise PermissionError("예약 재조회 실패")
        return actual_exists(backend, entry)

    with monkeypatch.context() as patch:
        patch.setattr(run_claims, "_fsync_dir", fsync_dir)
        patch.setattr(run_claims, "_entry_exists", entry_exists)
        with pytest.raises(RunClaimWriteError) as failure:
            claim(backend)
    assert failure.value.claim_exists is None
    assert readbacks == [path]
    with pytest.raises(RunClaimExistsError):
        claim(backend)

"""정책 통합 사본의 이름·물리 경로 경계를 독립 확인한다."""
from dataclasses import asdict, replace
import json

import pytest

from _locks import HeldLock
from lake_io import LocalBackend, ManifestError, PathEscapeError
from lake_io.policy import DatasetPolicy, fault_dataset


REAL = "silver_events"
FAULT = fault_dataset("a" * 64, "bronze")
PART = "event_date=2019-10-01"


def test_staging_alias_cannot_cross_dataset_policy(lake):
    # fault 이름이 real staging을 가리키는 내부 링크로 쓰기 경계를 우회하면 안 된다.
    real = LocalBackend(lake, policy=DatasetPolicy("real"))
    stage = real.staging_dir(REAL, PART, "r1")
    (stage / "sentinel").write_text("real")
    alias = real.data / "_staging" / "r1" / FAULT
    alias.symlink_to(stage.parent, target_is_directory=True)
    fault = LocalBackend(lake, policy=DatasetPolicy("fault_test", "a" * 64))
    with pytest.raises(PathEscapeError):
        fault.staging_dir(FAULT, PART, "r1")
    assert (stage / "sentinel").read_text() == "real"


def test_version_alias_cannot_publish_inside_real_dataset(lake):
    # 버전 디렉터리도 내부 링크 별칭을 따라 다른 데이터셋에 게시하면 안 된다.
    real = LocalBackend(lake, policy=DatasetPolicy("real"))
    real_stage = real.staging_dir(REAL, PART, "original")
    (real_stage / "part").write_text("real")
    with HeldLock(REAL, PART) as lock:
        real.publish(REAL, PART, "original", lock=lock)
    previous = real.manifest(REAL, PART)
    (real.data / FAULT).symlink_to(real.data / REAL, target_is_directory=True)
    fault = LocalBackend(lake, policy=DatasetPolicy("fault_test", "a" * 64))
    stage = fault.staging_dir(FAULT, PART, "candidate")
    (stage / "part").write_text("fault")
    with HeldLock(FAULT, PART) as lock:
        with pytest.raises(PathEscapeError):
            fault.publish(FAULT, PART, "candidate", lock=lock)
    assert real.manifest(REAL, PART) == previous
    assert not (real.data / REAL / PART / "v=candidate").exists()


def test_manifest_identity_matches_requested_dataset_and_partition(lake):
    # 등록 이름이라도 요청과 다른 identity를 반환하면 pin이 실제 읽기를 보호하지 못한다.
    real = LocalBackend(lake, policy=DatasetPolicy("real"))
    stage = real.staging_dir(REAL, PART, "r1")
    (stage / "part").write_text("real")
    with HeldLock(REAL, PART) as lock:
        original = real.publish(REAL, PART, "r1", lock=lock)
    pointer = real.data / "_manifests" / REAL / f"{PART}.json"
    pointer.write_text(json.dumps(asdict(replace(original, dataset=FAULT))))
    with pytest.raises(ManifestError):
        real.manifest(REAL, PART)


def _published_real(lake):
    backend = LocalBackend(lake, policy=DatasetPolicy("real"))
    stage = backend.staging_dir(REAL, PART, "original")
    (stage / "part").write_text("real")
    with HeldLock(REAL, PART) as lock:
        manifest = backend.publish(REAL, PART, "original", lock=lock)
    return backend, manifest


def test_manifest_partition_mismatch_cannot_create_pin(lake):
    backend, manifest = _published_real(lake)
    pointer = backend.data / "_manifests" / REAL / f"{PART}.json"
    pointer.write_text(json.dumps(asdict(replace(manifest, partition="event_date=2019-10-02"))))
    with pytest.raises(ManifestError):
        backend.manifest(REAL, PART)
    with pytest.raises(ManifestError):
        backend.pin_read("reader", REAL, PART)
    assert not (backend.data / "_manifests" / "_readers").exists()


def test_pointer_alias_rejected_before_version_move(lake):
    real, original = _published_real(lake)
    fault = LocalBackend(lake, policy=DatasetPolicy("fault_test", "a" * 64))
    real_pointer = real.data / "_manifests" / REAL / f"{PART}.json"
    before = real_pointer.read_bytes()
    fault_pointer = fault.data / "_manifests" / FAULT / f"{PART}.json"
    fault_pointer.parent.mkdir(parents=True)
    fault_pointer.symlink_to(real_pointer)
    stage = fault.staging_dir(FAULT, PART, "candidate")
    (stage / "part").write_text("candidate")
    with pytest.raises(PathEscapeError):
        fault.manifest(FAULT, PART)
    with HeldLock(FAULT, PART) as lock, pytest.raises(PathEscapeError):
        fault.publish(FAULT, PART, "candidate", lock=lock)
    assert (stage / "part").read_text() == "candidate"
    assert not (fault.data / FAULT / PART / "v=candidate").exists()
    assert real_pointer.read_bytes() == before
    assert real.manifest(REAL, PART) == original


@pytest.mark.parametrize("alias_kind", ["version", "file"])
def test_files_of_rejects_internal_aliases(lake, alias_kind):
    backend, manifest = _published_real(lake)
    version = backend.data / REAL / PART / "v=original"
    if alias_kind == "version":
        target = version.with_name("v=other")
        version.rename(target)
        version.symlink_to(target, target_is_directory=True)
        with pytest.raises(PathEscapeError):
            backend.list_versions(REAL, PART)
    else:
        path = version / "part"
        target = version / "other"
        path.rename(target)
        path.symlink_to(target)
    with pytest.raises(PathEscapeError):
        backend.files_of(manifest, verify=False)
    assert target.exists()


def test_pin_alias_cannot_register_or_delete_another_runs_pin(lake):
    backend, original = _published_real(lake)
    manifest, token = backend.pin_read("protected", REAL, PART)
    assert manifest == original
    readers = backend.data / "_manifests" / "_readers"
    protected = readers / "protected"
    alias = readers / "other"
    alias.symlink_to(protected, target_is_directory=True)
    pin = protected / REAL / PART / manifest.version / token
    with pytest.raises(PathEscapeError):
        backend.pin_read("other", REAL, PART)
    with pytest.raises(PathEscapeError):
        backend.unpin("other", manifest, token)
    with pytest.raises(PathEscapeError):
        backend.finish_run("other")
    assert list(pin.parent.iterdir()) == [pin]


def test_tombstone_alias_rejected_before_cleanup_removes_version(lake):
    backend, original = _published_real(lake)
    stage = backend.staging_dir(REAL, PART, "current")
    (stage / "part").write_text("current")
    with HeldLock(REAL, PART) as lock:
        current = backend.publish(REAL, PART, "current", lock=lock)
    target = backend.data / "tombstone-target"
    target.mkdir()
    tombstone_base = backend.data / "_manifests" / "_tombstones"
    tombstone_base.symlink_to(target, target_is_directory=True)
    with HeldLock(REAL, PART) as lock, pytest.raises(PathEscapeError):
        backend.cleanup(REAL, PART, lock=lock, retention_s=0)
    assert list(target.iterdir()) == []
    assert backend.manifest(REAL, PART) == current
    assert [p.read_text() for p in backend.files_of(original)] == ["real"]


def test_permission_error_in_path_inspection_is_preserved(lake, monkeypatch):
    from pathlib import Path

    backend, _ = _published_real(lake)
    pointer = backend.data / "_manifests" / REAL / f"{PART}.json"
    error = PermissionError("fixture: cannot inspect pointer")
    lstat = Path.lstat

    def fail_lstat(path, *args, **kwargs):
        if path == pointer:
            raise error
        return lstat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "lstat", fail_lstat)
    with pytest.raises(PermissionError) as caught:
        backend.manifest(REAL, PART)
    assert caught.value is error

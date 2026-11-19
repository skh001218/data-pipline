"""LocalBackend의 정책 경계와 기존 정리 보호를 임시 lake에서 검증한다."""
from dataclasses import asdict, replace
import json
import os
from types import SimpleNamespace

import pytest

from _locks import HeldLock
from lake_io import LocalBackend, LockLostError, LockRequiredError, Manifest, PathEscapeError
from lake_io.policy import DatasetPolicy, fault_dataset


REAL = "silver_events"
BATCH = "a" * 64
OTHER_BATCH = "b" * 64
OWN = fault_dataset(BATCH, "bronze")
OTHER = fault_dataset(OTHER_BATCH, "eval")
PART = "event_date=2019-10-01"


def writer_for(lake, dataset):
    policy = DatasetPolicy("real") if dataset == REAL else DatasetPolicy(
        "fault_test", BATCH if dataset == OWN else OTHER_BATCH
    )
    return LocalBackend(lake, policy=policy)


def publish(backend, dataset, run_id):
    stage = backend.staging_dir(dataset, PART, run_id)
    (stage / "part.txt").write_text(run_id)
    with HeldLock(dataset, PART) as lock:
        return backend.publish(dataset, PART, run_id, lock=lock)


def snapshot(root):
    return {
        path.relative_to(root): path.read_bytes() if path.is_file() else None
        for path in root.rglob("*")
    }


def test_policy_is_exported():
    from lake_io import DatasetPolicy as ExportedPolicy

    assert ExportedPolicy is DatasetPolicy


def test_constructor_requires_keyword_policy(tmp_path):
    with pytest.raises(TypeError):
        LocalBackend(tmp_path / "missing")
    with pytest.raises(TypeError):
        LocalBackend(tmp_path / "positional", DatasetPolicy("real"))
    assert list(tmp_path.iterdir()) == []


class PermissivePolicy(DatasetPolicy):
    def validate_write(self, operation, name):
        return name


@pytest.mark.parametrize(
    "policy", [None, "real", SimpleNamespace(validate_write=lambda *args: args[-1]), PermissivePolicy("real")],
)
def test_constructor_rejects_nonexact_policy(tmp_path, policy):
    with pytest.raises(TypeError):
        LocalBackend(tmp_path / "lake", policy=policy)
    assert list(tmp_path.iterdir()) == []


def test_policy_cannot_be_replaced_or_deleted(lake):
    original = DatasetPolicy("real")
    backend = LocalBackend(lake, policy=original)
    assert backend.policy is original
    for attribute in ("policy", "_policy"):
        with pytest.raises(AttributeError):
            setattr(backend, attribute, DatasetPolicy("maintenance"))
        with pytest.raises(AttributeError):
            delattr(backend, attribute)
    with pytest.raises(AttributeError):
        backend.__init__(lake, policy=DatasetPolicy("maintenance"))
    assert backend.policy is original
    backend.staging_dir(REAL, PART, "allowed")
    with pytest.raises(ValueError):
        backend.staging_dir(OWN, PART, "denied")


@pytest.mark.parametrize(
    ("mode", "dataset", "cleanup_denied"),
    [("real", OWN, True), ("fault_test", REAL, True), ("fault_test", OTHER, True),
     ("maintenance", REAL, False), ("maintenance", OTHER, False)],
)
def test_denied_writes_leave_staging_pointer_versions_and_tombstones_untouched(
    lake, mode, dataset, cleanup_denied
):
    writer = writer_for(lake, dataset)
    publish(writer, dataset, "deleted")
    publish(writer, dataset, "published")
    with HeldLock(dataset, PART) as lock:
        assert writer.cleanup(dataset, PART, lock=lock, retention_s=0) == ["deleted"]
    # 이미 staging이 있어도 정책 거부로 게시하거나 변경할 수 없다.
    (writer.staging_dir(dataset, PART, "pending") / "part.txt").write_bytes(b"pending")
    backend = LocalBackend(lake, policy=DatasetPolicy(mode, BATCH if mode == "fault_test" else None))
    before = snapshot(backend.data)
    with pytest.raises(ValueError):
        backend.staging_dir(dataset, PART, "forbidden")
    assert snapshot(backend.data) == before
    with pytest.raises(ValueError):
        backend.publish(dataset, PART, "pending", lock=None)
    assert snapshot(backend.data) == before
    with HeldLock(dataset, PART) as lock:
        with pytest.raises(ValueError):
            backend.publish(dataset, PART, "pending", lock=lock)
    assert snapshot(backend.data) == before
    if cleanup_denied:
        with pytest.raises(ValueError):
            backend.cleanup(dataset, PART, lock=None, retention_s=0)
        with HeldLock(dataset, PART) as lock:
            with pytest.raises(ValueError):
                backend.cleanup(dataset, PART, lock=lock, retention_s=0)
        assert snapshot(backend.data) == before


@pytest.mark.parametrize("mode", ["real", "fault_test", "maintenance"])
def test_registered_reads_are_independent_of_write_policy(lake, mode):
    reader = LocalBackend(lake, policy=DatasetPolicy(mode, BATCH if mode == "fault_test" else None))
    for dataset in (REAL, OWN, OTHER):
        manifest = publish(writer_for(lake, dataset), dataset, "present")
        assert reader.manifest(dataset, PART) == manifest
        assert reader.list_versions(dataset, PART) == ["present"]
        assert [path.read_text() for path in reader.files_of(manifest)] == ["present"]
        pinned, token = reader.pin_read("reader", dataset, PART)
        assert pinned == manifest
        assert reader._pinned_versions(dataset, PART) == {"present"}
        reader.unpin("reader", manifest, token)
        assert reader._pinned_versions(dataset, PART) == set()
        with reader.reading("reader", dataset, PART) as (current, files):
            assert current == manifest
            assert [path.read_text() for path in files] == ["present"]


def test_unregistered_reads_fail_even_when_paths_exist(lake):
    backend = LocalBackend(lake, policy=DatasetPolicy("maintenance"))
    dataset = "bronze_real_x"
    manifest = Manifest(dataset, PART, "present", [], 0)
    pointer = backend.data / "_manifests" / dataset / f"{PART}.json"
    pointer.parent.mkdir(parents=True)
    pointer.write_text(json.dumps(asdict(manifest)))
    (backend.data / dataset / PART / "v=present").mkdir(parents=True)
    pin = backend.data / "_manifests" / "_readers" / "reader" / dataset / PART / "present" / "token"
    pin.parent.mkdir(parents=True)
    pin.touch()
    before = snapshot(backend.data)
    for read in (
        lambda: backend.manifest(dataset, PART), lambda: backend.list_versions(dataset, PART),
        lambda: backend.files_of(manifest), lambda: backend.pin_read("reader", dataset, PART),
        lambda: backend.unpin("reader", manifest, "token"),
    ):
        with pytest.raises(ValueError):
            read()
    with pytest.raises(ValueError):
        with backend.reading("reader", dataset, PART):
            pytest.fail("미등록 데이터셋의 reading이 성공했다")
    assert snapshot(backend.data) == before


def test_manifest_rejects_unregistered_name_inside_pointer(lake):
    writer = writer_for(lake, REAL)
    manifest = publish(writer, REAL, "present")
    pointer = writer.data / "_manifests" / REAL / f"{PART}.json"
    pointer.write_text(json.dumps(asdict(replace(manifest, dataset="unregistered"))))
    before = snapshot(writer.data)
    with pytest.raises(ValueError):
        writer.manifest(REAL, PART)
    with pytest.raises(ValueError):
        writer.pin_read("reader", REAL, PART)
    assert snapshot(writer.data) == before


def test_read_path_checks_apply_to_registered_data(lake):
    backend = writer_for(lake, REAL)
    manifest = publish(backend, REAL, "present")
    for read in (
        lambda: backend.manifest(REAL, "../outside"),
        lambda: backend.list_versions(REAL, "../outside"),
        lambda: backend.files_of(replace(manifest, version="../outside")),
        lambda: backend.pin_read("../outside", REAL, PART),
        lambda: backend.unpin("reader", manifest, "../outside"),
    ):
        with pytest.raises(PathEscapeError):
            read()


def test_pin_and_list_reject_paths_resolving_outside_data(lake):
    backend = writer_for(lake, REAL)
    manifest = publish(backend, REAL, "present")
    outside = lake.parent / "outside"
    outside.mkdir()
    readers = backend.data / "_manifests" / "_readers"
    readers.symlink_to(outside, target_is_directory=True)
    external_pin = outside / "reader" / REAL / PART / "present" / "token"
    external_pin.parent.mkdir(parents=True)
    external_pin.touch()
    with pytest.raises(PathEscapeError):
        backend.pin_read("another-run", REAL, PART)
    with pytest.raises(PathEscapeError):
        backend.unpin("reader", manifest, "token")
    assert external_pin.exists()
    assert not (outside / "another-run").exists()
    (backend.data / OTHER).symlink_to(outside, target_is_directory=True)
    with pytest.raises(PathEscapeError):
        backend.list_versions(OTHER, PART)


@pytest.mark.parametrize("dataset", [REAL, OWN])
def test_maintenance_cleanup_keeps_lock_pin_retention_and_tombstone_rules(lake, dataset):
    writer = writer_for(lake, dataset)
    maintenance = LocalBackend(lake, policy=DatasetPolicy("maintenance"))
    publish(writer, dataset, "pinned")
    pinned, token = maintenance.pin_read("reader", dataset, PART)
    for version in ("expired", "previous", "current"):
        publish(writer, dataset, version)
    now = 10_000
    for version, mtime in (("pinned", 9_600), ("expired", 9_700), ("previous", 9_990), ("current", 9_995)):
        os.utime(writer.data / dataset / PART / f"v={version}", (mtime, mtime))

    class LosingLock(HeldLock):
        checked = False

        def assert_held(self):
            if self.checked:
                raise LockLostError("삭제 직전 잠금 상실")
            self.checked = True

    before = snapshot(writer.data)
    with pytest.raises(LockRequiredError):
        maintenance.cleanup(dataset, PART, lock=None, retention_s=100, now=now)
    with pytest.raises(LockRequiredError):
        maintenance.cleanup(dataset, PART, lock=HeldLock(dataset, "wrong"), retention_s=100, now=now)
    with pytest.raises(LockLostError):
        maintenance.cleanup(dataset, PART, lock=LosingLock(dataset, PART), retention_s=100, now=now)
    assert snapshot(writer.data) == before
    with HeldLock(dataset, PART) as lock:
        assert maintenance.cleanup(dataset, PART, lock=lock, retention_s=100, now=now) == ["expired"]
        assert maintenance.list_versions(dataset, PART) == ["current", "pinned", "previous"]
        assert maintenance.manifest(dataset, PART).version == "current"
        maintenance.unpin("reader", pinned, token)
        assert maintenance.cleanup(dataset, PART, lock=lock, retention_s=100, now=now) == ["pinned"]
    tombstones = writer.data / "_manifests" / "_tombstones" / dataset / PART
    assert {path.name for path in tombstones.iterdir()} == {"expired", "pinned"}

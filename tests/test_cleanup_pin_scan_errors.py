"""pin 탐색이 불완전하면 정리 작업이 삭제를 시작하지 않는지 검증한다."""
import os

import pytest

from _locks import HeldLock
from lake_io import DatasetPolicy, LocalBackend


@pytest.mark.parametrize("location", ["readers-root", "pinned-version"])
def test_cleanup_does_not_delete_when_pin_scan_fails(lake, monkeypatch, location):
    # 읽는 중인 과거 버전을 만들고 pin 탐색 오류를 주입한다.
    dataset, partition = "silver_events", "event_date=2019-10-01"
    writer = LocalBackend(lake, policy=DatasetPolicy("real"))
    maintenance = LocalBackend(lake, policy=DatasetPolicy("maintenance"))
    pinned, token = None, None
    for version in ("pinned", "current"):
        stage = writer.staging_dir(dataset, partition, version)
        (stage / "part").write_text(version)
        with HeldLock(dataset, partition) as lock:
            writer.publish(dataset, partition, version, lock=lock)
        if version == "pinned":
            pinned, token = writer.pin_read("reader", dataset, partition)
    assert pinned is not None and token is not None
    root = writer.data / "_manifests" / "_readers"
    blocked = root if location == "readers-root" else root / "reader" / dataset / partition / "pinned"
    previous = writer.manifest(dataset, partition)
    versions = writer.list_versions(dataset, partition)
    error = PermissionError("fixture: cannot enumerate protected pins")
    original_scandir = os.scandir

    def fail_scandir(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(blocked):
            raise error
        return original_scandir(path)

    monkeypatch.setattr(os, "scandir", fail_scandir)
    with HeldLock(dataset, partition) as lock:
        with pytest.raises(PermissionError) as caught:
            maintenance.cleanup(dataset, partition, lock=lock, retention_s=0)
    assert caught.value is error
    assert writer.manifest(dataset, partition) == previous
    assert writer.list_versions(dataset, partition) == versions
    assert (writer.data / dataset / partition / "v=pinned" / "part").read_text() == "pinned"
    assert not (writer.data / "_manifests" / "_tombstones").exists()
    # 보호 토큰도 정리 실패에 의해 바뀌지 않아야 한다.
    assert (root / "reader" / dataset / partition / pinned.version / token).is_file()


def test_finished_reader_token_may_disappear_during_scan(lake, monkeypatch):
    # 정상 unpin으로 사라진 토큰만 건너뛰며 접근 권한 오류와 구분한다.
    dataset, partition = "silver_events", "event_date=2019-10-01"
    backend = LocalBackend(lake, policy=DatasetPolicy("real"))
    pinned, token = None, None
    for version in ("pinned", "current"):
        stage = backend.staging_dir(dataset, partition, version)
        (stage / "part").write_text(version)
        with HeldLock(dataset, partition) as lock:
            manifest = backend.publish(dataset, partition, version, lock=lock)
        if version == "pinned":
            pinned, token = backend.pin_read("reader", dataset, partition)
    assert pinned is not None and token is not None
    pin_directory = backend.data / "_manifests" / "_readers" / "reader" / dataset / partition / "pinned"
    original_scandir = os.scandir

    class RemoveTokenAfterListing:
        def __init__(self):
            self.iterator = original_scandir(pin_directory)

        def __enter__(self):
            self.iterator.__enter__()
            return self

        def __iter__(self):
            return self

        def __next__(self):
            return next(self.iterator)

        def __exit__(self, *args):
            self.iterator.__exit__(*args)
            backend.unpin("reader", pinned, token)

    def finish_reader_during_scan(path):
        if not isinstance(path, int) and os.fspath(path) == os.fspath(pin_directory):
            return RemoveTokenAfterListing()
        return original_scandir(path)

    monkeypatch.setattr(os, "scandir", finish_reader_during_scan)
    with HeldLock(dataset, partition) as lock:
        assert backend.cleanup(dataset, partition, lock=lock, retention_s=0) == ["pinned"]
    assert backend.manifest(dataset, partition) == manifest

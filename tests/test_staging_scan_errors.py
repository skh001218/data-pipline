"""공통 staging 탐색 오류가 부분 게시를 허용하지 않는지 검사한다."""
import os

import pytest

from _locks import HeldLock
from lake_io import DatasetPolicy, LocalBackend


def test_scan_failure_keeps_pointer_and_candidate_in_staging(lake, monkeypatch):
    # 유효한 잠금 아래에서도 읽지 못한 후보를 게시하지 않고 이전 포인터를 보존한다.
    backend = LocalBackend(lake, policy=DatasetPolicy("real"))
    dataset, partition = "silver_events", "event_date=2019-10-01"
    first = backend.staging_dir(dataset, partition, "old")
    (first / "part").write_bytes(b"previous")
    with HeldLock(dataset, partition) as lock:
        backend.publish(dataset, partition, "old", lock=lock)
    previous = backend.manifest(dataset, partition)
    stage = backend.staging_dir(dataset, partition, "candidate")
    blocked = stage / "blocked"
    blocked.mkdir()
    (blocked / "hidden").write_bytes(b"1234567")
    (stage / "visible").write_bytes(b"candidate")
    original_scandir = os.scandir

    def fail_scandir(path):
        if os.fspath(path) == os.fspath(blocked):
            raise PermissionError("fixture: cannot scan candidate")
        return original_scandir(path)

    monkeypatch.setattr(os, "scandir", fail_scandir)
    with HeldLock(dataset, partition) as lock:
        with pytest.raises(PermissionError, match="cannot scan"):
            backend.publish(dataset, partition, "candidate", lock=lock)
    assert backend.manifest(dataset, partition) == previous
    assert stage.is_dir()
    assert (stage / "visible").read_bytes() == b"candidate"
    assert not (backend.data / dataset / partition / "v=candidate").exists()

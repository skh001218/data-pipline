"""8.5 저장소 계약: 호스트에서 돌리는 시험 (작성 중단, 동시 읽기, 정리 보호, 경로 안전, raw 덮어쓰기)."""
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from lake_io import LocalBackend, ManifestError, PathEscapeError, RawExistsError

SRC = Path(__file__).resolve().parents[1] / "src"


def write_version(lk: LocalBackend, run_id: str, n_files: int = 3, ds="events", part="event_date=2019-10-01"):
    d = lk.staging_dir(ds, part, run_id)
    for i in range(n_files):
        (d / f"part-{i}.txt").write_text(f"{run_id}\n" * 1000)
    return lk.publish(ds, part, run_id)


def test_raw_overwrite_refused(lake, tmp_path):
    lk = LocalBackend(lake)
    a = tmp_path / "a.csv"; a.write_text("v1")
    b = tmp_path / "b.csv"; b.write_text("v2-different")
    lk.ingest_raw(a, "2019-Oct.csv")
    with pytest.raises(RawExistsError):
        lk.ingest_raw(b, "2019-Oct.csv")
    assert (lake / "raw" / "2019-Oct.csv").read_text() == "v1"
    assert list((lake / "raw" / "_incoming").iterdir()) == []


def test_path_escape_rejected(lake):
    lk = LocalBackend(lake)
    for bad in ["../x", "a/b", "..", ".hidden", ""]:
        with pytest.raises(PathEscapeError):
            lk.staging_dir("events", bad, "r1")
    # 심볼릭 링크로 lake 밖을 가리키는 경우
    outside = lake.parent / "outside"; outside.mkdir()
    (lake / "data" / "events").mkdir()
    os.symlink(outside, lake / "data" / "events" / "event_date=x")
    (lk.staging_dir("events", "event_date=x", "r1") / "p.txt").write_text("x")
    with pytest.raises(PathEscapeError):
        lk.publish("events", "event_date=x", "r1")  # 버전 디렉터리가 lake 밖으로 해석됨
    assert list(outside.iterdir()) == []


def _spawn_publisher(lake: Path, run_id: str, pause: float, stage_only: bool = False):
    code = f"""
import sys, time
from lake_io import LocalBackend
lk = LocalBackend({str(lake)!r})
d = lk.staging_dir('events', 'event_date=2019-10-01', {run_id!r})
for i in range(3):
    (d / f'part-{{i}}.txt').write_text({run_id!r} + '\\n' * 1000)
print('staged', flush=True)
if {stage_only!r}:
    time.sleep(60)
lk.publish('events', 'event_date=2019-10-01', {run_id!r}, _pause_before_pointer={pause!r})
print('published', flush=True)
"""
    return subprocess.Popen([sys.executable, "-c", code], env={**os.environ, "PYTHONPATH": str(SRC)},
                            stdout=subprocess.PIPE, text=True)


@pytest.mark.parametrize("stage_only", [True, False], ids=["kill-during-staging", "kill-before-pointer"])
def test_kill_mid_write_keeps_pointer(lake, stage_only):
    lk = LocalBackend(lake)
    old = write_version(lk, "r1")
    ptr = lake / "data" / "_manifests" / "events" / "event_date=2019-10-01.json"
    before = ptr.read_bytes()
    p = _spawn_publisher(lake, "r2", pause=60, stage_only=stage_only)
    assert p.stdout.readline().strip() == "staged"
    time.sleep(1.0)  # stage_only=False면 버전 디렉터리 이동·임시 포인터 작성 후 대기 중
    p.send_signal(signal.SIGKILL); p.wait()
    assert ptr.read_bytes() == before
    m, files = lk.read_files("events", "event_date=2019-10-01")
    assert m.version == old.version == "r1"
    assert all(f.read_text().startswith("r1") for f in files)


def test_concurrent_reads_see_one_version(lake):
    lk = LocalBackend(lake)
    write_version(lk, "r0", n_files=5)
    stop = threading.Event()
    reads, errors, seen = [0], [], set()

    def reader():
        while not stop.is_set():
            try:
                m, files = lk.read_files("events", "event_date=2019-10-01")
                versions = {f.read_text().split("\n", 1)[0] for f in files}
                if versions != {m.version} or len(files) != 5:
                    errors.append((m.version, versions, len(files)))
                reads[0] += 1
                seen.add(m.version)
            except Exception as e:  # noqa: BLE001
                errors.append(repr(e))

    ts = [threading.Thread(target=reader) for _ in range(4)]
    for t in ts: t.start()
    code = f"""
from lake_io import LocalBackend
lk = LocalBackend({str(lake)!r})
for k in range(1, 41):
    rid = f'r{{k}}'
    d = lk.staging_dir('events', 'event_date=2019-10-01', rid)
    for i in range(5):
        (d / f'part-{{i}}.txt').write_text(rid + '\\n' * 2000)
    lk.publish('events', 'event_date=2019-10-01', rid)
"""
    subprocess.run([sys.executable, "-c", code], env={**os.environ, "PYTHONPATH": str(SRC)}, check=True)
    time.sleep(0.2)
    stop.set()
    for t in ts: t.join()
    assert errors == []
    # 게시가 진행되는 동안 읽기가 실제로 겹쳤는지: 여러 버전을 관찰해야 함
    assert len(seen) >= 5, (reads[0], sorted(seen))
    assert lk.manifest("events", "event_date=2019-10-01").version == "r40"


def test_cleanup_protects_current_previous_and_readers(lake):
    lk = LocalBackend(lake)
    part = "event_date=2019-10-01"
    for r in ["r1", "r2", "r3", "r4"]:
        write_version(lk, r)
        time.sleep(0.01)
    old = time.time() - 30 * 86400
    for r in ["r1", "r2"]:
        os.utime(lake / "data" / "events" / part / f"v={r}", (old, old))
    lk.register_read("run-reader", "events", part, "r1")  # 실행 중 run이 r1을 읽는 중
    removed = lk.cleanup("events", part, retention_s=7 * 86400)
    assert removed == ["r2"]
    assert lk.list_versions("events", part) == ["r1", "r3", "r4"]
    lk.finish_run("run-reader")
    assert lk.cleanup("events", part) == ["r1"]
    # 보존 기간이 지난 직전 버전은 지운다, 현재 버전은 절대 지우지 않는다
    os.utime(lake / "data" / "events" / part / "v=r3", (old, old))
    assert lk.cleanup("events", part) == ["r3"]
    assert lk.list_versions("events", part) == ["r4"]


def test_publish_refuses_existing_version_and_empty(lake):
    lk = LocalBackend(lake)
    write_version(lk, "r1")
    with pytest.raises(ManifestError):
        lk.publish("events", "event_date=2019-10-02", "r9")  # 빈 staging
    d = lk.staging_dir("events", "event_date=2019-10-01", "r1")
    (d / "x.txt").write_text("x")
    with pytest.raises(ManifestError):
        lk.publish("events", "event_date=2019-10-01", "r1")

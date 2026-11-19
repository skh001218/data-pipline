"""8.5 저장소 계약: 호스트에서 돌리는 시험.
raw 덮어쓰기, 경로 안전, staging 심볼릭 링크, 잠금 강제, 작성 중단(부분 staging / 포인터 교체 직전),
게시 중 동시 읽기, 정리 보호(순차 / 동시 pin / 게시·정리와 읽기 경쟁), 버전 이름 재사용 거부."""
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from _locks import HeldLock
from lake_io import DatasetPolicy, LocalBackend, LockRequiredError, ManifestError, PathEscapeError, RawExistsError

ROOT = Path(__file__).resolve().parents[1]
ENV = {**os.environ, "PYTHONPATH": f"{ROOT / 'src'}{os.pathsep}{ROOT / 'tests'}"}
DS, PART = "silver_events", "event_date=2019-10-01"


def write_version(lk: LocalBackend, run_id: str, n_files: int = 3, ds=DS, part=PART):
    d = lk.staging_dir(ds, part, run_id)
    for i in range(n_files):
        (d / f"part-{i}.txt").write_text(f"{run_id}\n" * 1000)
    with HeldLock(ds, part) as lock:
        return lk.publish(ds, part, run_id, lock=lock)


def ptr_path(lake: Path) -> Path:
    return lake / "data" / "_manifests" / DS / f"{PART}.json"


def test_raw_overwrite_refused(lake, tmp_path):
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    a = tmp_path / "a.csv"; a.write_text("v1")
    b = tmp_path / "b.csv"; b.write_text("v2-different")
    lk.ingest_raw(a, "2019-Oct.csv")
    with pytest.raises(RawExistsError):
        lk.ingest_raw(b, "2019-Oct.csv")
    assert (lake / "raw" / "2019-Oct.csv").read_text() == "v1"
    assert list((lake / "raw" / "_incoming").iterdir()) == []


def test_path_escape_rejected(lake):
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    for bad in ["../x", "a/b", "..", ".hidden", ""]:
        with pytest.raises(PathEscapeError):
            lk.staging_dir(DS, bad, "r1")
    # 파티션 디렉터리가 심볼릭 링크로 lake 밖을 가리키는 경우
    outside = lake.parent / "outside"; outside.mkdir()
    (lake / "data" / DS).mkdir()
    os.symlink(outside, lake / "data" / DS / "event_date=x")
    (lk.staging_dir(DS, "event_date=x", "r1") / "p.txt").write_text("x")
    with pytest.raises(PathEscapeError), HeldLock(DS, "event_date=x") as lock:
        lk.publish(DS, "event_date=x", "r1", lock=lock)
    assert list(outside.iterdir()) == []


@pytest.mark.parametrize("kind", ["file", "dir"])
def test_staging_symlink_rejected_and_pointer_kept(lake, kind):
    """M2: staging 안의 심볼릭 링크는 게시 전에 거부하고, 이전 포인터를 유지한다."""
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    write_version(lk, "r1")
    before = ptr_path(lake).read_bytes()
    outside = lake.parent / "secret"; outside.mkdir()
    (outside / "s.txt").write_text("outside")
    d = lk.staging_dir(DS, PART, "r2")
    (d / "ok.txt").write_text("r2")
    if kind == "file":
        os.symlink(outside / "s.txt", d / "link.txt")
    else:
        os.symlink(outside, d / "linkdir")
    with pytest.raises(PathEscapeError), HeldLock(DS, PART) as lock:
        lk.publish(DS, PART, "r2", lock=lock)
    assert ptr_path(lake).read_bytes() == before
    assert not (lake / "data" / DS / PART / "v=r2").exists()


def test_publish_and_cleanup_require_matching_lock(lake):
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    (lk.staging_dir(DS, PART, "r1") / "p.txt").write_text("x")
    with pytest.raises(LockRequiredError):
        lk.publish(DS, PART, "r1", lock=None)
    with pytest.raises(LockRequiredError), HeldLock(DS, "event_date=2019-10-02") as other:
        lk.publish(DS, PART, "r1", lock=other)
    released = HeldLock(DS, PART); released.held = False
    with pytest.raises(LockRequiredError):
        lk.cleanup(DS, PART, lock=released)


PARTIAL_WRITER = """
import sys, time
from lake_io import DatasetPolicy, LocalBackend
lk = LocalBackend(sys.argv[1], policy=DatasetPolicy("real"))
d = lk.staging_dir('silver_events', 'event_date=2019-10-01', 'r2')
(d / 'part-0.txt').write_text('r2\\n' * 1000)
f = open(d / 'part-1.txt', 'w')
f.write('r2\\n' * 500)          # 두 번째 파일을 절반만 쓴 상태
f.flush()
print('partial', flush=True)
time.sleep(120)
"""

BEFORE_POINTER_WRITER = """
import sys, time
from lake_io import DatasetPolicy, LocalBackend
from _locks import HeldLock
lk = LocalBackend(sys.argv[1], policy=DatasetPolicy("real"))
d = lk.staging_dir('silver_events', 'event_date=2019-10-01', 'r2')
for i in range(3):
    (d / f'part-{i}.txt').write_text('r2\\n' * 1000)
def ready():
    print('before_pointer_replace', flush=True)
    time.sleep(120)
with HeldLock('silver_events', 'event_date=2019-10-01') as lock:
    lk.publish('silver_events', 'event_date=2019-10-01', 'r2', lock=lock, _hooks={'before_pointer_replace': ready})
"""


@pytest.mark.parametrize("script,signal_line", [
    (PARTIAL_WRITER, "partial"),
    (BEFORE_POINTER_WRITER, "before_pointer_replace"),
], ids=["kill-mid-file-in-staging", "kill-after-version-move-before-pointer-replace"])
def test_kill_mid_write_keeps_pointer(lake, script, signal_line):
    """M3: 실제 중단 지점에 도달했다는 신호를 받은 뒤 SIGKILL 한다."""
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    write_version(lk, "r1")
    before = ptr_path(lake).read_bytes()
    p = subprocess.Popen([sys.executable, "-c", script, str(lake)], env=ENV, stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == signal_line
        # 중단 지점 상태 확인
        if signal_line == "partial":
            half = lake / "data" / "_staging" / "r2" / DS / PART / "part-1.txt"
            assert half.stat().st_size == len("r2\n") * 500
        else:
            assert (lake / "data" / DS / PART / "v=r2").is_dir()
            assert list(ptr_path(lake).parent.glob(f".{PART}.json.*.tmp"))
        p.send_signal(signal.SIGKILL)
        p.wait(timeout=10)
    finally:
        if p.poll() is None:
            p.kill()
    assert ptr_path(lake).read_bytes() == before
    with lk.reading("check", DS, PART) as (m, files):
        assert m.version == "r1"
        assert all(f.read_text().startswith("r1") for f in files)


CONTINUOUS_PUBLISHER = """
import sys, time
from lake_io import DatasetPolicy, LocalBackend
from _locks import HeldLock
lk = LocalBackend(sys.argv[1], policy=DatasetPolicy("real")); n = int(sys.argv[2]); do_cleanup = sys.argv[3] == '1'
for k in range(1, n + 1):
    rid = f'r{k}'
    d = lk.staging_dir('silver_events', 'event_date=2019-10-01', rid)
    for i in range(5):
        (d / f'part-{i}.txt').write_text(rid + '\\n' * 2000)
    with HeldLock('silver_events', 'event_date=2019-10-01') as lock:
        lk.publish('silver_events', 'event_date=2019-10-01', rid, lock=lock)
        if do_cleanup:
            lk.cleanup('silver_events', 'event_date=2019-10-01', lock=lock, retention_s=0)
    if do_cleanup and k % 5 == 0:
        # 연속 게시 묶음 사이에 독자가 pin을 완료할 기회를 준다.
        time.sleep(0.04)
"""


def _run_readers(lake: Path, n_threads: int, body):
    stop = threading.Event()
    errors, seen, reads = [], set(), [0]

    def loop(tid):
        lk = LocalBackend(lake, policy=DatasetPolicy("real"))
        while not stop.is_set():
            try:
                body(lk, f"reader-{tid}", seen)
                reads[0] += 1
            except Exception as e:  # noqa: BLE001
                errors.append(repr(e))

    ts = [threading.Thread(target=loop, args=(i,)) for i in range(n_threads)]
    for t in ts:
        t.start()
    return stop, ts, errors, seen, reads


def test_concurrent_reads_see_one_version(lake):
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    write_version(lk, "r0", n_files=5)

    def body(lk, run, seen):
        with lk.reading(run, DS, PART) as (m, files):
            versions = {f.read_text().split("\n", 1)[0] for f in files}
            assert versions == {m.version} and len(files) == 5, (m.version, versions)
            seen.add(m.version)

    stop, ts, errors, seen, _ = _run_readers(lake, 4, body)
    subprocess.run([sys.executable, "-c", CONTINUOUS_PUBLISHER, str(lake), "40", "0"], env=ENV, check=True)
    time.sleep(0.2); stop.set()
    for t in ts: t.join()
    assert errors == []
    assert len(seen) >= 5, sorted(seen)  # 게시와 읽기가 실제로 겹쳤는지
    assert lk.manifest(DS, PART).version == "r40"


def test_cleanup_protects_current_previous_and_pinned(lake):
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    for r in ["r1", "r2", "r3", "r4"]:
        write_version(lk, r)
        time.sleep(0.01)
    old = time.time() - 30 * 86400
    for r in ["r1", "r2"]:
        os.utime(lake / "data" / DS / PART / f"v={r}", (old, old))
    # 실행 중 run 이 r1 을 읽고 있다고 등록 (r1 이 현재였을 때 pin 한 것과 같은 상태)
    lk._pin_path("run-reader", DS, PART, "r1", "t1").parent.mkdir(parents=True)
    lk._pin_path("run-reader", DS, PART, "r1", "t1").touch()
    with HeldLock(DS, PART) as lock:
        assert lk.cleanup(DS, PART, lock=lock, retention_s=7 * 86400) == ["r2"]
        assert lk.list_versions(DS, PART) == ["r1", "r3", "r4"]
        lk.finish_run("run-reader")
        assert lk.cleanup(DS, PART, lock=lock) == ["r1"]
        os.utime(lake / "data" / DS / PART / "v=r3", (old, old))
        assert lk.cleanup(DS, PART, lock=lock) == ["r3"]  # 보존 기간이 지난 직전 버전
        assert lk.list_versions(DS, PART) == ["r4"]       # 현재 버전은 지우지 않음


def test_concurrent_pins_from_same_run_are_all_kept(lake):
    """H1 회귀: 같은 run 이 여러 파티션을 동시에 pin 해도 등록이 사라지지 않는다."""
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    parts = [f"event_date=2019-10-{d:02d}" for d in range(1, 25)]
    for p in parts:
        write_version(lk, "v1", ds=DS, part=p)
    barrier = threading.Barrier(len(parts))
    errs = []

    def pin(p):
        try:
            barrier.wait()
            LocalBackend(lake, policy=DatasetPolicy("real")).pin_read("run-x", DS, p)
        except Exception as e:  # noqa: BLE001
            errs.append(repr(e))

    ts = [threading.Thread(target=pin, args=(p,)) for p in parts]
    for t in ts: t.start()
    for t in ts: t.join()
    assert errs == []
    for p in parts:
        assert lk._pinned_versions(DS, p) == {"v1"}, p


def test_nested_and_parallel_reads_of_same_version_keep_protection(lake):
    """H1-R2 회귀: 같은 run·파티션·버전을 중첩/병렬로 읽을 때, 먼저 끝난 읽기가 나머지 읽기의 보호를 지우지 않는다."""
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    write_version(lk, "r1")
    with lk.reading("run-x", DS, PART) as (outer_m, outer_files):
        with lk.reading("run-x", DS, PART) as (inner_m, _):
            assert inner_m.version == outer_m.version == "r1"
        assert lk._pinned_versions(DS, PART) == {"r1"}       # 바깥 읽기의 pin 은 남아 있음
        write_version(lk, "r2")
        old = time.time() - 30 * 86400
        os.utime(lake / "data" / DS / PART / "v=r1", (old, old))
        with HeldLock(DS, PART) as lock:
            assert lk.cleanup(DS, PART, lock=lock, retention_s=0) == []
        assert all(f.read_text().startswith("r1") for f in outer_files)
    with HeldLock(DS, PART) as lock:                           # 모든 읽기가 끝난 뒤에는 지울 수 있음
        assert lk.cleanup(DS, PART, lock=lock, retention_s=0) == ["r1"]

    # 병렬: 같은 버전을 20개 스레드가 읽고, 절반이 먼저 끝나도 나머지 보호는 유지
    write_version(lk, "r3")
    barrier = threading.Barrier(20)
    hold = threading.Event()
    errs = []

    def reader(i):
        try:
            with LocalBackend(lake, policy=DatasetPolicy("real")).reading("run-y", DS, PART) as (m, files):
                barrier.wait()
                if i % 2:
                    hold.wait(10)
                    assert all(f.exists() for f in files)
        except Exception as e:  # noqa: BLE001
            errs.append(repr(e))

    ts = [threading.Thread(target=reader, args=(i,)) for i in range(20)]
    for t in ts: t.start()
    for t in ts[0::2]:                                          # 먼저 끝나는 짝수 스레드 종료를 확인
        t.join(10)
        assert not t.is_alive()
    assert all(t.is_alive() for t in ts[1::2])                  # 홀수 스레드는 아직 읽는 중
    write_version(lk, "r4")
    with HeldLock(DS, PART) as lock:
        removed = lk.cleanup(DS, PART, lock=lock, retention_s=0)
    assert "r3" not in removed
    hold.set()
    for t in ts: t.join()
    assert errs == []


def test_reads_survive_concurrent_publish_and_cleanup(lake):
    """H1 경쟁 시험: 게시+정리(보존 0초)가 계속 도는 동안, pin 한 독자는 파일을 끝까지 읽을 수 있어야 한다.
    pin 직전에 지연을 넣어 '포인터 읽기 → pin' 사이 창을 일부러 넓힌다."""
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    write_version(lk, "r0", n_files=5)

    retried = threading.Event()

    def body(lk, run, seen):
        attempts = 0

        def delay_pin():
            nonlocal attempts
            attempts += 1
            time.sleep(0.003)

        m, tok = lk.pin_read(run, DS, PART, _between_read_and_pin=delay_pin)
        if attempts > 1:
            retried.set()
        try:
            time.sleep(0.002)
            files = lk.files_of(m)  # 해시 검증 포함: 파일이 지워졌으면 FileNotFoundError
            assert len(files) == 5
            seen.add(m.version)
        finally:
            lk.unpin(run, m, tok)

    stop, ts, errors, seen, reads = _run_readers(lake, 6, body)
    subprocess.run([sys.executable, "-c", CONTINUOUS_PUBLISHER, str(lake), "150", "1"], env=ENV, check=True)
    time.sleep(0.2); stop.set()
    for t in ts: t.join()
    tombs = list((lake / "data" / "_manifests" / "_tombstones" / DS / PART).iterdir())
    assert errors == [], errors[:5]
    assert len(tombs) >= 100        # 정리가 실제로 많이 일어났는지
    assert len(seen) >= 10, sorted(seen)
    assert reads[0] >= 100
    assert retried.is_set()  # 포인터 교체와 pin이 실제로 경쟁했는지


def test_publish_refuses_reused_version_names_and_empty(lake):
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    write_version(lk, "r1")
    with pytest.raises(ManifestError), HeldLock(DS, "event_date=2019-10-02") as lock:
        lk.publish(DS, "event_date=2019-10-02", "r9", lock=lock)  # 빈 staging
    (lk.staging_dir(DS, PART, "r1") / "x.txt").write_text("x")
    with pytest.raises(ManifestError), HeldLock(DS, PART) as lock:
        lk.publish(DS, PART, "r1", lock=lock)  # 있는 버전
    write_version(lk, "r2")
    old = time.time() - 30 * 86400
    os.utime(lake / "data" / DS / PART / "v=r1", (old, old))
    with HeldLock(DS, PART) as lock:
        assert lk.cleanup(DS, PART, lock=lock) == ["r1"]
    (lk.staging_dir(DS, PART, "r1") / "x.txt").write_text("again")
    with pytest.raises(ManifestError), HeldLock(DS, PART) as lock:
        lk.publish(DS, PART, "r1", lock=lock)  # 정리된(tombstone) 버전 이름 재사용 거부

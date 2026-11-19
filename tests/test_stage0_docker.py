"""0단계 smoke test 중 Docker가 필요한 시험: 컨테이너 권한, raw 쓰기 거부, PostgreSQL, 작성자 잠금."""
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from conftest import compose_run
from lake_io import DatasetPolicy, LocalBackend, LockBusyError, LockLostError, LockRequiredError, PartitionLock

pytestmark = pytest.mark.docker
ROOT = Path(__file__).resolve().parents[1]
DS, PART = "bronze_real", "event_date=2019-10-01"


def test_worker_cannot_write_raw_but_writes_data_as_host_user(lake, dotenv):
    r = compose_run("worker", lake, """
import os
try:
    open('/lake/raw/evil.csv', 'w').write('x'); print('RAW_WRITE_OK')
except OSError as e:
    print('RAW_DENIED', e.errno)
from lake_io import DatasetPolicy, LocalBackend, lock_key
class OneWriter:  # 컨테이너 권한 시험이라 DB 잠금 대신 단일 작성자 표시만 사용
    held = True; key = lock_key('bronze_real', 'event_date=2019-10-01')
    def assert_held(self): pass
lk = LocalBackend('/lake', policy=DatasetPolicy("real"))
d = lk.staging_dir('bronze_real', 'event_date=2019-10-01', 'c1')
(d / 'p.txt').write_text('c1')
lk.publish('bronze_real', 'event_date=2019-10-01', 'c1', lock=OneWriter())
print('UID', os.getuid(), os.getgid())
""")
    assert r.returncode == 0, r.stderr
    assert "RAW_DENIED" in r.stdout and "RAW_WRITE_OK" not in r.stdout
    assert not (lake / "raw" / "evil.csv").exists()
    assert f"UID {dotenv['HOST_UID']} {dotenv['HOST_GID']}" in r.stdout
    f = lake / "data" / DS / PART / "v=c1" / "p.txt"
    st = f.stat()
    assert (st.st_uid, st.st_gid) == (os.getuid(), os.getgid())
    assert stat.S_IMODE(st.st_mode) == 0o644  # umask 022, 777 우회 없음


def test_collector_writes_raw_only_and_refuses_overwrite(lake, dotenv):
    r = compose_run("collector", lake, """
import pathlib, tempfile
from lake_io import DatasetPolicy, LocalBackend, RawExistsError
lk = LocalBackend('/lake', policy=DatasetPolicy("real"))
src = pathlib.Path(tempfile.mkdtemp()) / 's.csv'; src.write_text('v1')
lk.ingest_raw(src, '2019-Oct.csv'); print('INGEST_OK')
src.write_text('v2')
try:
    lk.ingest_raw(src, '2019-Oct.csv'); print('OVERWRITE_OK')
except RawExistsError:
    print('OVERWRITE_REFUSED')
try:
    open('/lake/data/x', 'w').write('x'); print('DATA_WRITE_OK')
except OSError:
    print('DATA_DENIED')
""")
    assert r.returncode == 0, r.stderr
    assert "INGEST_OK" in r.stdout and "OVERWRITE_REFUSED" in r.stdout and "DATA_DENIED" in r.stdout
    assert (lake / "raw" / "2019-Oct.csv").read_text() == "v1"


def test_postgres_connect(pg_conninfo):
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(pg_conninfo) as c:
        v = c.execute("SHOW server_version").fetchone()[0]
    assert v.startswith("18.")


def _free(pg_conninfo, ds=DS, part=PART) -> bool:
    """다른 연결에서 잠금을 잡을 수 있으면 True (잡았다가 바로 푼다)."""
    try:
        with PartitionLock.connect(pg_conninfo, ds, part):
            return True
    except LockBusyError:
        return False


def test_second_writer_refused_and_lock_released_on_disconnect(pg_conninfo):
    psycopg = pytest.importorskip("psycopg")
    a = psycopg.connect(pg_conninfo, autocommit=True)
    try:
        la = PartitionLock(a, DS, PART).__enter__()
        assert not _free(pg_conninfo)                          # 두 번째 작성자 거부
        assert _free(pg_conninfo, part="event_date=2019-10-02")  # 다른 파티션은 가능
        a.close()  # 작성자 프로세스가 죽은 경우: 연결이 끊기면 잠금 해제
        assert _free(pg_conninfo)
        assert la.held
    finally:
        a.close()


def test_lock_requires_dedicated_autocommit_connection(pg_conninfo):
    """M1: 일반 트랜잭션 연결은 거부한다(SQL 오류로 aborted 되면 unlock 이 실패하기 때문)."""
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(pg_conninfo) as c:
        with pytest.raises(ValueError):
            PartitionLock(c, DS, PART)


def test_lock_released_on_body_exception_and_sql_error(pg_conninfo):
    """M1: 본문 예외·잠금 연결의 SQL 오류 모두 원래 예외가 전파되고 잠금은 풀린다."""
    psycopg = pytest.importorskip("psycopg")
    with pytest.raises(KeyError):
        with PartitionLock.connect(pg_conninfo, DS, PART):
            raise KeyError("body")
    assert _free(pg_conninfo)

    with psycopg.connect(pg_conninfo, autocommit=True) as c:
        with pytest.raises(psycopg.errors.UndefinedTable):
            with PartitionLock(c, DS, PART):
                c.execute("SELECT * FROM no_such_table")
        assert _free(pg_conninfo)

    # 본문에서 잠금 연결이 끊긴 경우: __exit__ 이 새 예외를 만들지 않고, 서버가 잠금을 해제한다
    with psycopg.connect(pg_conninfo, autocommit=True) as c:
        with PartitionLock(c, DS, PART):
            c.close()
        assert _free(pg_conninfo)


def test_unlock_failure_closes_connection(pg_conninfo):
    """M1: unlock 이 실패하면(이미 다른 경로로 풀린 잠금) 연결을 닫아 잠금 잔존을 막는다."""
    psycopg = pytest.importorskip("psycopg")
    c = psycopg.connect(pg_conninfo, autocommit=True)
    lock = PartitionLock(c, DS, PART)
    with pytest.raises(RuntimeError):
        with lock:
            c.execute("SELECT pg_advisory_unlock(%s)", (lock.key,))  # 몰래 풀어 버림
    assert c.closed
    assert _free(pg_conninfo)


WRITER = """
import sys, time
from lake_io import DatasetPolicy, LocalBackend, PartitionLock, LockBusyError
lk = LocalBackend(sys.argv[1], policy=DatasetPolicy("real")); conninfo = sys.argv[2]; rid = sys.argv[3]; hold = float(sys.argv[4])
d = lk.staging_dir('bronze_real', 'event_date=2019-10-01', rid)
(d / 'p.txt').write_text(rid)
try:
    with PartitionLock.connect(conninfo, 'bronze_real', 'event_date=2019-10-01') as lock:
        print('locked', flush=True)
        time.sleep(hold)
        lk.publish('bronze_real', 'event_date=2019-10-01', rid, lock=lock)
        lk.cleanup('bronze_real', 'event_date=2019-10-01', lock=lock, retention_s=0)
    print('published', flush=True)
except LockBusyError:
    print('busy', flush=True)
"""


def test_real_lock_serializes_publishers_across_processes(lake, pg_conninfo):
    """실제 PostgreSQL 잠금으로 두 프로세스가 같은 파티션에 게시: 두 번째는 거부되고 게시본은 첫 번째 것."""
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    a = subprocess.Popen([sys.executable, "-c", WRITER, str(lake), pg_conninfo, "ra", "2"],
                         env=env, stdout=subprocess.PIPE, text=True)
    assert a.stdout.readline().strip() == "locked"
    b = subprocess.run([sys.executable, "-c", WRITER, str(lake), pg_conninfo, "rb", "0"],
                       env=env, capture_output=True, text=True, timeout=60)
    assert b.stdout.strip() == "busy", b.stderr
    assert a.stdout.readline().strip() == "published"
    a.wait(timeout=30)
    assert LocalBackend(lake, policy=DatasetPolicy("real")).manifest(DS, PART).version == "ra"


def _stage(lk, rid):
    (lk.staging_dir(DS, PART, rid) / "p.txt").write_text(rid)


def test_closed_lock_connection_rejected_for_publish_and_cleanup(lake, pg_conninfo):
    """M1-R2 회귀: 잠금 연결이 닫히고 다른 연결이 잠금을 잡은 뒤, 예전 잠금 객체로는 게시·정리할 수 없다."""
    psycopg = pytest.importorskip("psycopg")
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    _stage(lk, "r1")
    with PartitionLock.connect(pg_conninfo, DS, PART) as lock:
        lk.publish(DS, PART, "r1", lock=lock)
    before = lk.manifest(DS, PART)

    c = psycopg.connect(pg_conninfo, autocommit=True)
    stale = PartitionLock(c, DS, PART).__enter__()
    c.close()                                                   # 서버가 잠금 해제
    other = PartitionLock.connect(pg_conninfo, DS, PART).__enter__()  # 다른 작성자가 잠금 획득
    try:
        _stage(lk, "r2")
        with pytest.raises(LockLostError):
            lk.publish(DS, PART, "r2", lock=stale)
        with pytest.raises(LockLostError):
            lk.cleanup(DS, PART, lock=stale, retention_s=0)
        assert lk.manifest(DS, PART) == before
        lk.publish(DS, PART, "r2", lock=other)                  # 실제 보유자는 가능
    finally:
        other.__exit__(None, None, None)


def test_lock_lost_just_before_pointer_replace_keeps_pointer(lake, pg_conninfo):
    """게시 도중(포인터 교체 직전) 잠금 연결이 끊기면 포인터를 바꾸지 않는다."""
    psycopg = pytest.importorskip("psycopg")
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    _stage(lk, "r1")
    with PartitionLock.connect(pg_conninfo, DS, PART) as lock:
        lk.publish(DS, PART, "r1", lock=lock)
    before = lk.manifest(DS, PART)
    c = psycopg.connect(pg_conninfo, autocommit=True)
    _stage(lk, "r2")
    with pytest.raises(LockLostError):
        with PartitionLock(c, DS, PART) as lock:
            lk.publish(DS, PART, "r2", lock=lock, _hooks={"before_pointer_replace": c.close})
    assert lk.manifest(DS, PART) == before
    assert not list((lake / "data" / "_manifests" / DS).glob(f".{PART}.json.*.tmp"))


def test_lock_object_without_server_check_rejected(lake):
    """held·key 만 흉내 낸 객체(assert_held 없음)는 거부한다."""
    class Fake:
        held = True
        key = __import__("lake_io").lock_key(DS, PART)
    lk = LocalBackend(lake, policy=DatasetPolicy("real"))
    _stage(lk, "r1")
    with pytest.raises(LockRequiredError):
        lk.publish(DS, PART, "r1", lock=Fake())

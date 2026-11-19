"""0단계 smoke test 중 Docker가 필요한 시험: 컨테이너 권한, raw 쓰기 거부, PostgreSQL, 작성자 잠금."""
import os
import stat

import pytest

from conftest import compose_run
from lake_io import LockBusyError, PartitionLock

pytestmark = pytest.mark.docker


def test_worker_cannot_write_raw_but_writes_data_as_host_user(lake, dotenv):
    r = compose_run("worker", lake, """
import os
try:
    open('/lake/raw/evil.csv', 'w').write('x'); print('RAW_WRITE_OK')
except OSError as e:
    print('RAW_DENIED', e.errno)
from lake_io import LocalBackend
lk = LocalBackend('/lake')
d = lk.staging_dir('events', 'event_date=2019-10-01', 'c1')
(d / 'p.txt').write_text('c1')
lk.publish('events', 'event_date=2019-10-01', 'c1')
print('UID', os.getuid(), os.getgid())
""")
    assert r.returncode == 0, r.stderr
    assert "RAW_DENIED" in r.stdout and "RAW_WRITE_OK" not in r.stdout
    assert not (lake / "raw" / "evil.csv").exists()
    assert f"UID {dotenv['HOST_UID']} {dotenv['HOST_GID']}" in r.stdout
    f = lake / "data" / "events" / "event_date=2019-10-01" / "v=c1" / "p.txt"
    st = f.stat()
    assert (st.st_uid, st.st_gid) == (os.getuid(), os.getgid())
    assert stat.S_IMODE(st.st_mode) == 0o644  # umask 022, 777 우회 없음


def test_collector_writes_raw_only_and_refuses_overwrite(lake, dotenv):
    r = compose_run("collector", lake, """
import pathlib, tempfile
from lake_io import LocalBackend, RawExistsError
lk = LocalBackend('/lake')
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


def test_second_writer_refused_and_lock_released_on_disconnect(pg_conninfo):
    psycopg = pytest.importorskip("psycopg")
    a = psycopg.connect(pg_conninfo, autocommit=True)
    b = psycopg.connect(pg_conninfo, autocommit=True)
    try:
        la = PartitionLock(a, "events", "event_date=2019-10-01").__enter__()
        with pytest.raises(LockBusyError):
            with PartitionLock(b, "events", "event_date=2019-10-01"):
                pass
        with PartitionLock(b, "events", "event_date=2019-10-02"):  # 다른 파티션은 가능
            pass
        a.close()  # 작성자 프로세스가 죽은 경우: 연결이 끊기면 잠금 해제
        with PartitionLock(b, "events", "event_date=2019-10-01"):
            pass
        assert la.held
    finally:
        a.close(); b.close()

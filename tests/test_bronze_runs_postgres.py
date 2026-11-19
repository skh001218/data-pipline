"""기존 PostgreSQL에서 실제 세션 잠금과 로컬 버전 저장소를 함께 검증한다."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import multiprocessing
from pathlib import Path
from threading import Event

import pytest

from lake_io import DatasetPolicy, LocalBackend, LockBusyError, LockLostError, ManifestError, PartitionLock
from lake_io import bronze_runs as bronze
from lake_io import run_budget
from test_bronze_runs import metadata
from test_candidate_protection import DAY1, DAY2, SOURCE, backend, publish, stage

GLOBAL = bronze.BRONZE_SPLIT_LOCK
LIMIT_TIME = 15


@pytest.fixture
def pg(pg_conninfo):
    return pytest.importorskip("psycopg"), pg_conninfo


@pytest.fixture
def maintenance(backend):
    return LocalBackend(backend.root, policy=DatasetPolicy("maintenance"))


def publish_pg(pg, backend, name, *, keys=(DAY1, DAY2), source=SOURCE, **limits):
    return publish(backend, name, stage(backend, name, keys), source, conninfo=pg[1], **limits)


def cleanup(pg, backend, key=DAY1):
    with PartitionLock.connect(pg[1], *key) as lock:
        return backend.cleanup(*key, lock=lock, retention_s=-1)


def assert_all_locks_free(pg):
    for key in (GLOBAL, DAY1, DAY2):
        with PartitionLock.connect(pg[1], *key) as lock:
            lock.assert_held()


def inject_lock_sql(monkeypatch, target=None, operation=None, *, disconnect=False):
    connect = PartitionLock.connect
    opened = {}
    attempts = []

    class Connection:
        def __init__(self, real, key):
            self.real = real
            self.key = key

        def __getattr__(self, name):
            return getattr(self.real, name)

        @contextmanager
        def cursor(self):
            with self.real.cursor() as cur:
                class Cursor:
                    def fetchone(self):
                        return cur.fetchone()

                    def execute(_, statement, args):
                        if "pg_advisory_unlock" in statement:
                            attempts.append(self.key)
                        if self.key == target and operation in statement:
                            # 실제 세션에서 PostgreSQL 오류를 일으킨다.
                            cur.execute("SELECT 1 / 0")
                        return cur.execute(statement, args)
                yield Cursor()

    def wrap(cls, conninfo, *key):
        lock = connect(conninfo, *key)
        opened[key] = lock
        if key == target and disconnect:
            lock.conn.close()
        if operation is not None:
            lock.conn = Connection(lock.conn, key)
        return lock

    monkeypatch.setattr(PartitionLock, "connect", classmethod(wrap))
    return opened, attempts


@pytest.mark.parametrize("failure", ["busy", "sql", "connection"])
def test_acquisition_failure_after_some_locks_never_publishes(pg, backend, monkeypatch, failure):
    psycopg, conninfo = pg
    with monkeypatch.context() as patch:
        blocker = PartitionLock.connect(conninfo, *DAY2) if failure == "busy" else None
        if blocker:
            blocker.__enter__()
        try:
            opened, _ = inject_lock_sql(
                patch, DAY2, "pg_try_advisory_lock" if failure == "sql" else None,
                disconnect=failure == "connection",
            )
            with pytest.raises(bronze.BronzePublishError) as caught:
                publish_pg(pg, backend, "failed")
            expected = {"busy": LockBusyError, "sql": psycopg.errors.DivisionByZero,
                        "connection": psycopg.OperationalError}
            assert isinstance(caught.value.__cause__, expected[failure])
            assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
            assert list(opened) == [GLOBAL, DAY1, DAY2]
            assert all(lock.conn.closed for lock in opened.values())
        finally:
            if blocker:
                blocker.__exit__(None, None, None)
    assert_all_locks_free(pg)
    assert bronze.read_bronze_run(backend, "failed") is None
    assert bronze.active_bronze_run(backend, SOURCE) is None
    assert all(backend.list_versions(*key) == [] for key in (DAY1, DAY2))
    with pytest.raises(ManifestError, match="이미 사용"):
        publish(backend, "failed", {}, conninfo=conninfo)


def test_release_failure_preserves_business_failure_and_releases_rest(pg, backend, monkeypatch):
    primary = OSError("업무 오류")

    def fail(*args, **kwargs):
        raise primary

    monkeypatch.setattr(backend, "_publish", fail)
    with monkeypatch.context() as patch:
        opened, attempts = inject_lock_sql(patch, DAY2, "pg_advisory_unlock")
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish_pg(pg, backend, "failed")
        assert caught.value.__cause__ is primary
        assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert [type(e) for e in caught.value.diagnostics] == [pg[0].errors.DivisionByZero]
        assert attempts == [DAY2, DAY1, GLOBAL]
        assert all(lock.conn.closed for lock in opened.values())
    assert_all_locks_free(pg)


def test_release_failure_leaves_external_connection_owned_by_caller(pg):
    psycopg, conninfo = pg
    with psycopg.connect(conninfo, autocommit=True) as conn:
        lock = PartitionLock(conn, *DAY1)
        with pytest.raises(RuntimeError, match="해제 실패"):
            with lock:
                assert conn.execute("SELECT pg_advisory_unlock(%s)", (lock.key,)).fetchone()[0]
        assert not conn.closed
        assert conn.execute("SELECT 1").fetchone() == (1,)
    assert_all_locks_free(pg)


@pytest.mark.parametrize("checkpoint", ["just-moved", "between"])
def test_cleanup_cannot_enter_during_candidate_publication(pg, backend, maintenance, monkeypatch, checkpoint):
    publish_pg(pg, backend, "old")
    ready, proceed = Event(), Event()
    original = backend._publish

    def pause():
        ready.set()
        assert proceed.wait(LIMIT_TIME)

    def observed(dataset, partition, run_id, **kwargs):
        if (dataset, partition) != DAY1:
            return original(dataset, partition, run_id, **kwargs)
        if checkpoint == "just-moved":
            return original(dataset, partition, run_id, _hooks={"before_pointer_replace": pause}, **kwargs)
        manifest = original(dataset, partition, run_id, **kwargs)
        pause()
        return manifest

    monkeypatch.setattr(backend, "_publish", observed)
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(publish_pg, pg, backend, "new")
        try:
            assert ready.wait(LIMIT_TIME)
            assert backend._version_dir(*DAY1, "new").is_dir()
            assert backend.manifest(*DAY1).version == ("old" if checkpoint == "just-moved" else "new")
            assert bronze.active_bronze_run(backend, SOURCE).run_id == "old"
            for key in (DAY1, DAY2):
                with pytest.raises(LockBusyError):
                    cleanup(pg, maintenance, key)
                assert not backend._tombstone(*key, "new").exists()
        finally:
            proceed.set()
        assert writer.result(timeout=LIMIT_TIME).state is bronze.ActivationState.CONFIRMED
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snap:
        assert snap.run.run_id == "new"
        for key, paths in zip((DAY1, DAY2), snap.files, strict=True):
            assert cleanup(pg, maintenance, key) == ["old"]
            assert paths[0].parent.name == "v=new"
            assert paths[0].read_bytes() == b"data"


@pytest.mark.parametrize("lost", [GLOBAL, DAY1, DAY2, None])
def test_loss_before_activation_refuses_publication(pg, backend, monkeypatch, lost):
    publish_pg(pg, backend, "old")
    original = run_budget.check_run_budget
    checks = 0
    with monkeypatch.context() as patch:
        opened, _ = inject_lock_sql(patch)

        def check(*args, **kwargs):
            nonlocal checks
            result = original(*args, **kwargs)
            checks += 1
            if checks == 4:
                for key in (opened.keys() if lost is None else (lost,)):
                    lock = opened[key]
                    assert lock.conn.execute("SELECT pg_advisory_unlock(%s)", (lock.key,)).fetchone()[0]
            return result

        patch.setattr(run_budget, "check_run_budget", check)
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish_pg(pg, backend, "new")
        assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert isinstance(caught.value.__cause__, LockLostError)
        assert len(caught.value.diagnostics) == (3 if lost is None else 1)
        assert checks == 4
        assert len(opened) == 3 and all(lock.conn.closed for lock in opened.values())
    assert bronze.active_bronze_run(backend, SOURCE).run_id == "old"
    assert bronze.read_bronze_run(backend, "new") is not None
    assert_all_locks_free(pg)


def worker(lake, conninfo, ready, proceed):
    backend = LocalBackend(lake, policy=DatasetPolicy("real"))
    original = backend._publish

    def pause(dataset, partition, run_id, **kwargs):
        manifest = original(dataset, partition, run_id, **kwargs)
        if (dataset, partition) == DAY1:
            ready.set()
            assert proceed.wait(LIMIT_TIME)
        return manifest

    backend._publish = pause
    publish_pg((None, conninfo), backend, "killed")


def wait_for_server_lock_release(pg):
    psycopg, conninfo = pg
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute("SET statement_timeout = '15s'")
        for key in (GLOBAL, DAY1, DAY2):
            number = bronze.PartitionLock(conn, *key).key
            conn.execute("SELECT pg_advisory_lock(%s)", (number,))
            assert conn.execute("SELECT pg_advisory_unlock(%s)", (number,)).fetchone()[0]


def test_process_kill_keeps_old_snapshot_and_cleanup_respects_active_and_pin(pg, backend, maintenance):
    publish_pg(pg, backend, "old")
    context = multiprocessing.get_context("spawn")
    ready, proceed = context.Event(), context.Event()
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as pinned:
        process = context.Process(target=worker, args=(backend.root, pg[1], ready, proceed))
        process.start()
        try:
            assert ready.wait(LIMIT_TIME)
            assert backend.manifest(*DAY1).version == "killed"
            assert backend.manifest(*DAY2).version == "old"
            process.kill()
            process.join(LIMIT_TIME)
            assert process.exitcode == -9
        finally:
            if process.is_alive():
                process.kill()
                process.join(LIMIT_TIME)
            process.close()
        wait_for_server_lock_release(pg)
        with bronze.reading_bronze_snapshot(backend, "after-kill", SOURCE) as snap:
            assert snap.run.run_id == "old"
            assert all(path.read_bytes() == b"data" for paths in snap.files for path in paths)
        assert cleanup(pg, maintenance) == []
        assert publish_pg(pg, backend, "replacement").state is bronze.ActivationState.CONFIRMED
        assert cleanup(pg, maintenance) == ["killed"]
        assert pinned.files[0][0].is_file()
        assert backend._version_dir(*DAY1, "replacement").is_dir()
    assert cleanup(pg, maintenance) == ["old"]


@pytest.mark.parametrize("fault", ["fsync", "release", "response"])
def test_confirmed_activation_survives_later_error(pg, backend, monkeypatch, fault):
    with monkeypatch.context() as patch:
        if fault == "release":
            opened, attempts = inject_lock_sql(patch, DAY2, "pg_advisory_unlock")
        elif fault == "fsync":
            sync = bronze._fsync_dir

            def fail_active_sync(path):
                if path.name == "_bronze_active":
                    raise OSError("활성 포인터 fsync")
                sync(path)

            patch.setattr(bronze, "_fsync_dir", fail_active_sync)
        else:
            replace = bronze.os.replace

            def fail_after_replace(src, dst):
                replace(src, dst)
                if dst.parent.name == "_bronze_active":
                    raise OSError("포인터 교체 응답 손실")

            patch.setattr(bronze.os, "replace", fail_after_replace)
        result = publish_pg(pg, backend, "confirmed")
        assert result.state is bronze.ActivationState.CONFIRMED
        assert len(result.diagnostics) == 1
        if fault == "release":
            assert isinstance(result.diagnostics[0], pg[0].errors.DivisionByZero)
            assert attempts == [DAY2, DAY1, GLOBAL]
            assert all(lock.conn.closed for lock in opened.values())
        else:
            assert isinstance(result.diagnostics[0], OSError)
    assert bronze.active_bronze_run(backend, SOURCE) == result.run
    assert_all_locks_free(pg)


@pytest.mark.parametrize("read_fails", [False, True])
def test_unconfirmed_replace_with_other_pointer_or_failed_read_is_unknown(pg, backend, monkeypatch, read_fails):
    publish_pg(pg, backend, "old")
    replace = bronze.os.replace
    previous_active_id = bronze._active_id
    attempts = []
    error = OSError("교체 응답 없음")

    def ambiguous(src, dst):
        if dst.parent.name == "_bronze_active":
            attempts.append(dst)
            raise error
        return replace(src, dst)

    def read(backend, source):
        if attempts and read_fails:
            raise PermissionError("활성 조회 실패")
        return previous_active_id(backend, source)

    with monkeypatch.context() as patch:
        patch.setattr(bronze.os, "replace", ambiguous)
        patch.setattr(bronze, "_active_id", read)
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish_pg(pg, backend, "ambiguous")
        assert caught.value.state is bronze.ActivationState.UNKNOWN
        assert caught.value.run_id == "ambiguous"
        assert caught.value.__cause__ is error
        assert len(caught.value.diagnostics) == 1
        assert isinstance(caught.value.diagnostics[0], PermissionError if read_fails else ManifestError)
        assert len(attempts) == 1
    assert bronze.read_bronze_run(backend, "ambiguous") is not None
    assert bronze.active_bronze_run(backend, SOURCE).run_id == "old"
    assert len(list(metadata(backend, "runs", "ambiguous").parent.glob("*.json"))) == 2
    with pytest.raises(ManifestError, match="이미 사용"):
        publish(backend, "ambiguous", {}, conninfo=pg[1])
    assert_all_locks_free(pg)


def test_ownership_conflict_blocks_all_partitions_and_empty_reprocess(pg, backend, maintenance, monkeypatch):
    ready, proceed = Event(), Event()
    original = backend._publish

    def pause(dataset, partition, run_id, **kwargs):
        if run_id == "owner":
            ready.set()
            assert proceed.wait(LIMIT_TIME)
        return original(dataset, partition, run_id, **kwargs)

    monkeypatch.setattr(backend, "_publish", pause)
    other_source = "b" * 64
    with ThreadPoolExecutor(max_workers=1) as pool:
        owner = pool.submit(publish_pg, pg, backend, "owner", keys=(DAY1,))
        try:
            assert ready.wait(LIMIT_TIME)
            with pytest.raises(bronze.BronzePublishError) as busy:
                publish_pg(pg, backend, "racing", source=other_source)
            assert isinstance(busy.value.__cause__, LockBusyError)
            assert busy.value.state is bronze.ActivationState.NOT_ACTIVATED
        finally:
            proceed.set()
        assert owner.result(timeout=LIMIT_TIME).state is bronze.ActivationState.CONFIRMED
    with pytest.raises(bronze.BronzePublishError) as conflict:
        publish_pg(pg, backend, "conflict", source=other_source)
    assert conflict.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert isinstance(conflict.value.__cause__, bronze.BronzeOwnershipError)
    assert conflict.value.__cause__.partitions == (DAY1[1],)
    assert backend.list_versions(*DAY1) == ["owner"]
    assert backend.list_versions(*DAY2) == []
    assert bronze.active_bronze_run(backend, other_source) is None

    assert publish_pg(pg, backend, "more").run.bronze_rows == 2
    assert publish_pg(pg, backend, "less", keys=(DAY1,)).run.bronze_rows == 1
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snap:
        assert [out.partition for out in snap.run.outputs] == [DAY1[1]]
        assert snap.files[0][0].parent.name == "v=less"
    with pytest.raises(ValueError, match="real"):
        publish(maintenance, "restricted", {}, conninfo=pg[1])
    assert not metadata(backend, "run_ids", "restricted").exists()
    assert bronze.active_bronze_run(backend, SOURCE).run_id == "less"
    assert publish_pg(pg, backend, "empty", keys=()).run.outputs == ()
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snap:
        assert snap.run.run_id == "empty"
        assert snap.files == ()


def test_low_free_bytes_with_leftover_candidate_refuses_new_publish(pg, backend, maintenance, monkeypatch):
    publish_pg(pg, backend, "old")
    original = backend._publish

    def stop_second(dataset, partition, run_id, **kwargs):
        if (dataset, partition) == DAY2:
            raise OSError("첫 게시 뒤 중단")
        return original(dataset, partition, run_id, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(backend, "_publish", stop_second)
        with pytest.raises(bronze.BronzePublishError) as stopped:
            publish_pg(pg, backend, "leftover")
        assert stopped.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert backend.manifest(*DAY1).version == "leftover"
    # 현재 실제 가용량보다 반드시 큰 하한을 지정한다.
    unreachable = run_budget.shutil.disk_usage(backend.data).total + 1
    with pytest.raises(bronze.BronzePublishError) as caught:
        publish_pg(pg, backend, "low-space", max_output_bytes=8, min_free_bytes=unreachable)
    assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert isinstance(caught.value.__cause__, ValueError)
    assert "가용 디스크" in str(caught.value.__cause__)
    assert backend.list_versions(*DAY1) == ["leftover", "old"]
    assert backend.list_versions(*DAY2) == ["old"]
    assert cleanup(pg, maintenance) == []
    assert bronze.active_bronze_run(backend, SOURCE).run_id == "old"


@pytest.mark.parametrize("fault,expected_order", [
    ("current", ["current"]),
    ("enumerate", ["current", "active"]),
    ("missing", ["current", "active"]),
    ("corrupt", ["current", "active"]),
    ("identity", ["current", "active"]),
    ("pin", ["current", "active", "pin"]),
    (None, ["current", "active", "pin"]),
])
def test_cleanup_protection_queries_precede_every_tombstone(pg, backend, maintenance, monkeypatch, fault, expected_order):
    publish_pg(pg, backend, "old", keys=(DAY1,))
    publish_pg(pg, backend, "current", keys=(DAY1,))
    manifest = maintenance.manifest
    active = bronze._active_runs
    pins = maintenance._pinned_versions
    observed = []
    directory = metadata(backend, "active", SOURCE).parent
    active_manifest = metadata(backend, "runs", "current")

    def current(*key):
        observed.append("current")
        if fault == "current":
            raise PermissionError("현재 포인터 조회")
        return manifest(*key)

    def scan(backend):
        observed.append("active")
        return active(backend)

    def pinned(*key):
        observed.append("pin")
        if fault == "pin":
            raise PermissionError("pin 조회")
        return pins(*key)

    def iterdir(path):
        if path == directory:
            raise PermissionError("활성 포인터 열거")
        return real_iterdir(path)

    real_iterdir = Path.iterdir
    monkeypatch.setattr(maintenance, "manifest", current)
    monkeypatch.setattr(bronze, "_active_runs", scan)
    monkeypatch.setattr(maintenance, "_pinned_versions", pinned)
    if fault == "enumerate":
        monkeypatch.setattr(Path, "iterdir", iterdir)
    elif fault == "missing":
        active_manifest.unlink()
    elif fault == "corrupt":
        active_manifest.write_text("{")
    elif fault == "identity":
        value = json.loads(active_manifest.read_text())
        value["source_file_id"] = "b" * 64
        active_manifest.write_text(json.dumps(value))
    if fault is None:
        assert cleanup(pg, maintenance) == ["old"]
        assert backend._tombstone(*DAY1, "old").exists()
    else:
        with pytest.raises((ManifestError, PermissionError)):
            cleanup(pg, maintenance)
        assert backend.list_versions(*DAY1) == ["current", "old"]
        assert not backend._tombstone(*DAY1, "old").parent.exists()
    assert observed == expected_order


@pytest.mark.parametrize("failure_checkpoint", [None, 1, 2, 3, 4])
def test_budget_measures_real_rename_at_each_publish_checkpoint(pg, backend, monkeypatch, failure_checkpoint):
    outputs = stage(backend, "measured")
    intermediate = ("silver_events", "event_date=2019-10-01")
    (backend.staging_dir(*intermediate, "measured") / "intermediate.parquet").write_bytes(b"scratch")
    disk_usage = run_budget.shutil.disk_usage
    free = disk_usage(backend.data).free
    checkpoints = []

    def measure(path):
        # 실제 helper가 출력 트리를 계량한 뒤 data 경로의 여유 공간을 읽는다.
        assert path == backend.data
        actual = disk_usage(path)
        versions = tuple(tuple(backend.list_versions(*key)) for key in (DAY1, DAY2))
        checkpoints.append((versions, bronze.read_bronze_run(backend, "measured") is not None))
        if len(checkpoints) == failure_checkpoint:
            return type(actual)(actual.total, actual.total, 0)
        return actual

    monkeypatch.setattr(run_budget.shutil, "disk_usage", measure)
    if failure_checkpoint is None:
        result = publish(backend, "measured", outputs, conninfo=pg[1], max_output_bytes=15, min_free_bytes=1)
        assert result.state is bronze.ActivationState.CONFIRMED
    else:
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish(backend, "measured", outputs, conninfo=pg[1], max_output_bytes=15, min_free_bytes=1)
        assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert isinstance(caught.value.__cause__, ValueError)
        assert "가용 디스크" in str(caught.value.__cause__)
        assert bronze.active_bronze_run(backend, SOURCE) is None
    expected = [
        (((), ()), False),
        ((("measured",), ()), False),
        ((("measured",), ("measured",)), False),
        ((("measured",), ("measured",)), True),
    ]
    assert free > 0
    assert checkpoints == expected[:failure_checkpoint]

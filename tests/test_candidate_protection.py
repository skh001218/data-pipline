"""승인 v14의 게시 상태와 파일 저장소 경계 시험."""
from contextlib import contextmanager

import pytest

from lake_io import DatasetPolicy, LocalBackend, lock_key
from lake_io import bronze_runs as bronze

DAY1 = ("bronze_real", "event_date=2019-10-01")
DAY2 = ("bronze_real", "event_date=2019-10-02")
SOURCE = "a" * 64
LIMITS = {"max_output_bytes": 100, "min_free_bytes": 0}


def stage(backend, run_id, keys=(DAY1, DAY2)):
    for key in keys:
        (backend.staging_dir(*key, run_id) / "data.parquet").write_bytes(b"data")
    return {key: 1 for key in keys}


def publish(backend, run_id, outputs, source=SOURCE, *, conninfo="unused", **limits):
    return bronze.publish_bronze_run(
        backend, run_id, source, conninfo=conninfo, outputs=outputs,
        checks=bronze.BronzeChecks(sum(outputs.values()), True, True, True, True),
        **(LIMITS | limits),
    )


@pytest.fixture
def backend(lake):
    return LocalBackend(lake, policy=DatasetPolicy("real"))


@pytest.fixture
def local_lock_doubles(monkeypatch):
    held = []

    @contextmanager
    def connect(cls, conninfo, *key):
        class Lock:
            def assert_held(self):
                assert key in held

        lock = Lock()
        lock.key = lock_key(*key)
        lock.held = True
        held.append(key)
        try:
            yield lock
        finally:
            held.remove(key)

    monkeypatch.setattr(bronze.PartitionLock, "connect", classmethod(connect))
    return held


def test_all_locks_precede_first_move_and_stay_until_result(backend, local_lock_doubles, monkeypatch):
    original = backend._publish
    visits = []

    def observe(*args, **kwargs):
        visits.append(args[:2])
        assert local_lock_doubles == [bronze.BRONZE_SPLIT_LOCK, DAY1, DAY2]
        return original(*args, **kwargs)

    monkeypatch.setattr(backend, "_publish", observe)
    result = publish(backend, "run", stage(backend, "run", (DAY2, DAY1)))
    assert result.state is bronze.ActivationState.CONFIRMED
    assert visits == [DAY1, DAY2]
    assert local_lock_doubles == []


@pytest.mark.parametrize("limit,confirmed", [(8, True), (7, False)])
def test_real_output_limit_boundary(backend, local_lock_doubles, limit, confirmed):
    outputs = stage(backend, "run")
    if confirmed:
        result = publish(backend, "run", outputs, max_output_bytes=limit)
        assert result.state is bronze.ActivationState.CONFIRMED
    else:
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish(backend, "run", outputs, max_output_bytes=limit)
        assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert backend.list_versions(*DAY1) == []
        assert bronze.active_bronze_run(backend, SOURCE) is None


@pytest.mark.parametrize("failure,expected", [
    ("before", bronze.ActivationState.NOT_ACTIVATED),
    ("other", bronze.ActivationState.UNKNOWN),
    ("read", bronze.ActivationState.UNKNOWN),
    ("response", bronze.ActivationState.CONFIRMED),
    ("sync", bronze.ActivationState.CONFIRMED),
])
def test_replace_result_boundaries_with_real_files(
    backend, local_lock_doubles, monkeypatch, failure, expected
):
    publish(backend, "old", stage(backend, "old", (DAY1,)))
    outputs = stage(backend, "new", (DAY1,))
    replace, read, sync = bronze.os.replace, bronze._active_id, bronze._fsync_dir
    attempted = []
    primary = OSError(failure)

    def attempt(src, dst):
        if dst.parent.name == "_bronze_active":
            assert local_lock_doubles == [bronze.BRONZE_SPLIT_LOCK, DAY1]
            attempted.append(dst)
            if failure in {"other", "read"}:
                raise primary
            if failure == "response":
                replace(src, dst)
                raise primary
        replace(src, dst)

    def lookup(backend, source):
        if attempted:
            assert local_lock_doubles == [bronze.BRONZE_SPLIT_LOCK, DAY1]
            if failure == "read":
                raise PermissionError("활성 조회 실패")
        return read(backend, source)

    def sync_active(path):
        if path.name == "_bronze_active" and failure == "sync":
            raise primary
        sync(path)

    def stop(backend, source, counts):
        raise primary

    with monkeypatch.context() as patch:
        patch.setattr(bronze.os, "replace", attempt)
        patch.setattr(bronze, "_active_id", lookup)
        patch.setattr(bronze, "_fsync_dir", sync_active)
        if failure == "before":
            patch.setattr(bronze, "_check_ownership", stop)
        if expected is bronze.ActivationState.CONFIRMED:
            result = publish(backend, "new", outputs)
            assert result.state is expected
            assert result.diagnostics == (primary,)
        else:
            with pytest.raises(bronze.BronzePublishError) as caught:
                publish(backend, "new", outputs)
            assert caught.value.state is expected
            assert caught.value.__cause__ is primary
            assert len(caught.value.diagnostics) == (failure != "before")
    assert not local_lock_doubles
    assert len(attempted) == (failure != "before")
    assert (bronze.read_bronze_run(backend, "new") is not None) == (failure != "before")
    assert bronze.active_bronze_run(backend, SOURCE).run_id == (
        "new" if expected is bronze.ActivationState.CONFIRMED else "old"
    )


def test_budget_includes_intermediate_at_pre_publish_boundary(backend, local_lock_doubles):
    outputs = stage(backend, "run")
    intermediate = backend.staging_dir("silver_events", DAY1[1], "run") / "intermediate.parquet"
    intermediate.write_bytes(b"extra")
    with pytest.raises(bronze.BronzePublishError) as caught:
        publish(backend, "run", outputs, max_output_bytes=12)
    assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert isinstance(caught.value.__cause__, ValueError)
    assert "출력량" in str(caught.value.__cause__)
    assert all(backend.list_versions(*key) == [] for key in (DAY1, DAY2))


def test_unprepared_data_path_never_activated(tmp_path, local_lock_doubles):
    backend = LocalBackend(tmp_path, policy=DatasetPolicy("real"))
    with pytest.raises(FileNotFoundError):
        publish(backend, "empty", {})
    assert not backend.data.exists()
    assert not local_lock_doubles


@pytest.mark.parametrize("empty_at", ["before-move", "after-move"])
def test_positive_output_directory_without_files_blocks_activation(
    backend, local_lock_doubles, monkeypatch, empty_at
):
    outputs = stage(backend, "empty-output", (DAY1,))
    moved = []
    original = backend._publish

    def observe(*args, **kwargs):
        moved.append(args[:2])
        manifest = original(*args, **kwargs)
        path = backend._version_dir(*DAY1, "empty-output") / "data.parquet"
        path.unlink()
        return manifest

    monkeypatch.setattr(backend, "_publish", observe)
    staging = backend.data / "_staging" / "empty-output" / DAY1[0] / DAY1[1]
    if empty_at == "before-move":
        (staging / "data.parquet").unlink()

    with pytest.raises(bronze.BronzePublishError) as caught:
        publish(backend, "empty-output", outputs)
    assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert bronze.read_bronze_run(backend, "empty-output") is None
    assert bronze.active_bronze_run(backend, SOURCE) is None
    if empty_at == "before-move":
        assert moved == []
        assert staging.is_dir()
    else:
        assert moved == [DAY1]
        assert list(backend._version_dir(*DAY1, "empty-output").iterdir()) == []

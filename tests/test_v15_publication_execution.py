"""v15 실행 자격이 실제 로컬 게시와 활성 포인터 교체를 제어하는지 검사한다."""

from contextlib import contextmanager
from dataclasses import replace

import pytest

from ingest.run_execution import ExecutionState, RunExecution, RunExecutionError
from lake_io import LocalBackend, bronze_runs as bronze, run_budget
from lake_io.run_claims import RunClaimExistsError
from test_candidate_protection import DAY1, DAY2, LIMITS, SOURCE, backend, local_lock_doubles, stage
from test_candidate_protection import publish as publish_legacy


def claim(backend, run_id, reader=None):
    return RunExecution.claim(
        backend, run_id, SOURCE, code_version="test",
        read_current_active=reader or (lambda source: bronze._active_id(backend, source)),
    )


def publish(backend, execution, outputs, *, split_gate_passed=True, checks=None, ids=None):
    run_id, source = ids or (execution.run_id, execution.source_file_id)
    return bronze.publish_bronze_run(
        backend, run_id, source, outputs=outputs, conninfo="unused",
        checks=checks or bronze.BronzeChecks(sum(outputs.values()), True, True, True, True),
        execution=execution, split_gate_passed=split_gate_passed, **LIMITS,
    )


def activate(backend, run_id, keys=(DAY1,)):
    execution = claim(backend, run_id)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, run_id, keys))
        return publish(backend, execution, outputs)


@pytest.fixture
def replacements(monkeypatch):
    attempted = []
    original = bronze._Activation.replace

    def record(activation, temporary, pointer):
        attempted.append(pointer)
        original(activation, temporary, pointer)

    monkeypatch.setattr(bronze._Activation, "replace", record)
    return attempted


def test_other_lake_claim_cannot_publish_aborted_target_run(
    backend, tmp_path, local_lock_doubles, replacements, monkeypatch
):
    other_root = tmp_path / "other-lake"
    (other_root / "data").mkdir(parents=True)
    other = LocalBackend(other_root, policy=backend.policy)
    target_old = publish_legacy(backend, "target-old", stage(backend, "target-old", (DAY1,))).run
    other_old = publish_legacy(other, "other-old", stage(other, "other-old", (DAY1,))).run
    replacements.clear()

    target_execution = claim(backend, "same-run")
    with target_execution.running():
        outputs = target_execution.stage(lambda: stage(backend, "same-run", (DAY1,)))
        target_execution.abort()
    wrong_execution = claim(other, "same-run")

    calls = []

    def observe(name, operation):
        def recorded(*args, **kwargs):
            calls.append(name)
            return operation(*args, **kwargs)
        return recorded

    with monkeypatch.context() as patch:
        patch.setattr(backend, "_publish", observe("파티션 게시", backend._publish))
        patch.setattr(bronze, "_write_immutable", observe("manifest 기록", bronze._write_immutable))
        patch.setattr(bronze, "_enter_lock", observe("잠금", bronze._enter_lock))
        patch.setattr(run_budget, "check_run_budget", observe("자원 측정", run_budget.check_run_budget))
        with wrong_execution.running():
            with pytest.raises(RunExecutionError):
                publish(backend, wrong_execution, outputs)
            assert wrong_execution.state is ExecutionState.ABORTED
            with pytest.raises(RunExecutionError):
                publish(other, wrong_execution, {})

    assert target_execution.state is ExecutionState.ABORTED
    assert wrong_execution.state is ExecutionState.ABORTED
    assert calls == []
    assert replacements == []
    assert not local_lock_doubles
    for lake, old in ((backend, target_old), (other, other_old)):
        assert bronze.active_bronze_run(lake, SOURCE) == old
        assert bronze.read_bronze_run(lake, "same-run") is None


def test_same_data_root_accepts_another_backend_instance(backend, local_lock_doubles, replacements):
    peer = LocalBackend(backend.root, policy=backend.policy)
    execution = claim(backend, "same-root")
    with execution.running():
        outputs = execution.stage(lambda: stage(peer, "same-root", (DAY1,)))
        result = publish(peer, execution, outputs)

    assert result.state is bronze.ActivationState.CONFIRMED
    assert execution.state is ExecutionState.FINISHED
    assert bronze.active_bronze_run(backend, SOURCE) == result.run
    assert len(replacements) == 1


@pytest.mark.parametrize("boundary", ["partition", "manifest-read", "budget", "baseline"])
def test_changed_target_during_publication_aborts_before_replace(
    backend, tmp_path, local_lock_doubles, replacements, monkeypatch, boundary
):
    old = publish_legacy(backend, "old", stage(backend, "old", (DAY1,))).run
    replacements.clear()
    peer = LocalBackend(backend.root, policy=backend.policy)
    other_data = tmp_path / "other-data"
    other_data.mkdir()
    baseline_reads = 0
    manifest_verified = False
    moved = []
    publish_partition = peer._publish
    read_run = bronze.read_bronze_run
    check_budget = run_budget.check_run_budget

    def retarget(after):
        if boundary == after:
            peer.data = other_data

    def read_active(source):
        nonlocal baseline_reads
        active = bronze._active_id(backend, source)
        baseline_reads += 1
        if baseline_reads == 2:
            retarget("baseline")
        return active

    def move(*args, **kwargs):
        result = publish_partition(*args, **kwargs)
        moved.append(args[:2])
        retarget("partition")
        return result

    def read_manifest(lake, run_id):
        nonlocal manifest_verified
        result = read_run(lake, run_id)
        if lake is peer and run_id == "new":
            manifest_verified = True
            retarget("manifest-read")
        return result

    def measure(*args, **kwargs):
        result = check_budget(*args, **kwargs)
        if manifest_verified:
            retarget("budget")
        return result

    execution = claim(backend, "new", read_active)
    monkeypatch.setattr(peer, "_publish", move)
    monkeypatch.setattr(bronze, "read_bronze_run", read_manifest)
    monkeypatch.setattr(run_budget, "check_run_budget", measure)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "new"))
        with pytest.raises(RunExecutionError):
            publish(peer, execution, outputs)
        assert peer.data == other_data
        peer.data = backend.data
        with pytest.raises(RunExecutionError):
            publish(peer, execution, outputs)

    assert execution.state is ExecutionState.ABORTED
    assert replacements == []
    assert not local_lock_doubles
    assert bronze.active_bronze_run(backend, SOURCE) == old
    assert not list(other_data.iterdir())
    assert moved == ([DAY1] if boundary == "partition" else [DAY1, DAY2])
    assert (read_run(backend, "new") is None) == (boundary == "partition")


def test_target_guard_failure_preserves_lock_cleanup_diagnostics(
    backend, local_lock_doubles, replacements, monkeypatch
):
    old = activate(backend, "old").run
    replacements.clear()
    execution = claim(backend, "guard-cleanup")
    claim_path = backend.data / "_manifests" / "_claims" / "guard-cleanup.json"
    active_dir = backend.data / "_manifests" / "_bronze_active"
    connect = bronze.PartitionLock.connect
    read_run = bronze.read_bronze_run
    require_backend = RunExecution.require_backend
    cleanup_errors = {
        DAY1: PermissionError("파티션 정리 원문"),
        bronze.BRONZE_SPLIT_LOCK: OSError("전역 정리 원문"),
    }
    released = []
    guard_errors = []

    @contextmanager
    def release(cls, conninfo, *key):
        with connect(conninfo, *key) as lock:
            yield lock
        released.append(key)
        if key in cleanup_errors:
            raise cleanup_errors[key]

    def read_and_remove_claim(lake, run_id):
        run = read_run(lake, run_id)
        if run_id == "guard-cleanup":
            claim_path.unlink()
        return run

    def observe_guard(execution, lake):
        try:
            require_backend(execution, lake)
        except RunExecutionError as error:
            guard_errors.append(error)
            raise

    monkeypatch.setattr(bronze.PartitionLock, "connect", classmethod(release))
    monkeypatch.setattr(bronze, "read_bronze_run", read_and_remove_claim)
    monkeypatch.setattr(RunExecution, "require_backend", observe_guard)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "guard-cleanup"))
        with pytest.raises(RunExecutionError) as caught:
            publish(backend, execution, outputs)
        assert guard_errors == [caught.value]
        assert caught.value.__cause__ is None
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            publish(backend, execution, outputs)

    assert released == [DAY2, DAY1, bronze.BRONZE_SPLIT_LOCK]
    assert not local_lock_doubles
    assert not list(active_dir.glob(".*.tmp"))
    assert replacements == []
    assert bronze.active_bronze_run(backend, SOURCE) == old
    notes = getattr(caught.value, "__notes__", ())
    assert len(notes) == 2
    for note, error in zip(notes, cleanup_errors.values(), strict=True):
        assert type(error).__name__ in note
        assert str(error) not in note


@pytest.mark.parametrize("keys", [(DAY2, DAY1), ()], ids=["two-partitions", "empty"])
def test_claimed_publication_replaces_unchanged_baseline(
    backend, local_lock_doubles, monkeypatch, keys
):
    prior = activate(backend, "old")
    execution = claim(backend, "new")
    metadata = backend.data / "_manifests"
    original = bronze._Activation.replace
    lock_observations = []

    def observe(activation, temporary, pointer):
        lock_observations.append(tuple(local_lock_doubles))
        assert bronze._active_id(backend, SOURCE) == prior.run.run_id
        assert bronze.read_bronze_run(backend, "new") is not None
        original(activation, temporary, pointer)

    monkeypatch.setattr(bronze._Activation, "replace", observe)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "new", keys))
        result = publish(backend, execution, outputs)
    assert execution.state is ExecutionState.FINISHED
    assert result.state is bronze.ActivationState.CONFIRMED
    assert result.diagnostics == ()
    assert bronze.read_bronze_run(backend, "new") == result.run
    assert lock_observations == [(bronze.BRONZE_SPLIT_LOCK, *sorted(keys))]
    assert not local_lock_doubles
    assert (metadata / "_claims" / "new.json").is_file()
    assert not (metadata / "_bronze_run_ids").exists()
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snapshot:
        assert snapshot.run == result.run
        assert [(item.dataset, item.partition) for item in snapshot.run.outputs] == sorted(keys)
        assert [paths[0].read_bytes() for paths in snapshot.files] == [b"data"] * len(keys)


@pytest.mark.parametrize("failed", [
    "claim", "crc_ok", "csv_structure_ok", "header_ok", "event_ids_unique", "source_records",
    "split", "partition", "manifest-missing", "manifest-mismatch", "manifest-read",
    "locks", "budget", "lock-loss-during-budget", "baseline-read",
])
def test_failed_activation_condition_never_replaces(
    backend, local_lock_doubles, replacements, monkeypatch, failed
):
    old = activate(backend, "old").run
    replacements.clear()
    error = OSError(failed)
    lost = False
    baseline_reads = 0

    def read_active(source):
        nonlocal baseline_reads
        baseline_reads += 1
        if failed == "baseline-read" and baseline_reads == 2:
            raise error
        return bronze._active_id(backend, source)

    execution = claim(backend, "new", read_active)
    claim_path = backend.data / "_manifests" / "_claims" / "new.json"
    move, read_run = backend._publish, bronze.read_bronze_run
    verify_lock, check_budget = backend._require_lock, run_budget.check_run_budget

    def publish_partition(dataset, partition, *args, **kwargs):
        if failed == "partition" and (dataset, partition) == DAY2:
            raise error
        return move(dataset, partition, *args, **kwargs)

    def reread(backend, run_id):
        nonlocal lost
        run = read_run(backend, run_id)
        if run_id == "new" and run is not None:
            if failed == "manifest-missing":
                return None
            if failed == "manifest-mismatch":
                return replace(run, outputs=tuple(reversed(run.outputs)))
            if failed == "manifest-read":
                raise error
            if failed == "claim":
                claim_path.unlink()
            lost = failed == "locks"
        return run

    def require_lock(lock, *key):
        if lost and key == DAY1:
            raise error
        verify_lock(lock, *key)

    budget_calls = 0

    def check(*args, **kwargs):
        nonlocal budget_calls, lost
        budget_calls += 1
        if budget_calls == 4:
            if failed == "budget":
                kwargs["max_output_bytes"] = 7
            lost = failed == "lock-loss-during-budget"
        return check_budget(*args, **kwargs)

    checks = bronze.BronzeChecks(2, True, True, True, True)
    if failed in {"crc_ok", "csv_structure_ok", "header_ok", "event_ids_unique"}:
        checks = replace(checks, **{failed: False})
    if failed == "source_records":
        checks = replace(checks, source_records=3)

    monkeypatch.setattr(backend, "_publish", publish_partition)
    monkeypatch.setattr(bronze, "read_bronze_run", reread)
    monkeypatch.setattr(backend, "_require_lock", require_lock)
    monkeypatch.setattr(run_budget, "check_run_budget", check)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "new"))
        expected_error = RunExecutionError if failed == "claim" else bronze.BronzePublishError
        with pytest.raises(expected_error) as caught:
            publish(backend, execution, outputs, checks=checks, split_gate_passed=failed != "split")
        if failed != "claim":
            assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert execution.state is ExecutionState.ABORTED
        if failed in {"partition", "manifest-read", "locks", "lock-loss-during-budget", "baseline-read"}:
            assert caught.value.__cause__ is error
        if failed == "budget":
            assert "출력량" in str(caught.value.__cause__)
        if failed in {"budget", "lock-loss-during-budget"}:
            assert budget_calls == 4
    assert replacements == []
    assert not local_lock_doubles
    assert bronze.active_bronze_run(backend, SOURCE) == old
    if failed == "partition":
        with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snapshot:
            assert snapshot.run == old
            assert snapshot.files[0][0].read_bytes() == b"data"


def test_claimed_publication_requires_an_explicit_split_gate(backend, local_lock_doubles, replacements):
    execution = claim(backend, "new")
    with execution.running():
        with pytest.raises(bronze.BronzePublishError) as caught:
            bronze.publish_bronze_run(
                backend, "new", SOURCE, outputs={}, checks=bronze.BronzeChecks(0, True, True, True, True),
                conninfo="unused", execution=execution, **LIMITS,
            )
    assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert execution.state is ExecutionState.ABORTED
    assert replacements == []
    assert bronze.active_bronze_run(backend, SOURCE) is None


def test_changed_baseline_aborts_and_preserves_current_snapshot(backend, local_lock_doubles, replacements):
    activate(backend, "old")
    execution = claim(backend, "stale")
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "stale"))
        current = activate(backend, "current").run
        replacements.clear()
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish(backend, execution, outputs)
        assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert "기준값" in str(caught.value.__cause__)
        assert execution.state is ExecutionState.ABORTED
    assert replacements == []
    assert bronze.active_bronze_run(backend, SOURCE) == current
    assert bronze.read_bronze_run(backend, "stale") is not None


def test_activation_before_baseline_read_is_accepted(backend, local_lock_doubles, replacements):
    observed = []

    def reader(source):
        if not observed:
            # 첫 기준값 조회를 시작할 때 이미 예약 파일이 영속 설치되어 있다.
            assert (backend.data / "_manifests" / "_claims" / "new.json").is_file()
            activate(backend, "before-baseline")
        observed.append(bronze._active_id(backend, source))
        return observed[-1]

    execution = claim(backend, "new", reader)
    with execution.running():
        result = publish(backend, execution, {})
    assert observed == ["before-baseline", "before-baseline"]
    assert result.run == bronze.active_bronze_run(backend, SOURCE)
    assert execution.state is ExecutionState.FINISHED
    assert len(replacements) == 2


@pytest.mark.parametrize("boundary", ["next-move", "manifest"])
def test_each_write_rechecks_claim(backend, local_lock_doubles, replacements, monkeypatch, boundary):
    execution = claim(backend, "new")
    claim_path = backend.data / "_manifests" / "_claims" / "new.json"
    original = backend._publish
    moved = []

    def move(*args, **kwargs):
        result = original(*args, **kwargs)
        moved.append(args[:2])
        if boundary == "next-move" or args[:2] == DAY2:
            claim_path.unlink()
        return result

    monkeypatch.setattr(backend, "_publish", move)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "new"))
        with pytest.raises(RunExecutionError):
            publish(backend, execution, outputs)
    assert moved == ([DAY1] if boundary == "next-move" else [DAY1, DAY2])
    assert bronze.read_bronze_run(backend, "new") is None
    assert execution.state is ExecutionState.ABORTED
    assert replacements == []


def test_caught_move_error_revokes_reuse(backend, local_lock_doubles, replacements, monkeypatch):
    old = activate(backend, "old").run
    replacements.clear()
    execution = claim(backend, "new")
    error = OSError("게시 중단")

    def fail(*args, **kwargs):
        raise error

    with execution.running():
        outputs = execution.stage(lambda: stage(backend, "new"))
        with monkeypatch.context() as patch:
            patch.setattr(backend, "_publish", fail)
            with pytest.raises(bronze.BronzePublishError) as caught:
                publish(backend, execution, outputs)
        assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
        assert caught.value.__cause__ is error
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            publish(backend, execution, outputs)
        with pytest.raises(RunExecutionError):
            execution.attempt_activation(
                lambda: pytest.fail("중단된 실행은 교체할 수 없음"),
                input_validated=True, split_gate_passed=True, partitions_published=True,
                manifest_verified=True, verify_locks=lambda: True, verify_budget=lambda: True,
            )
    with pytest.raises(RunClaimExistsError):
        claim(backend, "new")
    assert replacements == []
    assert bronze.active_bronze_run(backend, SOURCE) == old


@pytest.mark.parametrize("failure", [
    "run-id", "source-id", "existing-manifest", "manifest-sync", "manifest-cleanup",
])
def test_identity_and_immutable_manifest_fail_closed(
    backend, local_lock_doubles, replacements, monkeypatch, failure
):
    execution = claim(backend, "new")
    error = OSError("manifest 임시 파일 정리 실패")
    ids = None
    if failure == "run-id":
        ids = ("other", SOURCE)
    elif failure == "source-id":
        ids = ("new", "b" * 64)
    elif failure == "existing-manifest":
        # 예약 뒤 나타난 기존 manifest도 덮어쓰거나 활성화할 수 없다.
        path = backend.data / "_manifests" / "_bronze_runs" / "new.json"
        path.parent.mkdir()
        path.write_text("{}", encoding="utf-8")
    elif failure == "manifest-sync":
        original_sync = bronze._fsync_dir

        def sync(path):
            if path.name == "_bronze_runs":
                raise error
            original_sync(path)

        monkeypatch.setattr(bronze, "_fsync_dir", sync)
    else:
        original = bronze._write_immutable

        def write(path, value, diagnostics):
            original(path, value, diagnostics)
            if path.parent.name == "_bronze_runs":
                diagnostics.append(error)

        monkeypatch.setattr(bronze, "_write_immutable", write)
    with execution.running():
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish(backend, execution, {}, ids=ids)
    assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert execution.state is ExecutionState.ABORTED
    assert replacements == []
    assert bronze.active_bronze_run(backend, SOURCE) is None
    if failure == "existing-manifest":
        assert path.read_text(encoding="utf-8") == "{}"
    if failure == "manifest-cleanup":
        assert caught.value.diagnostics == (error,)
    if failure == "manifest-sync":
        assert caught.value.__cause__ is error
        assert bronze.read_bronze_run(backend, "new") is not None


@pytest.mark.parametrize("failure, expected", [
    ("replace-other", bronze.ActivationState.UNKNOWN),
    ("replace-reread", bronze.ActivationState.UNKNOWN),
    ("replace-response", bronze.ActivationState.CONFIRMED),
    ("pointer-sync", bronze.ActivationState.CONFIRMED),
    ("lock-release", bronze.ActivationState.CONFIRMED),
])
def test_activation_result_and_diagnostics_revoke_authority(
    backend, local_lock_doubles, monkeypatch, failure, expected
):
    old = activate(backend, "old").run
    execution = claim(backend, "new")
    error = OSError(failure)
    attempted = []
    replace_path, read_active, sync = bronze.os.replace, bronze._active_id, bronze._fsync_dir
    connect = bronze.PartitionLock.connect

    def replace_pointer(src, dst):
        if dst.parent.name != "_bronze_active":
            return replace_path(src, dst)
        attempted.append(dst)
        if failure in {"replace-other", "replace-reread"}:
            raise error
        replace_path(src, dst)
        if failure == "replace-response":
            raise error

    def read(backend, source):
        if attempted and failure == "replace-reread":
            raise PermissionError("활성 포인터 재조회 실패")
        return read_active(backend, source)

    def fsync(path):
        if attempted and path.name == "_bronze_active" and failure == "pointer-sync":
            raise error
        sync(path)

    @contextmanager
    def release(cls, conninfo, *key):
        with connect(conninfo, *key) as lock:
            yield lock
        if key == DAY1 and failure == "lock-release":
            raise error

    with monkeypatch.context() as patch:
        patch.setattr(bronze.os, "replace", replace_pointer)
        patch.setattr(bronze, "_active_id", read)
        patch.setattr(bronze, "_fsync_dir", fsync)
        patch.setattr(bronze.PartitionLock, "connect", classmethod(release))
        with execution.running():
            outputs = execution.stage(lambda: stage(backend, "new", (DAY1,)))
            if expected is bronze.ActivationState.CONFIRMED:
                result = publish(backend, execution, outputs)
                assert result.state is expected
                assert result.diagnostics == (error,)
            else:
                with pytest.raises(bronze.BronzePublishError) as caught:
                    publish(backend, execution, outputs)
                assert caught.value.state is expected
                assert caught.value.__cause__ is error
                diagnostic, = caught.value.diagnostics
                if failure == "replace-reread":
                    assert isinstance(diagnostic, PermissionError)
                else:
                    assert "old" in str(diagnostic)
            assert execution.state is ExecutionState.ABORTED
            with pytest.raises(RunExecutionError):
                publish(backend, execution, outputs)
    assert len(attempted) == 1
    assert not local_lock_doubles
    assert bronze.read_bronze_run(backend, "new") is not None
    if expected is bronze.ActivationState.CONFIRMED:
        assert bronze.active_bronze_run(backend, SOURCE) == result.run
    else:
        assert bronze.active_bronze_run(backend, SOURCE) == old


def test_false_split_gate_prevents_any_publication(backend, local_lock_doubles, monkeypatch):
    """이미 거짓인 분할 게이트는 포인터 교체뿐 아니라 첫 게시 전 거부한다."""
    execution = claim(backend, "gate-denied")
    original = backend._publish
    moves = []

    def observe(*args, **kwargs):
        moves.append(args[:2])
        return original(*args, **kwargs)

    monkeypatch.setattr(backend, "_publish", observe)
    with execution.running():
        outputs = execution.stage(lambda: stage(backend, execution.run_id))
        with pytest.raises(bronze.BronzePublishError) as caught:
            publish(backend, execution, outputs, split_gate_passed=False)
    assert caught.value.state is bronze.ActivationState.NOT_ACTIVATED
    assert execution.state is ExecutionState.ABORTED
    assert moves == [], "분할 게이트가 거짓이면 어떤 파티션도 게시하면 안 됨"
    assert bronze.read_bronze_run(backend, execution.run_id) is None

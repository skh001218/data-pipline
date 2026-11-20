"""run 실행 자격과 활성화 직전 조건을 독립 콜백으로 검증한다."""

import copy
import json
import os
import pickle
import select
import shutil
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from ingest.run_execution import ExecutionState, RunExecution, RunExecutionError
from lake_io import DatasetPolicy, LocalBackend, ManifestError
from lake_io.run_claims import RunClaimExistsError


SOURCE = "a" * 64


@pytest.fixture
def backend(tmp_path):
    warehouse = tmp_path / "task-a-run-execution"
    (warehouse / "data").mkdir(parents=True)
    return LocalBackend(warehouse, policy=DatasetPolicy("real"))


def claim_path(backend):
    return backend.data / "_manifests" / "_claims" / "oct-run.json"


def start(backend, reader=lambda _: None):
    return RunExecution.claim(backend, "oct-run", SOURCE, code_version="snapshot", read_current_active=reader)


def attempt(execution, replace, **overrides):
    predicates = dict(
        input_validated=True, split_gate_passed=True, partitions_published=True, manifest_verified=True,
        verify_locks=lambda: True, verify_budget=lambda: True,
    )
    return execution.attempt_activation(replace, **{**predicates, **overrides})


def test_require_backend_rejects_another_lake_with_copied_claim(backend, tmp_path):
    execution = start(backend)
    other = LocalBackend(tmp_path / "other-lake", policy=backend.policy)
    shutil.copytree(backend.data, other.data)
    replacements = []

    with execution.running():
        with pytest.raises(RunExecutionError):
            execution.require_backend(other)
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            execution.require_backend(backend)
        with pytest.raises(RunExecutionError):
            attempt(execution, lambda: replacements.append(True))
    assert execution.state is ExecutionState.ABORTED
    assert not replacements


def test_require_backend_accepts_independent_instance_for_same_data_root(backend):
    execution = start(backend)
    same_lake = LocalBackend(backend.root, policy=backend.policy)
    with execution.running():
        assert execution.require_backend(same_lake) is None
        assert attempt(execution, lambda: "confirmed") == "confirmed"
    assert execution.state is ExecutionState.FINISHED


def test_require_backend_checks_same_backend_inside_replace_callback(backend):
    execution = start(backend)
    replacements = []

    def replace():
        assert execution.state is ExecutionState.ACTIVATION_ATTEMPTED
        assert execution.require_backend(backend) is None
        assert execution.state is ExecutionState.ACTIVATION_ATTEMPTED
        replacements.append(True)

    with execution.running():
        attempt(execution, replace)
    assert execution.state is ExecutionState.FINISHED
    with pytest.raises(RunExecutionError):
        execution.require_backend(backend)
    assert execution.state is ExecutionState.FINISHED
    assert replacements == [True]


def test_require_backend_rejects_other_backend_inside_replace_callback(backend, tmp_path):
    execution = start(backend)
    other = LocalBackend(tmp_path / "other-lake", policy=backend.policy)
    shutil.copytree(backend.data, other.data)
    checks = []
    replacements = []

    def replace():
        execution.require_backend(backend)
        checks.append("same")
        execution.require_backend(other)
        replacements.append("other")

    with execution.running():
        with pytest.raises(RunExecutionError):
            attempt(execution, replace)
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            execution.require_backend(backend)
        with pytest.raises(RunExecutionError):
            attempt(execution, lambda: replacements.append("original"))
    assert execution.state is ExecutionState.ABORTED
    assert checks == ["same"]
    assert not replacements


@pytest.mark.parametrize("entry", ["stage", "publish", "activation"])
def test_require_backend_inside_replace_callback_does_not_allow_new_write(backend, entry):
    execution = start(backend)
    writes = []

    def replace():
        execution.require_backend(backend)
        assert execution.state is ExecutionState.ACTIVATION_ATTEMPTED
        with pytest.raises(RunExecutionError):
            if entry == "activation":
                attempt(execution, lambda: writes.append("replace"))
            else:
                getattr(execution, entry)(lambda: writes.append(entry))
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            execution.require_backend(backend)

    with execution.running():
        attempt(execution, replace)
    assert execution.state is ExecutionState.ABORTED
    assert not writes


def test_require_backend_checks_running_state_and_current_claim(backend):
    execution = start(backend)
    with pytest.raises(RunExecutionError):
        execution.require_backend(backend)
    assert execution.state is ExecutionState.ABORTED

    execution = RunExecution.claim(
        backend, "another-run", SOURCE, code_version="snapshot", read_current_active=lambda _: None,
    )
    with execution.running():
        claim_path(backend).with_name("another-run.json").unlink()
        with pytest.raises(RunExecutionError):
            execution.require_backend(backend)
        assert execution.state is ExecutionState.ABORTED


def replace_data_root(backend):
    """예약 파일을 복사한 새 디렉터리를 같은 경로에 둔다."""
    original = backend.data.rename(backend.data.with_name("original-data"))
    shutil.copytree(original, backend.data)


def test_replaced_data_root_during_baseline_denies_execution(backend):
    def read_active(_):
        replace_data_root(backend)
        return None

    with pytest.raises(RunExecutionError):
        start(backend, read_active)
    with pytest.raises(RunClaimExistsError):
        start(backend)


def test_same_inode_at_different_data_path_revokes_execution(backend):
    execution = start(backend)
    with execution.running():
        backend.data = backend.data.rename(backend.data.with_name("moved-data"))
        with pytest.raises(RunExecutionError):
            execution.require_backend(backend)
    assert execution.state is ExecutionState.ABORTED


def test_require_backend_also_checks_the_claim_backend_current_root(backend):
    execution = start(backend)
    same_lake = LocalBackend(backend.root, policy=backend.policy)
    with execution.running():
        backend.data = backend.data.with_name("other-data")
        shutil.copytree(same_lake.data, backend.data)
        with pytest.raises(RunExecutionError):
            execution.require_backend(same_lake)
    assert execution.state is ExecutionState.ABORTED


@pytest.mark.parametrize("boundary", ["running", "stage", "publish", "activation"])
def test_replaced_data_root_blocks_entry_before_callback(backend, boundary):
    execution = start(backend)
    calls = []
    if boundary == "running":
        replace_data_root(backend)
        with pytest.raises(RunExecutionError), execution.running():
            calls.append("running")
    else:
        with execution.running():
            replace_data_root(backend)
            with pytest.raises(RunExecutionError):
                if boundary == "activation":
                    attempt(execution, lambda: calls.append("replace"))
                else:
                    getattr(execution, boundary)(lambda: calls.append(boundary))
    assert execution.state is ExecutionState.ABORTED
    assert not calls


@pytest.mark.parametrize("entry", ["stage", "publish"])
def test_replaced_data_root_during_work_revokes_execution(backend, entry):
    execution = start(backend)
    replacements = []
    with execution.running():
        with pytest.raises(RunExecutionError):
            getattr(execution, entry)(lambda: replace_data_root(backend))
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            attempt(execution, lambda: replacements.append(True))
    assert not replacements


@pytest.mark.parametrize("boundary", ["verify_locks", "verify_budget", "active_read", "final_claim"])
def test_replaced_data_root_during_activation_verification_prevents_replace(backend, boundary, monkeypatch):
    from ingest import run_execution

    calls = []
    reads = 0
    verifications = 0
    verify_claim = run_execution.verify_run_claim

    def read_active(_):
        nonlocal reads
        reads += 1
        if boundary == "active_read" and reads == 2:
            replace_data_root(backend)
        return None

    def verify_claim_before_replace(*args):
        nonlocal verifications
        verify_claim(*args)
        verifications += 1
        if verifications == 2:
            replace_data_root(backend)

    def verify(boundary_name):
        calls.append(boundary_name)
        if boundary == boundary_name:
            replace_data_root(backend)
        return True

    execution = start(backend, read_active)
    with execution.running(), pytest.raises(RunExecutionError):
        if boundary == "final_claim":
            monkeypatch.setattr(run_execution, "verify_run_claim", verify_claim_before_replace)
        attempt(execution, lambda: calls.append("replace"),
                verify_locks=lambda: verify("verify_locks"), verify_budget=lambda: verify("verify_budget"))
    assert execution.state is ExecutionState.ABORTED
    assert calls == (["verify_locks"] if boundary == "verify_locks" else ["verify_locks", "verify_budget"])
    assert reads == (1 if boundary in {"verify_locks", "verify_budget"} else 2)


def test_data_identity_lookup_error_is_sanitized_and_revokes_execution(backend, monkeypatch):
    execution = start(backend)
    resolve = Path.resolve
    diagnostic = "내부 경로 조회 오류"

    def fail_data_path(path, *args, **kwargs):
        if path == backend.data:
            raise ValueError(diagnostic)
        return resolve(path, *args, **kwargs)

    with execution.running():
        monkeypatch.setattr(Path, "resolve", fail_data_path)
        with pytest.raises(RunExecutionError) as failure:
            execution.require_backend(backend)
        if diagnostic in str(failure.value) or not failure.value.__suppress_context__:
            pytest.fail("내부 오류가 진단에 노출됨", pytrace=False)
    assert execution.state is ExecutionState.ABORTED


def test_happy_path_reads_baseline_after_claim_before_input(backend):
    calls = []
    active = "previous"

    def read_active(source):
        assert source == SOURCE
        assert claim_path(backend).is_file()
        calls.append("read")
        return active

    execution = start(backend, read_active)
    assert (execution.run_id, execution.source_file_id) == ("oct-run", SOURCE)
    assert execution.state is ExecutionState.CLAIMED
    assert calls == ["read"]
    with execution.running():
        assert execution.state is ExecutionState.RUNNING
        assert execution.stage(lambda: calls.append("stage") or 1) == 1

        def publish():
            calls.append("publish")

            def replace():
                nonlocal active
                assert execution.state is ExecutionState.ACTIVATION_ATTEMPTED
                calls.append("replace")
                active = execution.run_id
                return 2

            return attempt(execution, replace)

        assert execution.publish(publish) == 2
        assert execution.state is ExecutionState.ACTIVATION_ATTEMPTED
    assert execution.state is ExecutionState.FINISHED
    assert calls == ["read", "stage", "publish", "read", "replace"]
    with pytest.raises(RunExecutionError):
        with execution.running():
            pytest.fail("완료 실행을 재개함")
    assert execution.state is ExecutionState.FINISHED


def test_baseline_failure_leaves_claim_without_authority(backend):
    def fail_read(_):
        assert claim_path(backend).is_file()
        raise OSError("활성 포인터 읽기 실패")

    with pytest.raises(OSError, match="활성 포인터"):
        start(backend, fail_read)
    with pytest.raises(RunClaimExistsError):
        start(backend, lambda _: pytest.fail("재사용 실행의 기준값을 읽음"))
    assert not (backend.data / "_staging").exists()


@pytest.mark.parametrize("entry", ["stage", "publish", "activation"])
def test_no_writes_without_running_authority(backend, entry):
    execution = start(backend)
    calls = []
    with pytest.raises(RunExecutionError):
        if entry == "activation":
            attempt(execution, lambda: calls.append("replace"))
        else:
            getattr(execution, entry)(lambda: calls.append(entry))
    assert execution.state is ExecutionState.ABORTED
    assert not calls


@pytest.mark.parametrize("entry", ["stage", "publish"])
def test_caught_work_error_aborts_and_blocks_all_follow_on_writes(backend, entry):
    execution = start(backend)
    calls = []

    def fail():
        raise OSError("실패 주입")

    with execution.running():
        with pytest.raises(OSError):
            getattr(execution, entry)(fail)
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            execution.stage(lambda: calls.append("stage"))
        with pytest.raises(RunExecutionError):
            execution.publish(lambda: calls.append("publish"))
        with pytest.raises(RunExecutionError):
            attempt(execution, lambda: calls.append("replace"))
    assert execution.state is ExecutionState.ABORTED
    assert not calls


@pytest.mark.parametrize(
    "predicate", [
        "input_validated", "split_gate_passed", "partitions_published", "manifest_verified",
        "verify_locks", "verify_budget",
    ],
)
def test_false_pre_activation_condition_prevents_replacement(backend, predicate):
    execution = start(backend)
    calls = []
    value = (lambda: False) if predicate.startswith("verify_") else False
    with execution.running(), pytest.raises(RunExecutionError):
        attempt(execution, lambda: calls.append("replace"), **{predicate: value})
    assert execution.state is ExecutionState.ABORTED
    assert not calls


@pytest.mark.parametrize("field", ["run_id", "source_file_id", "claim_token", "missing", "malformed"])
def test_claim_reread_failure_denies_activation_without_exposing_token(backend, field):
    execution = start(backend)
    path = claim_path(backend)
    calls = []
    with execution.running():
        raw = json.loads(path.read_bytes())
        token = raw["claim_token"]
        if field == "missing":
            path.unlink()
        elif field == "malformed":
            path.write_text("[]")
        else:
            raw[field] = {"run_id": "other", "source_file_id": "b" * 64, "claim_token": "0" * 32}[field]
            path.write_text(json.dumps(raw))
        with pytest.raises(ManifestError) as failure:
            attempt(execution, lambda: calls.append("replace"))
        if token in repr(failure.value) or token in repr(execution):
            pytest.fail("토큰이 진단에 노출됨", pytrace=False)
    assert execution.state is ExecutionState.ABORTED
    assert not calls


def test_baseline_is_never_refreshed_after_other_run_activates(backend):
    current = "first"
    reads = []
    calls = []

    def read_active(_):
        reads.append(current)
        return current

    execution = start(backend, read_active)
    with execution.running():
        execution.stage(lambda: None)
        current = "second"
        with pytest.raises(RunExecutionError, match="기준값"):
            attempt(execution, lambda: calls.append("replace"))
        current = "first"
        with pytest.raises(RunExecutionError):
            attempt(execution, lambda: calls.append("replace"))
    assert reads == ["first", "second"]
    assert execution.state is ExecutionState.ABORTED
    assert not calls


@pytest.mark.parametrize("signal", ["abort", "interruption", "early_exit", "failed_replace", "repeat_replace"])
def test_observed_failure_or_interruption_revokes_authority(backend, signal):
    execution = start(backend)
    calls = []

    def fail_replace():
        calls.append("replace")
        raise OSError("교체 시도 오류")

    with execution.running():
        if signal == "abort":
            execution.abort()
        elif signal == "interruption":
            with pytest.raises(KeyboardInterrupt):
                execution.stage(lambda: (_ for _ in ()).throw(KeyboardInterrupt()))
        elif signal == "failed_replace":
            with pytest.raises(OSError):
                attempt(execution, fail_replace)
        elif signal == "repeat_replace":
            attempt(execution, lambda: calls.append("replace"))
            with pytest.raises(RunExecutionError):
                attempt(execution, lambda: calls.append("duplicate"))
    assert execution.state is ExecutionState.ABORTED
    with pytest.raises(RunExecutionError):
        execution.publish(lambda: calls.append("publish"))
    assert calls == (["replace"] if signal in {"failed_replace", "repeat_replace"} else [])


def test_no_constructor_copy_serialization_or_disk_restoration(backend):
    execution = start(backend)
    for operation in (RunExecution, lambda: copy.copy(execution),
                      lambda: copy.deepcopy(execution), lambda: pickle.dumps(execution)):
        with pytest.raises(TypeError):
            operation()
    with pytest.raises(RunClaimExistsError):
        start(LocalBackend(backend.root, policy=backend.policy))
    assert execution.state is ExecutionState.CLAIMED


def test_claim_is_checked_again_after_activation_verifiers(backend):
    execution = start(backend)
    calls = []

    def verify_budget():
        claim_path(backend).unlink()
        return True

    with execution.running(), pytest.raises(ManifestError):
        attempt(execution, lambda: calls.append("replace"), verify_budget=verify_budget)
    assert execution.state is ExecutionState.ABORTED
    assert not calls


@pytest.mark.parametrize("entry", ["stage", "publish"])
def test_disappeared_claim_blocks_staging_and_publication_entry(backend, entry):
    execution = start(backend)
    calls = []
    with execution.running():
        claim_path(backend).unlink()
        with pytest.raises(ManifestError):
            getattr(execution, entry)(lambda: calls.append(entry))
    assert execution.state is ExecutionState.ABORTED
    assert not calls


def test_baseline_uses_value_found_at_first_read_after_durable_claim(backend, monkeypatch):
    from lake_io import run_claims

    active = None
    actual_fsync_dir = run_claims._fsync_dir
    target = claim_path(backend)

    def fsync_dir(directory):
        nonlocal active
        actual_fsync_dir(directory)
        if directory == target.parent:
            active = "run-activated-before-baseline"

    monkeypatch.setattr(run_claims, "_fsync_dir", fsync_dir)
    execution = start(backend, lambda _: active)
    with execution.running():
        assert attempt(execution, lambda: "confirmed") == "confirmed"
    assert execution.state is ExecutionState.FINISHED


def _fork_case_in_fresh_interpreter(request, backend):
    """DuckDB 등의 기존 스레드를 상속하지 않는 새 인터프리터에서 fork를 검증한다."""
    marker = "DEV_RUN_EXECUTION_FORK_CASE"
    if os.environ.get(marker) == request.node.nodeid:
        return False
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, marker: request.node.nodeid,
           "PYTHONPATH": str(root / "src"), "PYTHONDONTWRITEBYTECODE": "1",
           "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-c", str(root / "pyproject.toml"),
         "-p", "no:cacheprovider", "-W", "error::DeprecationWarning",
         "--basetemp", str(backend.root.parent / "fork-subprocess"),
         request.node.nodeid, "-q", "--tb=short"],
        cwd=root, env=env, capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return True


def _receive_child(pid, descriptor):
    """파이프 준비 신호와 제한 시간으로 자식을 회수하며 sleep 추정은 쓰지 않는다."""
    waited = False
    try:
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready, "fork 자식 결과 시간 초과"
        payload = os.read(descriptor, 65536)
        _, status = os.waitpid(pid, 0)
        waited = True
        assert os.waitstatus_to_exitcode(status) == 0
        return json.loads(payload)
    finally:
        os.close(descriptor)
        if not waited:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork 필요")
@pytest.mark.parametrize("entry", ["stage", "publish", "activation", "require_backend"])
def test_fork_child_cannot_write_after_creator_aborts(backend, entry, request):
    if _fork_case_in_fresh_interpreter(request, backend):
        return
    execution = start(backend)
    release_r, release_w = os.pipe()
    result_r, result_w = os.pipe()
    with execution.running():
        pid = os.fork()
        if pid == 0:
            os.close(release_w)
            os.close(result_r)
            calls = []
            error = None
            try:
                if not select.select([release_r], [], [], 10)[0]:
                    raise TimeoutError("부모 신호 시간 초과")
                os.read(release_r, 1)
                if entry == "activation":
                    attempt(execution, lambda: calls.append("replace"))
                elif entry == "require_backend":
                    execution.require_backend(backend)
                    calls.append("require_backend")
                else:
                    getattr(execution, entry)(lambda: calls.append(entry))
            except BaseException as failure:
                error = type(failure).__name__
            finally:
                # 토큰·예약 내용·예외 원문은 자식 결과에 포함하지 않는다.
                value = {"calls": calls, "error": error, "state": str(execution.state)}
                os.write(result_w, json.dumps(value).encode())
                os.close(result_w)
                os.close(release_r)
                os._exit(0)
        os.close(release_r)
        os.close(result_w)
        execution.abort()
        os.write(release_w, b"1")
        os.close(release_w)
        result = _receive_child(pid, result_r)
    assert execution.state is ExecutionState.ABORTED
    assert result == {"calls": [], "error": "RunExecutionError", "state": "aborted"}


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork 필요")
@pytest.mark.parametrize("boundary", [
    "claim", "baseline", "before_running", "running_verify", "stage_verify",
    "verify_locks", "verify_budget", "active_read", "final_claim_verify",
])
def test_fork_continuation_at_boundary_has_no_callback_authority(backend, monkeypatch, boundary, request):
    if _fork_case_in_fresh_interpreter(request, backend):
        return
    import ingest.run_execution as runtime

    creator = os.getpid()
    result_r, result_w = os.pipe()
    child_pid = None
    forked = False
    calls = []
    execution = None
    phase = "claim"
    activation_verifications = 0
    original_claim = runtime.create_run_claim
    original_verify = runtime.verify_run_claim

    def fork_here():
        nonlocal child_pid, forked
        if forked:
            return
        forked = True
        pid = os.fork()
        if pid == 0:
            os.close(result_r)
            calls.clear()  # fork 이전 부모의 관측값은 자식 쓰기로 세지 않는다.
        else:
            child_pid = pid
            os.close(result_w)

    def create(*args, **kwargs):
        value = original_claim(*args, **kwargs)
        if boundary == "claim":
            fork_here()
        return value

    def verify(*args, **kwargs):
        nonlocal activation_verifications
        value = original_verify(*args, **kwargs)
        if phase == "final_claim":
            activation_verifications += 1
        if ((boundary == "running_verify" and phase == "running")
                or (boundary == "stage_verify" and phase == "stage")
                or (boundary == "final_claim_verify" and phase == "final_claim"
                    and activation_verifications == 2)):
            fork_here()
        return value

    def read_active(_):
        if ((boundary == "baseline" and phase == "claim")
                or (boundary == "active_read" and phase == "activation")):
            fork_here()
        calls.append("active_read")
        return None

    def verify_locks():
        if boundary == "verify_locks":
            fork_here()
        return True

    def verify_budget():
        if boundary == "verify_budget":
            fork_here()
        return True

    monkeypatch.setattr(runtime, "create_run_claim", create)
    monkeypatch.setattr(runtime, "verify_run_claim", verify)
    error = None
    try:
        execution = start(backend, read_active)
        if boundary == "before_running":
            fork_here()
        phase = "running"
        with execution.running():
            calls.append("running_body")
            phase = "stage"
            execution.stage(lambda: calls.append("stage"))
            phase = "activation"
            if boundary == "final_claim_verify":
                phase = "final_claim"
            attempt(execution, lambda: calls.append("replace"),
                    verify_locks=verify_locks, verify_budget=verify_budget)
    except BaseException as failure:
        error = type(failure).__name__
    finally:
        if os.getpid() != creator:
            value = {"calls": calls, "error": error,
                     "state": str(execution.state) if execution is not None else None}
            os.write(result_w, json.dumps(value).encode())
            os.close(result_w)
            os._exit(0)
    assert child_pid is not None, "지정한 경계에서 실제 fork가 실행되지 않음"
    result = _receive_child(child_pid, result_r)
    assert error is None
    assert execution.state is ExecutionState.FINISHED
    assert result["error"] == "RunExecutionError"
    assert not ({"stage", "replace", "running_body"} & set(result["calls"]))
    assert result["state"] in (None, "aborted")

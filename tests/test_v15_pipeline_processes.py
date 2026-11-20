"""월분할 실행의 프로세스 종료 경계와 활성 스냅샷을 검증한다."""

from contextlib import contextmanager
import multiprocessing
import os
import signal

import pytest

from ingest import pipeline
from ingest.run_execution import ExecutionState, RunExecution, RunExecutionError
from lake_io import (
    BRONZE_SPLIT_LOCK, ActivationState, BronzePublishError, DatasetPolicy, LocalBackend,
    ManifestError, PartitionLock, active_bronze_run, lock_key, read_bronze_run,
    reading_bronze_snapshot,
)
from lake_io import bronze_runs as bronze
from lake_io.run_claims import RunClaimExistsError
from test_monthly_pipeline import CODE_VERSION, LIMITS, ROWS, backend, csv_bytes, store


_TIMEOUT = 30
_CONNINFO_ENV = "V15_PROCESS_TEST_CHILD_CONNINFO"


@pytest.fixture
def monthly_input(backend, tmp_path):
    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS))
    return backend.root, raw.name, digest


def _child(pipe, target, root, *args):
    # 예약 객체를 상속하지 않는다. 연결 값은 자식 환경에서 바로 제거하고 메모리에서만 쓴다.
    conninfo = os.environ.pop(_CONNINFO_ENV, "unused")
    with pipe:
        try:
            backend = LocalBackend(root, policy=DatasetPolicy("real"))
            result = target(pipe, backend, conninfo, *args)
            pipe.send(("result", result))
        except BaseException as error:
            # 예외 본문·추적·연결 값·claim 내용은 상태 채널에 싣지 않는다.
            detail = ("error", type(error).__name__)
            if isinstance(error, BronzePublishError):
                detail += (error.state.value, type(error.__cause__).__name__,
                           tuple(type(item).__name__ for item in error.diagnostics))
            try:
                pipe.send(detail)
            except OSError:
                pass


@contextmanager
def _spawn(target, *args, pg_conninfo=None):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    with parent, child:
        process = ctx.Process(target=_child, args=(child, target, *args))
        try:
            with pytest.MonkeyPatch.context() as patch:
                if pg_conninfo is None:
                    patch.delenv(_CONNINFO_ENV, raising=False)
                else:
                    patch.setenv(_CONNINFO_ENV, pg_conninfo)
                process.start()
        except Exception as error:
            pytest.fail(f"자식 시작 실패 ({type(error).__name__})", pytrace=False)
        child.close()
        try:
            yield process, parent
        finally:
            if process.is_alive():
                process.kill()
            process.join(_TIMEOUT)
            if process.is_alive():
                pytest.fail("자식 프로세스 회수 시간 초과", pytrace=False)
            process.close()


def _receive(pipe):
    if not pipe.poll(_TIMEOUT):
        pytest.fail("자식 상태 신호 대기 시간 초과", pytrace=False)
    try:
        return pipe.recv()
    except EOFError:
        pytest.fail("상태 신호 없이 자식 통신 종료", pytrace=False)


def _pause(pipe, phase):
    pipe.send(("phase", phase))
    if not pipe.poll(2 * _TIMEOUT) or pipe.recv() != ("phase", "continue"):
        raise TimeoutError


def _kill(process):
    process.kill()
    process.join(_TIMEOUT)
    assert process.exitcode == -signal.SIGKILL


def _call(target, *args, pg_conninfo=None):
    with _spawn(target, *args, pg_conninfo=pg_conninfo) as (process, pipe):
        message = _receive(pipe)
        process.join(_TIMEOUT)
        assert process.exitcode == 0
    return message


def _run(backend, conninfo, raw_name, digest, run_id):
    return pipeline.run_monthly_pipeline(
        backend, raw_name, digest, run_id, conninfo=conninfo, code_version=CODE_VERSION, **LIMITS,
    )


def _publish_pipeline(pipe, backend, conninfo, raw_name, digest, run_id):
    result = _run(backend, conninfo, raw_name, digest, run_id)
    assert not result.diagnostics
    return result.state.value


def _retry_pipeline(pipe, backend, conninfo, raw_name, digest, run_id):
    def forbidden(*args, **kwargs):
        raise AssertionError

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(pipeline, "open_raw_container", forbidden)
        patch.setattr(bronze._Activation, "replace", forbidden)
        _run(backend, conninfo, raw_name, digest, run_id)
    raise AssertionError


def _assert_retry_denied(*args, pg_conninfo=None):
    # 새 인터프리터의 월분할 진입점은 원본 읽기와 포인터 교체 전에 같은 예약을 거부한다.
    assert _call(_retry_pipeline, *args, pg_conninfo=pg_conninfo) == ("error", RunClaimExistsError.__name__)


def _paused_pipeline(pipe, backend, conninfo, raw_name, digest, run_id, phase):
    open_raw = pipeline.open_raw_container
    read_active = pipeline.active_bronze_run
    attempt = RunExecution.attempt_activation
    sync = bronze._fsync_dir
    baseline_read_started = False

    def before_input(*args, **kwargs):
        _pause(pipe, phase)
        return open_raw(*args, **kwargs)

    def before_baseline(*args, **kwargs):
        nonlocal baseline_read_started
        if not baseline_read_started:
            baseline_read_started = True
            _pause(pipe, phase)
        return read_active(*args, **kwargs)

    def before_replace(*args, **kwargs):
        _pause(pipe, phase)
        return attempt(*args, **kwargs)

    def after_replace(path):
        sync(path)
        if path.name == "_bronze_active":
            _pause(pipe, phase)

    with pytest.MonkeyPatch.context() as patch:
        if phase == "before-input":
            patch.setattr(pipeline, "open_raw_container", before_input)
        elif phase == "before-baseline":
            patch.setattr(pipeline, "active_bronze_run", before_baseline)
        elif phase == "before-replace":
            patch.setattr(RunExecution, "attempt_activation", before_replace)
        elif phase == "after-replace":
            patch.setattr(bronze, "_fsync_dir", after_replace)
        else:
            raise AssertionError
        if phase in {"before-input", "before-baseline"}:
            publish = pipeline.publish_bronze_run

            def observe_baseline_failure(*args, execution, **kwargs):
                try:
                    return publish(*args, execution=execution, **kwargs)
                except BronzePublishError as error:
                    assert execution.state is ExecutionState.ABORTED
                    assert type(error.__cause__) is RunExecutionError
                    raise

            patch.setattr(pipeline, "publish_bronze_run", observe_baseline_failure)
        try:
            return _publish_pipeline(pipe, backend, conninfo, raw_name, digest, run_id)
        except BronzePublishError as error:
            return error.state.value


def _caught_publish_failure(pipe, backend, conninfo, raw_name, digest, run_id):
    publish, move = pipeline.publish_bronze_run, backend._publish
    moves = 0
    replacements = []
    injected = OSError()

    def fail_first_move(*args, **kwargs):
        nonlocal moves
        moves += 1
        if moves == 1:
            raise injected
        return move(*args, **kwargs)

    def replace_pointer(*args, **kwargs):
        replacements.append("replace")
        raise AssertionError

    def catch_and_retry(*args, execution, **kwargs):
        # 바깥 월분할 문맥을 빠져나가기 전에 게시·활성화 재시도를 모두 거부해야 한다.
        with pytest.raises(BronzePublishError) as caught:
            publish(*args, execution=execution, **kwargs)
        assert caught.value.__cause__ is injected
        assert execution.state is ExecutionState.ABORTED
        with pytest.raises(RunExecutionError):
            publish(*args, execution=execution, **kwargs)
        with pytest.raises(RunExecutionError):
            execution.attempt_activation(
                replace_pointer, input_validated=True, split_gate_passed=True,
                partitions_published=True, manifest_verified=True,
                verify_locks=lambda: True, verify_budget=lambda: True,
            )
        assert moves == 1
        assert not replacements
        raise caught.value

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(backend, "_publish", fail_first_move)
        patch.setattr(bronze._Activation, "replace", replace_pointer)
        patch.setattr(pipeline, "publish_bronze_run", catch_and_retry)
        with pytest.raises(BronzePublishError) as stopped:
            _run(backend, conninfo, raw_name, digest, run_id)
    return stopped.value.state.value


def _fault_during_replace(pipe, backend, conninfo, raw_name, digest, run_id, fault):
    replace, read_active = bronze.os.replace, bronze._active_id
    attempts = 0
    injected = OSError()
    read_error = PermissionError()

    def replace_active(src, dst):
        nonlocal attempts
        if dst.parent.name != "_bronze_active":
            return replace(src, dst)
        attempts += 1
        if fault == "lost-response":
            replace(src, dst)
        raise injected

    def reread(backend, source):
        if attempts and fault == "failed-reread":
            raise read_error
        return read_active(backend, source)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(bronze.os, "replace", replace_active)
        patch.setattr(bronze, "_active_id", reread)
        try:
            result = _run(backend, conninfo, raw_name, digest, run_id)
        except BronzePublishError as error:
            assert fault != "lost-response"
            assert error.__cause__ is injected
            diagnostic, = error.diagnostics
            if fault == "failed-reread":
                assert diagnostic is read_error
            else:
                assert type(diagnostic) is ManifestError
            result = error
        else:
            assert fault == "lost-response"
            assert result.diagnostics == (injected,)
    assert attempts == 1
    return result.state.value


def _resume_with_token_variant(pipe, backend, conninfo, raw_name, digest, run_id, variant):
    """새 프로세스에서 토큰 없음·다른 토큰·디스크 토큰 복원 시도를 거부한다."""
    import json

    calls = []

    def forbidden(*args, **kwargs):
        calls.append("forbidden")
        raise AssertionError

    try:
        if variant == "no-token":
            RunExecution.claim(backend, run_id, digest, code_version=CODE_VERSION,
                               read_current_active=forbidden)
        else:
            if variant == "disk-token":
                path = backend.data / "_manifests" / "_claims" / f"{run_id}.json"
                token = json.loads(path.read_text())["claim_token"]
            else:
                token = "0" * 32
            # 공개 생성자에 복구 통로가 없어야 하며 토큰은 IPC나 오류 원문에 싣지 않는다.
            RunExecution(backend=backend, run_id=run_id, source_file_id=digest, claim_token=token)
    except (RunClaimExistsError, TypeError) as error:
        assert not calls
        return type(error).__name__
    raise AssertionError


def _assert_resume_variants_denied(*args):
    for variant, expected in (("no-token", "RunClaimExistsError"),
                              ("other-token", "TypeError"), ("disk-token", "TypeError")):
        assert _call(_resume_with_token_variant, *args, variant) == ("result", expected)


def _snapshot_run(backend, source):
    with reading_bronze_snapshot(backend, "process-reader", source) as snapshot:
        assert snapshot.files
        assert all(path.is_file() for paths in snapshot.files for path in paths)
        return snapshot.run


def _output_keys(run):
    return tuple((output.dataset, output.partition) for output in run.outputs)


def _check_kill_locks(pg_conninfo, run, *, held):
    import psycopg

    # SIGKILL 회수와 서버의 세션 정리 사이에는 간격이 있다. 잠금 대기 자체를 동기화에 쓴다.
    acquired = []
    try:
        with psycopg.connect(pg_conninfo, connect_timeout=5) as conn:
            conn.execute("SET LOCAL statement_timeout = '10s'")
            for key in (BRONZE_SPLIT_LOCK, *_output_keys(run)):
                if held:
                    row = conn.execute("SELECT pg_try_advisory_xact_lock(%s)", (lock_key(*key),)).fetchone()
                    acquired.append(row[0])
                else:
                    conn.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key(*key),))
    except Exception as error:
        pytest.fail(f"프로세스 잠금 확인 실패 ({type(error).__name__})", pytrace=False)
    assert not any(acquired)


def _cleanup(maintenance, key, pg_conninfo):
    try:
        with PartitionLock.connect(pg_conninfo, *key) as lock:
            return maintenance.cleanup(*key, lock=lock, retention_s=-1)
    except Exception as error:
        pytest.fail(f"파티션 정리 실패 ({type(error).__name__})", pytrace=False)


def test_spawned_claim_survives_kill_before_input_without_postgres(backend, monthly_input):
    run_id = "killed-before-input"
    args = (*monthly_input, run_id)

    with _spawn(_paused_pipeline, *args, "before-input") as (process, pipe):
        assert _receive(pipe) == ("phase", "before-input")
        assert (backend.data / "_manifests" / "_claims" / f"{run_id}.json").is_file()
        _kill(process)

    _assert_retry_denied(*args)
    assert not (backend.data / "_staging" / run_id).exists()
    assert read_bronze_run(backend, run_id) is None


@pytest.mark.parametrize("phase, expected_active", [
    ("before-replace", "old"),
    ("after-replace", "killed"),
])
def test_postgres_kill_at_pointer_boundary(
    backend, monthly_input, pg_conninfo, phase, expected_active,
):
    source = monthly_input[2]
    assert _call(_publish_pipeline, *monthly_input, "old", pg_conninfo=pg_conninfo) == (
        "result", ActivationState.CONFIRMED.value,
    )
    old = _snapshot_run(backend, source)
    args = (*monthly_input, "killed")
    with _spawn(_paused_pipeline, *args, phase, pg_conninfo=pg_conninfo) as (process, pipe):
        assert _receive(pipe) == ("phase", phase)
        assert (backend.data / "_manifests" / "_claims" / "killed.json").is_file()
        candidate = read_bronze_run(backend, "killed")
        assert candidate is not None
        assert candidate.outputs
        _check_kill_locks(pg_conninfo, candidate, held=True)
        _kill(process)

    _check_kill_locks(pg_conninfo, candidate, held=False)
    # 응답을 받지 못한 부모는 실제 활성 포인터와 스냅샷을 다시 읽어 판정한다.
    expected = old if expected_active == "old" else candidate
    assert _snapshot_run(backend, source) == expected
    _assert_retry_denied(*args)
    _assert_resume_variants_denied(*args)
    assert _snapshot_run(backend, source) == expected
    assert read_bronze_run(backend, "killed") == candidate


def test_postgres_caught_publication_failure_revokes_execution(
    backend, monthly_input, pg_conninfo,
):
    source = monthly_input[2]
    assert _call(_publish_pipeline, *monthly_input, "old", pg_conninfo=pg_conninfo) == (
        "result", ActivationState.CONFIRMED.value,
    )
    old = _snapshot_run(backend, source)
    args = (*monthly_input, "failed")
    assert _call(_caught_publish_failure, *args, pg_conninfo=pg_conninfo) == (
        "result", ActivationState.NOT_ACTIVATED.value,
    )
    assert read_bronze_run(backend, "failed") is None
    assert _snapshot_run(backend, source) == old
    _assert_retry_denied(*args)


@pytest.mark.parametrize("phase, expected", [
    ("before-input", ActivationState.NOT_ACTIVATED),
    ("before-baseline", ActivationState.CONFIRMED),
])
def test_postgres_competing_activation_at_baseline_boundary(
    backend, monthly_input, pg_conninfo, phase, expected,
):
    source = monthly_input[2]
    assert _call(_publish_pipeline, *monthly_input, "old", pg_conninfo=pg_conninfo) == (
        "result", ActivationState.CONFIRMED.value,
    )
    assert _snapshot_run(backend, source).run_id == "old"
    with _spawn(
        _paused_pipeline, *monthly_input, "candidate", phase, pg_conninfo=pg_conninfo,
    ) as (process, pipe):
        assert _receive(pipe) == ("phase", phase)
        assert (backend.data / "_manifests" / "_claims" / "candidate.json").is_file()
        assert not (backend.data / "_staging" / "candidate").exists()
        assert _call(_publish_pipeline, *monthly_input, "winner", pg_conninfo=pg_conninfo) == (
            "result", ActivationState.CONFIRMED.value,
        )
        winner = _snapshot_run(backend, source)
        assert winner.run_id == "winner"
        pipe.send(("phase", "continue"))
        assert _receive(pipe) == ("result", expected.value)
        process.join(_TIMEOUT)
        assert process.exitcode == 0

    candidate = read_bronze_run(backend, "candidate")
    assert candidate is not None
    if expected is ActivationState.CONFIRMED:
        assert _snapshot_run(backend, source) == candidate
        return

    _assert_retry_denied(*monthly_input, "candidate")
    maintenance = LocalBackend(backend.root, policy=DatasetPolicy("maintenance"))
    assert _output_keys(winner) == _output_keys(candidate)
    for key in _output_keys(candidate):
        # 현재 파티션은 후보, 활성 스냅샷은 승자다. 둘을 남기고 보호 근거 없는 이전 버전을 회수한다.
        assert backend.manifest(*key).version == "candidate"
        assert _cleanup(maintenance, key, pg_conninfo) == ["old"]
        assert backend.list_versions(*key) == ["candidate", "winner"]
    assert _snapshot_run(backend, source) == winner


@pytest.mark.parametrize("fault, expected, expected_active", [
    ("old-on-reread", ActivationState.UNKNOWN, "old"),
    ("failed-reread", ActivationState.UNKNOWN, "old"),
    ("lost-response", ActivationState.CONFIRMED, "faulted"),
])
def test_postgres_activation_classification_after_replace_attempt(
    backend, monthly_input, pg_conninfo, fault, expected, expected_active,
):
    source = monthly_input[2]
    assert _call(_publish_pipeline, *monthly_input, "old", pg_conninfo=pg_conninfo) == (
        "result", ActivationState.CONFIRMED.value,
    )
    assert _call(
        _fault_during_replace, *monthly_input, "faulted", fault, pg_conninfo=pg_conninfo,
    ) == ("result", expected.value)
    assert read_bronze_run(backend, "faulted") is not None
    assert active_bronze_run(backend, source).run_id == expected_active
    _assert_retry_denied(*monthly_input, "faulted")
    assert _snapshot_run(backend, source).run_id == expected_active

"""승인 v15의 예약 선행·재사용 금지를 기존 월 진입점에서 검증한다."""
from concurrent.futures import ThreadPoolExecutor
import json
from threading import Barrier
from unittest.mock import Mock

import pytest

from ingest import pipeline
from ingest.run_execution import ExecutionState, RunExecution, RunExecutionError
from lake_io import DatasetPolicy, LocalBackend, ManifestError, PathEscapeError, run_budget
from lake_io import run_claims
from lake_io.run_claims import RunClaimExistsError, RunClaimWriteError
from test_candidate_protection import local_lock_doubles
from test_monthly_pipeline import CONNINFO, LIMITS, ROWS, backend, csv_bytes, run, store


class PublicationBoundaryReached(RuntimeError):
    """공유 게시 API 대신 실패를 주입해 월 진입점의 경계를 확인한다."""


def claim_path(backend, run_id):
    return backend.data / "_manifests" / "_claims" / f"{run_id}.json"


@pytest.mark.parametrize("boundary", ["open_raw_container", "stage_records"])
def test_claim_exists_before_first_input_or_staging(backend, tmp_path, local_lock_doubles, monkeypatch, boundary):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    run_id = "claim-before-work"
    actual = getattr(pipeline, boundary)

    def checked(*args, **kwargs):
        # 토큰이나 파일 내용을 출력하지 않고 선행 예약의 존재만 확인한다.
        assert claim_path(backend, run_id).is_file(), "첫 입력/쓰기 전에 영속 예약이 필요함"
        return actual(*args, **kwargs)

    monkeypatch.setattr(pipeline, boundary, checked)
    run(backend, raw, digest, run_id)


def test_existing_claim_blocks_pipeline_before_any_staging(backend, tmp_path, local_lock_doubles, monkeypatch):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    run_id = "already-claimed"
    path = claim_path(backend, run_id)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"run_id": run_id, "source_file_id": digest,
                               "claim_token": "0" * 32, "created_at": "2026-01-01T00:00:00+00:00",
                               "code_version": "synthetic-contract-fixture"}))
    stage = Mock(wraps=pipeline.stage_records)
    publish = Mock(wraps=pipeline.publish_bronze_run)
    monkeypatch.setattr(pipeline, "stage_records", stage)
    monkeypatch.setattr(pipeline, "publish_bronze_run", publish)
    with pytest.raises(RunClaimExistsError):
        run(backend, raw, digest, run_id)
    assert stage.call_count == 0, "사용된 run은 staging 진입 전에 거부해야 함"
    assert publish.call_count == 0


def test_failed_input_leaves_permanent_claim(backend, tmp_path, local_lock_doubles):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes([], header=["invalid-header"]))
    run_id = "failed-input"
    with pytest.raises(ValueError):
        run(backend, raw, digest, run_id)
    assert claim_path(backend, run_id).is_file(), "입력 실패 후에도 예약을 보존해야 함"


def test_failed_run_cannot_reenter_staging(backend, tmp_path, local_lock_doubles, monkeypatch):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes([], header=["invalid-header"]))
    run_id = "no-restart"
    with pytest.raises(ValueError):
        run(backend, raw, digest, run_id)
    stage = Mock(wraps=pipeline.stage_records)
    monkeypatch.setattr(pipeline, "stage_records", stage)
    with pytest.raises(RunClaimExistsError):
        run(backend, raw, digest, run_id)
    assert stage.call_count == 0, "실패한 run_id로 staging을 재개하면 안 됨"


def test_code_version_is_required_before_creating_data(backend, tmp_path):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    with pytest.raises(TypeError, match="code_version"):
        pipeline.run_monthly_pipeline(backend, raw.name, digest, "missing-version", conninfo=CONNINFO, **LIMITS)
    assert not backend.data.exists()


@pytest.mark.parametrize("policy", [DatasetPolicy("maintenance"), DatasetPolicy("fault_test", "a" * 64)])
def test_wrong_policy_never_creates_data_or_reads_input(tmp_path, monkeypatch, policy):
    backend = LocalBackend(tmp_path / "lake", policy=policy)
    raw = Mock()
    monkeypatch.setattr(pipeline, "open_raw_container", raw)
    with pytest.raises(ValueError, match="real"):
        pipeline.run_monthly_pipeline(
            backend, "fixture.zip", "f" * 64, "wrong-policy", conninfo=CONNINFO,
            code_version="synthetic-v15", **LIMITS,
        )
    assert not backend.data.exists()
    raw.assert_not_called()


def test_data_path_rejects_symlink_before_claim(backend, tmp_path):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    target = tmp_path / "target"
    target.mkdir()
    backend.data.symlink_to(target, target_is_directory=True)
    with pytest.raises(PathEscapeError, match="심볼릭 링크"):
        run(backend, raw, digest)
    assert list(target.iterdir()) == []


def test_claim_then_validated_baseline_then_first_input_and_write(backend, tmp_path, monkeypatch):
    from lake_io import active_bronze_run

    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    run_id = "baseline-order"
    reads, writes, steps = [], [], []
    open_raw, stage, gate = pipeline.open_raw_container, pipeline.stage_records, pipeline.validate_split_staging

    def read_baseline(received_backend, source):
        assert (received_backend, source) == (backend, digest)
        assert claim_path(backend, run_id).is_file()
        reads.append(source)
        steps.append("baseline")
        return active_bronze_run(received_backend, source)

    def read_input(*args, **kwargs):
        steps.append("input")
        return open_raw(*args, **kwargs)

    def write_intermediate(*args, **kwargs):
        writes.append(args[1])
        steps.append("stage")
        return stage(*args, **kwargs)

    def validate(*args, **kwargs):
        checked = gate(*args, **kwargs)
        steps.append("gate")
        return checked

    def stop_after_gate(*args, execution, split_gate_passed, outputs, checks, **kwargs):
        assert steps == ["baseline", "input", "stage", "gate"]
        assert execution.state is ExecutionState.RUNNING
        assert (execution.run_id, execution.source_file_id) == (run_id, digest)
        assert split_gate_passed is True
        assert checks.source_records == sum(outputs.values()) == len(ROWS)
        assert checks.crc_ok and checks.csv_structure_ok and checks.header_ok and checks.event_ids_unique
        raise PublicationBoundaryReached

    monkeypatch.setattr(pipeline, "active_bronze_run", read_baseline)
    monkeypatch.setattr(pipeline, "open_raw_container", read_input)
    monkeypatch.setattr(pipeline, "stage_records", write_intermediate)
    monkeypatch.setattr(pipeline, "validate_split_staging", validate)
    monkeypatch.setattr(pipeline, "publish_bronze_run", stop_after_gate)
    with pytest.raises(PublicationBoundaryReached):
        run(backend, raw, digest, run_id)
    assert reads == [digest]
    assert writes == [run_id]


def test_invalid_active_manifest_consumes_claim_without_input(backend, tmp_path, monkeypatch):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    pointer = backend.data / "_manifests" / "_bronze_active" / f"{digest}.json"
    pointer.parent.mkdir(parents=True)
    pointer.write_text(json.dumps({"run_id": "missing-manifest", "source_file_id": digest}))
    open_raw = Mock()
    monkeypatch.setattr(pipeline, "open_raw_container", open_raw)

    with pytest.raises(ManifestError, match="manifest"):
        run(backend, raw, digest)
    assert claim_path(backend, "fixture-run").is_file()
    with pytest.raises(RunClaimExistsError):
        run(backend, raw, digest)
    open_raw.assert_not_called()


def test_concurrent_same_run_loser_never_reads_or_stages(backend, tmp_path, monkeypatch):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    run_id = "concurrent-claim"
    barrier = Barrier(2)
    install_claim = run_claims._install_claim
    open_raw = Mock(wraps=pipeline.open_raw_container)
    stage = Mock(wraps=pipeline.stage_records)
    publish = Mock(side_effect=PublicationBoundaryReached)

    def install_together(path, claim):
        # 두 실행이 기존 예약 검사를 끝낸 뒤 실제 배타적 설치를 경쟁한다.
        barrier.wait(timeout=10)
        install_claim(path, claim)

    monkeypatch.setattr(run_claims, "_install_claim", install_together)
    monkeypatch.setattr(pipeline, "open_raw_container", open_raw)
    monkeypatch.setattr(pipeline, "stage_records", stage)
    monkeypatch.setattr(pipeline, "publish_bronze_run", publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = [pool.submit(run, backend, raw, digest, run_id) for _ in range(2)]
        outcomes = [attempt.exception(timeout=15) for attempt in attempts]

    assert sum(isinstance(outcome, RunClaimExistsError) for outcome in outcomes) == 1
    assert sum(isinstance(outcome, PublicationBoundaryReached) for outcome in outcomes) == 1
    assert claim_path(backend, run_id).is_file()
    open_raw.assert_called_once()
    stage.assert_called_once()
    publish.assert_called_once()


def test_claim_sync_failure_leaves_reservation_and_blocks_input(backend, tmp_path, monkeypatch):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    path = claim_path(backend, "fixture-run")
    sync = run_claims._fsync_dir
    open_raw = Mock()

    def fail_after_install(directory):
        if directory == path.parent:
            assert path.is_file()
            raise OSError("synthetic claim directory sync failure")
        sync(directory)

    monkeypatch.setattr(run_claims, "_fsync_dir", fail_after_install)
    monkeypatch.setattr(pipeline, "open_raw_container", open_raw)
    with pytest.raises(RunClaimWriteError) as failed:
        run(backend, raw, digest)
    assert failed.value.claim_exists is True
    with pytest.raises(RunClaimExistsError):
        run(backend, raw, digest)
    open_raw.assert_not_called()


def test_missing_claim_blocks_work_before_input(backend, tmp_path, monkeypatch):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    claim = RunExecution.claim
    open_raw, stage, publish = Mock(), Mock(), Mock()

    def lose_claim(*args, **kwargs):
        execution = claim(*args, **kwargs)
        claim_path(backend, execution.run_id).unlink()
        return execution

    monkeypatch.setattr(RunExecution, "claim", lose_claim)
    monkeypatch.setattr(pipeline, "open_raw_container", open_raw)
    monkeypatch.setattr(pipeline, "stage_records", stage)
    monkeypatch.setattr(pipeline, "publish_bronze_run", publish)
    with pytest.raises(ManifestError, match="예약"):
        run(backend, raw, digest)
    open_raw.assert_not_called()
    stage.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize(("step", "error_type"), [
    ("check_run_budget", ValueError),
    ("open_raw_container", KeyboardInterrupt),
    ("stage_records", OSError),
    ("list_staging_parquets", OSError),
    ("write_bronze_staging", KeyboardInterrupt),
    ("validate_split_staging", ValueError),
    ("publish_bronze_run", KeyboardInterrupt),
    ("publish_bronze_run", OSError),
])
def test_stage_failure_permanently_revokes_execution(backend, tmp_path, monkeypatch, step, error_type):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    stage = RunExecution.stage
    error = error_type("synthetic whole-flow failure")
    stopped = []

    def observe_stage(execution, operation):
        try:
            return stage(execution, operation)
        except error_type:
            # running 문맥이 종료되기 전에 실패 감지와 권한 폐기를 확인한다.
            assert execution.state is ExecutionState.ABORTED
            stopped.append(execution)
            raise

    monkeypatch.setattr(RunExecution, "stage", observe_stage)
    monkeypatch.setattr(pipeline, step, Mock(side_effect=error))
    with pytest.raises(error_type) as caught:
        run(backend, raw, digest)
    assert caught.value is error
    assert len(stopped) == 1
    execution = stopped[0]
    forbidden = Mock()
    for guarded_step in (execution.stage, execution.publish):
        with pytest.raises(RunExecutionError):
            guarded_step(forbidden)
    with pytest.raises(RunExecutionError):
        execution.attempt_activation(
            forbidden, input_validated=True, split_gate_passed=True,
            partitions_published=True, manifest_verified=True,
            verify_locks=lambda: True, verify_budget=lambda: True,
        )
    forbidden.assert_not_called()
    assert execution.state is ExecutionState.ABORTED
    assert claim_path(backend, execution.run_id).is_file()


def test_pipeline_uses_run_budget_api():
    assert pipeline.check_run_budget is run_budget.check_run_budget

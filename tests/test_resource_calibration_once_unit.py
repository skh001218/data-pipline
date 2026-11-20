"""15M 일회성 controller의 순수 계약과 합성 실행 경계를 검증한다."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Barrier, Lock

import pytest

from scripts import resource_calibration_once as once
from test_resource_calibration_once import install_synthetic_ledger


def test_limits_preserve_output_and_recalculate_for_u():
    """최초 출력 상한을 유지하고 새 U와 파일시스템 5% 올림을 더한다."""
    values = once.calculate_limits(
        previous_output_cap=4_793_305_550, uncompressed_bytes=5_668_612_855,
        fs_total_bytes=101, mem_available_bytes=10_001,
    )
    assert values == {
        "batch_rows": 100_000, "threads": 4, "max_output_bytes": 4_793_305_550,
        "max_spill_bytes": 5_668_612_855, "min_free_bytes": 10_461_918_411,
        "memory_limit_bytes": 5_000,
    }


@pytest.mark.parametrize("field,value", [
    ("previous_output_cap", 0), ("uncompressed_bytes", True),
    ("fs_total_bytes", None), ("mem_available_bytes", 1),
])
def test_limits_reject_missing_invalid_or_unusable_observations(field, value):
    """누락된 파일시스템 관측과 bool을 바이트 수치로 취급하지 않는다."""
    values = dict(previous_output_cap=10, uncompressed_bytes=20, fs_total_bytes=1000, mem_available_bytes=1000)
    values[field] = value
    with pytest.raises(ValueError):
        once.calculate_limits(**values)


def test_marker_is_exclusive_under_contention(tmp_path):
    """같은 승인 표식을 여러 실행이 겨뤄도 합성 launcher 진입은 하나다."""
    marker = tmp_path / "one-use.json"
    launched = []
    lock = Lock()

    def attempt(index):
        """표식을 새로 획득한 모의 실행자만 합성 launcher를 호출한다."""
        try:
            once.acquire_marker(marker, {"run_id": "synthetic-one-use"})
        except FileExistsError:
            return False
        with lock:
            launched.append(index)
        return True

    with ThreadPoolExecutor(max_workers=6) as threads:
        results = list(threads.map(attempt, range(12)))
    assert results.count(True) == len(launched) == 1
    before = marker.read_bytes()
    with pytest.raises(FileExistsError):
        once.acquire_marker(marker, {"run_id": "synthetic-forbidden-reuse"})
    assert marker.read_bytes() == before
    assert json.loads(before) == {"run_id": "synthetic-one-use"}


def test_cli_rejects_malformed_unsafe_options(capsys):
    """실행 모드를 사용하지 않고 파싱 실패의 원문 차단을 검증한다."""
    assert once.main(["--synthetic-secret-option", "synthetic-secret-value"]) == 1
    channels = capsys.readouterr()
    assert channels.out == ""
    report = json.loads(channels.err)
    assert report["phase"] == "argument_validation"
    assert "synthetic-secret" not in channels.err


def test_wsl_memavailable_parser_does_not_substitute_zero():
    """누락과 잘못된 MemAvailable 단위는 preflight에서 실패한다."""
    assert once.parse_mem_available(["MemTotal: 80000 kB", "MemAvailable: 50000 kB"]) == 51_200_000
    for invalid in (["MemTotal: 80000 kB"], ["MemAvailable: 5 B"], ["MemAvailable: 0 kB"]):
        with pytest.raises(ValueError):
            once.parse_mem_available(invalid)


def _history():
    """실제 파일 대신 계약과 같은 식별자 관계의 합성 역사 문서를 만든다."""
    source_id = "a" * 64
    code_version = "c" * 40
    parameters = {
        "source_root": "/synthetic/source", "raw_name": "fixture.csv.zip",
        "expected_sha256": source_id, "code_version": code_version, "batch_rows": 100_000, "threads": 4,
    }
    previous = {
        "status": "passed_diagnostic_sample",
        "parameters": {**parameters, "prefix_rows": 5_000_000, "run_id": "synthetic-5m"},
        "runner_sha256": "b" * 64, "publication_requested": False, "member_crc_or_full_csv_certified": False,
        "measurement": {
            "run_id": "synthetic-5m", "code_version": code_version, "source_file_id": source_id,
            "prefix_rows": 5_000_000, "source_records": 5_000_000, "source_record_no_first": 1,
            "source_record_no_last": 5_000_000, "bronze_rows": 5_000_000, "quarantine_rows": 0,
            "member_uncompressed_bytes": 5_668_612_855, "raw_container_sha256_verified": True,
            "full_csv_validated": False, "full_member_crc_validated": False,
        },
    }
    failed = {
        "status": "failed_no_retry", "runner_sha256": "b" * 64,
        "publication_requested": False, "member_crc_or_full_csv_certified": False,
        "parameters": {**parameters, "prefix_rows": 15_000_000, "run_id": "synthetic-cap-zero",
                       "max_output_bytes": 4_793_305_550, "max_spill_bytes": 0},
    }
    stopped = {
        "status": "aborted_new_verification_precondition_received", "runner_v1_sha256": "b" * 64,
        "runner_sha256": "d" * 64, "termination": {"exit_code": -15, "source": "process.kill"},
        "publication_requested": False, "member_crc_or_full_csv_certified": False,
        "automatic_retry": False, "superseded_failed_result": "/synthetic/cap-zero.json",
        "parameters": {**parameters, "prefix_rows": 15_000_000, "run_id": "synthetic-stopped-u",
                       "max_output_bytes": 4_793_305_550, "max_spill_bytes": 5_668_612_855},
    }
    marker = {"run_id": "synthetic-stopped-u", "superseded_failed_result": "/synthetic/cap-zero.json"}
    authorization = {
        "decision_owner": "Alf", "new_authorized_attempt_count": 1,
        "excluded_incomplete_run": "synthetic-stopped-u",
        "excluded_incomplete_run_status": stopped["status"], "old_marker_preserved": True,
        "decision_source_completed_delivery": "e" * 64,
    }
    return previous, failed, stopped, marker, authorization


def test_history_validates_stopped_run_separately_from_success_and_failure():
    """U 중단의 제외 식별자와 예산 보존을 합성 역사에서 검증한다."""
    inputs = once.validate_history(*_history())
    assert inputs.source_sha256 == "a" * 64
    assert inputs.previous_output_cap == 4_793_305_550
    assert inputs.uncompressed_bytes == 5_668_612_855
    assert inputs.stopped_run_id == "synthetic-stopped-u"


@pytest.mark.parametrize("kind", ["source", "cap", "exit_code", "marker", "count", "excluded"])
def test_history_rejects_evidence_mismatch(kind):
    """출처·cap·프로세스 종료·기존 표식·Alf 횟수와 예외 식별자 불일치를 거부한다."""
    previous, failed, stopped, marker, authorization = _history()
    if kind == "source":
        previous["measurement"]["source_file_id"] = "f" * 64
    elif kind == "cap":
        failed["parameters"]["max_spill_bytes"] = False
    elif kind == "exit_code":
        stopped["termination"]["exit_code"] = 0
    elif kind == "marker":
        marker["run_id"] = "synthetic-unrelated"
    elif kind == "count":
        authorization["new_authorized_attempt_count"] = True
    else:
        authorization["excluded_incomplete_run"] = "synthetic-unrelated"
    with pytest.raises(ValueError):
        once.validate_history(previous, failed, stopped, marker, authorization)


def test_marker_survives_write_failure(tmp_path, monkeypatch):
    """획득 후 fsync가 실패해도 표식과 원래 오류를 보존한다."""
    marker = tmp_path / "one-use.json"
    failure = OSError("synthetic-fsync")

    def fail_fsync(fd):
        """합성 표식 파일의 동기화 오류를 재현한다."""
        raise failure

    monkeypatch.setattr(once.os, "fsync", fail_fsync)
    with pytest.raises(OSError) as caught:
        once.acquire_marker(marker, {"run_id": "synthetic-one-use"})
    assert caught.value is failure and marker.is_file()
    with pytest.raises(FileExistsError):
        once.acquire_marker(marker, {"run_id": "synthetic-retry"})


def _measurement():
    """정상 15M 결과와 실행 파라미터의 합성 메타데이터를 만든다."""
    limits = once.calculate_limits(previous_output_cap=4_793_305_550, uncompressed_bytes=5_668_612_855,
                                  fs_total_bytes=100_000_000_000, mem_available_bytes=12_000_000_000)
    parameters = {"run_id": "synthetic-result", "code_version": "c" * 40,
                  "expected_sha256": "a" * 64, "prefix_rows": 15_000_000, **limits}
    measured = {
        "run_id": parameters["run_id"], "code_version": parameters["code_version"],
        "source_file_id": parameters["expected_sha256"], "prefix_rows": 15_000_000,
        "source_records": 15_000_000, "source_record_no_first": 1, "source_record_no_last": 15_000_000,
        "bronze_rows": 14_999_999, "quarantine_rows": 1, "member_uncompressed_bytes": 5_668_612_855,
        "raw_container_sha256_verified": True, "full_csv_validated": False, "full_member_crc_validated": False,
        "intermediate_output_bytes": 100, "final_output_bytes": 80, "output_bytes": 180,
        "data_free_bytes": limits["min_free_bytes"], "observed_spill_max_bytes": 0,
        "spill_samples": 2, "spill_absolute_peak_guaranteed": False, "spill_sample_interval_seconds": 0.05,
        "output_budget_scope": "completed_write_checkpoints", "memory_limit_scope": "duckdb_gate",
        "proc_peak_rss_bytes": 8_000_000_000, "proc_peak_rss_scope": "process_lifetime",
        "duckdb_threads": 4, "elapsed_seconds": 0.25, "limits": limits,
        "phase_diagnostics": {
            phase: {
                "proc_peak_rss_bytes": 8_000_000_000, "proc_peak_rss_error_type": None,
                "proc_current_rss_bytes": 4_000_000_000, "proc_current_rss_error_type": None,
            }
            for phase in ("after_intermediate", "after_split", "before_gate", "after_gate")
        },
    }
    return measured, parameters


def test_sample_metadata_validation_does_not_classify_rss_candidate():
    """샘플 수치의 무결성만 검사하고 60%의 결과 정책은 적용하지 않는다."""
    measured, parameters = _measurement()
    once.validate_measurement(measured, parameters, uncompressed_bytes=5_668_612_855)


@pytest.mark.parametrize("key,value", [
    ("output_bytes", 181), ("data_free_bytes", None), ("observed_spill_max_bytes", False),
    ("spill_samples", 0), ("raw_container_sha256_verified", 1), ("full_member_crc_validated", True),
    ("source_record_no_last", 14_999_999), ("duckdb_threads", 8), ("published", True),
    ("elapsed_seconds", float("inf")), ("proc_peak_rss_bytes", None),
])
def test_sample_metadata_rejects_inconsistent_fields(key, value):
    """미완료·잘못된 수치와 승인 실행 경계가 다른 샘플을 거부한다."""
    measured, parameters = _measurement()
    measured[key] = value
    with pytest.raises(ValueError):
        once.validate_measurement(measured, parameters, uncompressed_bytes=5_668_612_855)


@pytest.mark.parametrize("available,peak,limit,ratio,candidate", [
    (10, 5, 6, "1/2", True),
    (10, 6, 6, "3/5", True),
    (10, 7, 6, "7/10", False),
    (11, 6, 6, "6/11", True),
    (11, 7, 6, "7/11", False),
    (11, 11, 6, "1/1", False),
])
def test_rss_candidate_uses_exact_fraction_and_floor(available, peak, limit, ratio, candidate):
    """60% 경계와 홀수 시작 바이트를 정수·기약분수로 판정한다."""
    assert once.classify_rss_candidate(start_mem_available_bytes=available, peak_rss_bytes=peak) == {
        "start_mem_available_bytes": available, "rss_candidate_limit_bytes": limit,
        "peak_rss_bytes": peak, "peak_rss_ratio": ratio, "operating_candidate": candidate,
        "candidate_exclusion_reasons": [] if candidate else ["peak_rss_over_60pct_start_available"],
    }


def test_validated_over_rss_sample_stays_successful():
    """조건을 충족한 샘플은 RSS가 높아도 성공이며 운영 후보에서만 제외한다."""
    measured, parameters = _measurement()
    result = once.sample_result(
        measured, parameters, uncompressed_bytes=5_668_612_855, start_mem_available_bytes=12_000_000_000,
    )
    assert result["sample_status"] == "passed_diagnostic_sample"
    assert result["operating_candidate"] is False
    assert result["peak_rss_ratio"] == "2/3"


@pytest.mark.parametrize("peaks,final,maximum,ratio,reasons", [
    ((8, 8, 8, 8), 1, 8, "2/3", ["peak_rss_over_60pct_start_available", "rss_observations_inconsistent"]),
    ((1, 3, 5, 6), 5, 6, "1/2", ["rss_observations_inconsistent"]),
    ((6, 5, 6, 6), 7, 7, "7/12", ["rss_observations_inconsistent"]),
    ((6, None, 5, 6), 7, 7, "7/12", ["rss_observations_inconsistent"]),
    ((1, None, 3, 5), 6, 6, "1/2", []),
    ((1, 3, 5, 7), 7, 7, "7/12", []),
    ((1, 3, 5, 7), 8, 8, "2/3", ["peak_rss_over_60pct_start_available"]),
])
def test_c2_classifies_ordered_lifetime_peaks_and_preserves_raw_values(peaks, final, maximum, ratio, reasons):
    """JSON 키 순서와 현재 RSS를 무시하고 수명 관측만으로 운영 후보를 판정한다."""
    measured, parameters = _measurement()
    measured["proc_peak_rss_bytes"] = final
    trace = measured["phase_diagnostics"]
    for sample, peak in zip(trace.values(), peaks, strict=True):
        sample.update(proc_peak_rss_bytes=peak, proc_peak_rss_error_type="SyntheticReadError" if peak is None else None,
                      proc_current_rss_bytes=99)
    measured["phase_diagnostics"] = dict(reversed(tuple(trace.items())))
    result = once.completed_child_result(
        subprocess.CompletedProcess([], 0, json.dumps(measured), ""), parameters,
        uncompressed_bytes=5_668_612_855, start_mem_available_bytes=12,
    )
    assert result["exit_code"] == 0 and result["sample_status"] == "passed_diagnostic_sample"
    assert result["peak_rss_bytes"] == maximum and result["peak_rss_ratio"] == ratio
    assert result["rss_candidate_limit_bytes"] == 7
    assert result["operating_candidate"] is (not reasons)
    assert result["candidate_exclusion_reasons"] == reasons
    assert result["measurement"]["proc_peak_rss_bytes"] == final
    assert result["measurement"]["phase_diagnostics"] == measured["phase_diagnostics"]


@pytest.mark.parametrize("invalid_final", [None, True, 0, 1.5, "1"])
def test_c2_preserves_final_peak_validation(invalid_final):
    """필수 최종값이 잘못되거나 모든 관측이 없어도 성공·파생 피크를 만들지 않는다."""
    measured, parameters = _measurement()
    measured["proc_peak_rss_bytes"] = invalid_final
    if invalid_final is None:
        for sample in measured["phase_diagnostics"].values():
            sample.update(proc_peak_rss_bytes=None, proc_peak_rss_error_type="SyntheticReadError")
    result = once.completed_child_result(
        subprocess.CompletedProcess([], 0, json.dumps(measured), ""), parameters,
        uncompressed_bytes=5_668_612_855, start_mem_available_bytes=12,
    )
    assert result["sample_status"] is None and "peak_rss_bytes" not in result
    assert result["failure"]["reason"] == "measurement_value_missing"


@pytest.mark.parametrize("scenario", ["missing", "false_bytes", "unexpected_phase", "empty_error"])
def test_child_trace_does_not_pass_with_unverifiable_phase_metadata(scenario):
    """새 자식의 단계 RSS 누락 및 잘못된 수치를 샘플 성공으로 취급하지 않는다."""
    measured, parameters = _measurement()
    phases = measured["phase_diagnostics"]
    if scenario == "missing":
        del phases["after_gate"]
    elif scenario == "false_bytes":
        phases["before_gate"]["proc_peak_rss_bytes"] = False
    elif scenario == "unexpected_phase":
        phases["failure"] = phases["before_gate"].copy()
    else:
        phases["after_intermediate"]["proc_current_rss_bytes"] = None
    with pytest.raises(ValueError) as caught:
        once.sample_result(measured, parameters, uncompressed_bytes=5_668_612_855,
                           start_mem_available_bytes=12_000_000_000)
    assert caught.value.reason == "measurement_trace_invalid"


@pytest.mark.parametrize("scenario", [
    "success", "nonzero", "terminated", "bad_stdout", "bad_trace", "bad_stderr", "unobserved_stderr",
])
def test_completed_child_result_keeps_execution_and_measurement_separate(scenario):
    """실측 메타·종료·안전 진단만 보고하고 비정상 자식을 샘플 성공으로 만들지 않는다."""
    measured, parameters = _measurement()
    stdout, stderr, code = json.dumps(measured), "", 0
    if scenario == "nonzero":
        code = 1
        stderr = json.dumps({"error_type": "SpillObservationError", "reason": "spill_sample_failed",
                             "phase": "gate", "interrupt_status": "failed", "query_status": "raised",
                             "observer_joined": True, "message": "synthetic-private-value"})
    elif scenario == "terminated":
        code, stdout = -15, ""
    elif scenario == "bad_stdout":
        stdout = "synthetic-private-child-stdout"
    elif scenario == "bad_trace":
        measured["phase_diagnostics"]["after_gate"]["proc_current_rss_bytes"] = 0
        stdout = json.dumps(measured)
    elif scenario == "bad_stderr":
        stderr = "synthetic-private-child-stderr"
    elif scenario == "unobserved_stderr":
        stderr = None
    result = once.completed_child_result(
        subprocess.CompletedProcess(["synthetic-startup"], code, stdout, stderr), parameters,
        uncompressed_bytes=5_668_612_855, start_mem_available_bytes=12_000_000_000,
    )
    assert result["exit_code"] == code
    assert "synthetic-private" not in json.dumps(result)
    if scenario == "success":
        assert result["sample_status"] == "passed_diagnostic_sample"
        assert result["operating_candidate"] is False
    else:
        assert result["sample_status"] is None
        if scenario == "nonzero":
            assert result["failure"]["interrupt_status"] == "failed"
        assert result["process_state"] == ("terminated" if code < 0 else "exited")


@pytest.fixture
def v1_documents():
    """형식 검증만 위한 완전한 synthetic 식별자와 경로를 만든다."""
    def ref(name):
        """합성 파일 참조 형식을 만든다."""
        return {"path": f"/synthetic/{name}", "sha256": "a" * 64}

    receipt = {
        "schema_version": "elp.s1_21.execution_approval.v1", "approval_id": "synthetic-approval",
        "reviewer": "veri", "issued_at_utc": "2026-11-20T08:00:00Z",
        "verdict": "approved_for_single_unpublished_diagnostic_attempt",
        "review_evidence": ref("verdict.md"), "execution_plan": ref("plan.json"),
        "deployment": {"code_root": "/synthetic/code", "base_commit": "b" * 40,
                       "entrypoint": "scripts/resource_calibration_once.py",
                       "files_sha256": {"scripts/resource_calibration_once.py": "c" * 64}},
        "operating_authorization": {"issuer": "alf", "decision_id": "synthetic-decision",
                                    "allowance_id": "synthetic-allowance", "evidence": ref("alf.json")},
        "single_use": {
            "marker_path": "/synthetic/ledger/marker.json", "max_attempts": 1,
            "retained_attempts": [
                {"run_id": "synthetic-old-failure", "result": ref("failure.json"),
                 "classification": "historical_failure", "markers": []},
                {"run_id": "synthetic-stopped", "result": ref("stopped.json"),
                 "classification": "excluded_interrupted_attempt", "markers": [ref("old-marker.json")]},
            ],
        },
    }
    plan = {
        "schema_version": "elp.s1_21.prefix15m_plan.v2", "operation": "prefix_15000000_unpublished_once",
        "allowance_id": "synthetic-allowance", "run_id": "synthetic-new-run",
        "source": {"root": "/synthetic/source", "raw_name": "synthetic.zip", "sha256": "d" * 64},
        "diagnostic_root": "/synthetic/diagnostics/new", "output_fs_anchor": "/synthetic/diagnostics",
        "result_path": "/synthetic/results/new.json",
        "history": {"previous_success": ref("previous-success.json")},
        "parameters": {"prefix_rows": 15_000_000, "batch_rows": 100_000, "threads": 4,
                       "max_output_bytes": 4_793_305_550, "max_spill_bytes": 5_668_612_855,
                       "spill_dir_name": "synthetic-spill"},
        "live_resource_policy": {
            "memory_limit": "floor_start_mem_available_div_2",
            "min_free": "max_output_plus_max_spill_plus_ceil_output_fs_total_div_20",
            "rss_candidate": "peak_le_floor_3_start_available_div_5_not_abort",
        },
    }
    return receipt, plan


def test_v1_schema_shape_validates_without_making_an_approval(v1_documents):
    """올바른 합성 구조를 검증하되 파일이나 실행을 요구하지 않는다."""
    receipt, plan = v1_documents
    assert once.validate_receipt_shape(receipt) is None
    assert once.validate_plan_shape(plan) is None


@pytest.mark.parametrize("field,bad", [
    ("new_key", True), ("attempts", True), ("attempts", 1.0),
    ("approval_id", "synthetic-ok\n"), ("issued", "2026-02-31T00:00:00Z"),
    ("entrypoint", "scripts/../synthetic.py"), ("history", "unknown"),
    ("plan_rows", 15_000_000.0), ("plan_threads", True), ("plan_policy", "synthetic-override"),
    ("plan_v1", "elp.s1_21.prefix15m_plan.v1"), ("plan_history", None),
    ("plan_history_hash", "A" * 64), ("plan_history_path", "synthetic/relative.json"),
])
def test_v1_exact_schema_rejects_invalid_substitution(v1_documents, field, bad):
    """중첩 구조·실제 정수·형식·고정 파라미터를 검증한다."""
    receipt, plan = v1_documents
    check, obj = once.validate_receipt_shape, receipt
    if field == "new_key":
        receipt["approved"] = bad
    elif field == "attempts":
        receipt["single_use"]["max_attempts"] = bad
    elif field == "issued":
        receipt["issued_at_utc"] = bad
    elif field == "entrypoint":
        receipt["deployment"]["entrypoint"] = bad
    elif field == "history":
        receipt["single_use"]["retained_attempts"][0]["classification"] = bad
    elif field.startswith("plan_"):
        check, obj = once.validate_plan_shape, plan
        if field == "plan_policy":
            plan["live_resource_policy"]["rss_candidate"] = bad
        elif field == "plan_v1":
            plan["schema_version"] = bad
            plan.pop("history")
        elif field == "plan_history":
            plan.pop("history")
        elif field in ("plan_history_hash", "plan_history_path"):
            key = "sha256" if field == "plan_history_hash" else "path"
            plan["history"]["previous_success"][key] = bad
        else:
            plan["parameters"]["prefix_rows" if field == "plan_rows" else "threads"] = bad
    else:
        receipt[field] = bad
    with pytest.raises(ValueError):
        check(obj)


@pytest.mark.parametrize("raw", ['{"a":1,"a":2}', '{"a":NaN}', '{"a":1.0}', '{"a":1e3}'])
def test_approval_json_has_separate_integer_only_policy(raw):
    """승인 문서는 부동소수와 중복을 거부하고 측정의 유한 실수는 유지한다."""
    with pytest.raises(ValueError):
        once._decode_json(raw, integers_only=True)
    assert once._decode_json('{"elapsed_seconds":1.25}') == {"elapsed_seconds": 1.25}


def write_synthetic_json(path, value):
    """승인되지 않은 합성 메타데이터에 대해서만 바이트 참조를 만든다."""
    path.write_text(json.dumps(value), encoding="utf-8")
    return {"path": str(path), "sha256": sha256(path.read_bytes()).hexdigest()}


def test_receipt_hash_checked_before_parsing_and_operator_override_rejected(tmp_path, capsys):
    """효과 없는 합성 config에서도 expected pin 우선과 정확 두 키 계약을 지킨다."""
    receipt = tmp_path / "synthetic-invalid-receipt.json"
    receipt.write_text("synthetic-secret-not-json", encoding="utf-8")
    config = tmp_path / "synthetic-config.json"
    payload = {"receipt_path": str(receipt), "expected_receipt_sha256": "a" * 64}
    write_synthetic_json(config, payload)
    assert once.main(["--config", str(config)]) == 1
    channels = capsys.readouterr()
    assert json.loads(channels.err)["reason"] == "receipt_hash_mismatch"
    assert "synthetic-secret" not in channels.err and channels.out == ""
    write_synthetic_json(config, {**payload, "approved": True})
    assert once.main(["--config", str(config)]) == 1
    assert json.loads(capsys.readouterr().err)["reason"] == "configuration_schema_mismatch"
    assert sorted(path.name for path in tmp_path.iterdir()) == [config.name, receipt.name]


@pytest.mark.parametrize("bad_path", ["/synthetic/../synthetic/target", "/synthetic//target", "/synthetic/target/"])
def test_canonical_path_rejects_spelling_aliases(bad_path):
    """중복 구분자·점 경로·끝 구분자를 정규화하여 허용하지 않는다."""
    with pytest.raises(ValueError):
        once.canonical_path(bad_path)


def test_referenced_evidence_cannot_be_symlink_or_hardlink_alias(tmp_path):
    """파일 참조의 symlink 및 기존 증거와 inode가 같은 별칭을 거부한다."""
    evidence = tmp_path / "synthetic-proof.json"
    ref = write_synthetic_json(evidence, {"kind": "synthetic"})
    symlink = tmp_path / "synthetic-symlink.json"
    symlink.symlink_to(evidence)
    hardlink = tmp_path / "synthetic-hardlink.json"
    os.link(evidence, hardlink)
    with pytest.raises(ValueError):
        once.read_pinned_file({**ref, "path": str(symlink)}, reason="review_hash_mismatch")
    with pytest.raises(ValueError):
        once.reject_file_aliases((evidence, hardlink))
    assert once.read_pinned_file(ref, reason="review_hash_mismatch") == evidence.read_bytes()


def _previous_success(source):
    """실제 행 대신 알려진 외삽 값과 같은 합성 5M 메타데이터 레코드를 만든다."""
    previous, *_ = _history()
    before = previous["parameters"]
    before.update(
        source_root=source["root"], raw_name=source["raw_name"], expected_sha256=source["sha256"],
        max_output_bytes=1_615_894_920, max_spill_bytes=0,
        memory_limit_bytes=4_000_000_000, min_free_bytes=5_000_000_000,
    )
    measured = previous["measurement"]
    measured.update(
        source_file_id=source["sha256"], output_bytes=1_065_179_011,
        intermediate_output_bytes=592_955_929, final_output_bytes=472_223_082,
        data_free_bytes=100_000_000_000, observed_spill_max_bytes=0, spill_samples=3,
        duckdb_threads=4, elapsed_seconds=105.25,
        limits={key: before[key] for key in (
            "batch_rows", "threads", "max_output_bytes", "min_free_bytes", "memory_limit_bytes", "max_spill_bytes",
        )},
    )
    return previous


def test_previous_success_exact_forecast_uses_ceil_and_u(v1_documents):
    """5M 기록의 cap 0은 그대로 두고 관측 출력에서 15M 출력 cap을 재계산한다."""
    _, plan = v1_documents
    previous = _previous_success(plan["source"])
    assert once.validate_previous_success(previous, plan)["run_id"] == previous["parameters"]["run_id"]
    assert once.project_output_cap(1_065_179_011, 5_668_612_855) == 4_793_305_550
    assert once.project_output_cap(3, 10) == 10
    assert previous["parameters"]["max_spill_bytes"] == previous["measurement"]["limits"]["max_spill_bytes"] == 0


@pytest.mark.parametrize("scenario,reason", [
    ("status", "historical_status_mismatch"),
    ("source", "previous_success_source_mismatch"),
    ("measurement_source", "historical_measurement_identity_mismatch"),
    ("row_range", "historical_measurement_count_mismatch"),
    ("output_projection", "previous_success_projection_mismatch"),
    ("limits", "previous_success_limits_mismatch"),
    ("spill", "previous_success_resource_mismatch"),
    ("free", "previous_success_resource_mismatch"),
    ("infinite_elapsed", "previous_success_elapsed_invalid"),
    ("full_csv", "historical_measurement_scope_mismatch"),
])
def test_previous_success_rejects_metadata_mismatch(v1_documents, scenario, reason):
    """승인된 참조 구조나 고정 상수와 별개로 5M 실측의 판단 내용을 검증한다."""
    _, plan = v1_documents
    previous = _previous_success(plan["source"])
    measured = previous["measurement"]
    if scenario == "status":
        previous["status"] = "failed_no_retry"
    elif scenario == "source":
        previous["parameters"]["raw_name"] = "synthetic-other.zip"
    elif scenario == "measurement_source":
        measured["source_file_id"] = "f" * 64
    elif scenario == "row_range":
        measured["source_record_no_last"] = 4_999_999
    elif scenario == "output_projection":
        measured["output_bytes"] -= 1
        measured["intermediate_output_bytes"] -= 1
    elif scenario == "limits":
        measured["limits"]["max_spill_bytes"] = False
    elif scenario == "spill":
        measured["observed_spill_max_bytes"] = 1
    elif scenario == "free":
        measured["data_free_bytes"] = None
    elif scenario == "infinite_elapsed":
        measured["elapsed_seconds"] = float("inf")
    elif scenario == "full_csv":
        measured["full_csv_validated"] = True
    with pytest.raises(ValueError) as caught:
        once.validate_previous_success(previous, plan)
    assert caught.value.reason == reason


@pytest.fixture
def synthetic_packet(tmp_path, v1_documents):
    """명시 모형 receipt와 승인 소스 사본만 새 임시 경로에서 만든다."""
    receipt, plan = v1_documents
    project = Path(__file__).resolve().parents[1]
    code = tmp_path / "synthetic-code"
    files = {}
    for name in sorted(once._REQUIRED_DEPLOYMENT - {"deploy/calibration-trust.json"}):
        copy = code / name
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes((project / name).read_bytes())
        files[name] = sha256(copy.read_bytes()).hexdigest()
    receipt["deployment"].update(code_root=str(code), files_sha256=files)
    for name in ("source", "diag", "ledger", "result"):
        (tmp_path / name).mkdir()
    files["deploy/calibration-trust.json"] = install_synthetic_ledger(
        code, tmp_path / "ledger", tmp_path / "source",
    )
    plan["source"].update(root=str(tmp_path / "source"), raw_name="synthetic.zip", sha256="a" * 64)
    plan.update(diagnostic_root=str(tmp_path / "diag/new"), output_fs_anchor=str(tmp_path / "diag"),
                result_path=str(tmp_path / "result/new.json"))
    allowance = receipt["operating_authorization"]["allowance_id"]
    receipt["single_use"]["marker_path"] = str(
        tmp_path / "ledger" / f"allowance-{sha256(allowance.encode('utf-8')).hexdigest()}.json"
    )
    previous = _previous_success(plan["source"])
    previous["parameters"]["diagnostic_root"] = str(tmp_path / "diag/historical-5m")
    # 이 부수 포인터가 존재하지 않아도 검증 시 열지 않는다.
    previous["previous_result"] = str(tmp_path / "synthetic-unbound-1m.json")
    plan["history"]["previous_success"] = write_synthetic_json(tmp_path / "synthetic-5m.json", previous)
    _, failed, stopped, old_marker, authorization = _history()
    original = receipt["single_use"]["retained_attempts"][0]["run_id"]
    stopped["superseded_failed_result"] = old_marker["superseded_failed_result"] = str(tmp_path / f"{original}.json")
    for entry, data in zip(receipt["single_use"]["retained_attempts"], (failed, stopped), strict=True):
        parameters = data["parameters"]
        parameters.update(
            run_id=entry["run_id"], source_root=plan["source"]["root"], raw_name=plan["source"]["raw_name"],
            diagnostic_root=str(tmp_path / "diag" / entry["run_id"]),
        )
        entry["result"] = write_synthetic_json(tmp_path / f'{entry["run_id"]}.json', data)
        if entry["markers"]:
            old_marker["run_id"] = entry["run_id"]
            entry["markers"] = [write_synthetic_json(tmp_path / "ledger/old.json", old_marker)]
    receipt["review_evidence"] = write_synthetic_json(tmp_path / "synthetic-review.json", {"synthetic": True})
    receipt["operating_authorization"]["evidence"] = write_synthetic_json(tmp_path / "synthetic-alf.json", authorization)
    receipt["execution_plan"] = write_synthetic_json(tmp_path / "synthetic-plan.json", plan)
    return code, receipt, plan


def _synthetic_check_only(tmp_path, code, receipt):
    """격리 경로에서 controller의 읽기 전용 진입점만 실행한다."""
    pin = write_synthetic_json(tmp_path / "synthetic-receipt.json", receipt)
    config = tmp_path / "synthetic-config.json"
    write_synthetic_json(config, {"receipt_path": pin["path"], "expected_receipt_sha256": pin["sha256"]})
    return subprocess.run(
        [sys.executable, "-B", str(code / once.CONTROLLER_FILE), "--config", str(config)],
        capture_output=True, text=True, cwd=code,
        env={**os.environ, "PYTHONPATH": str(code), "PYTHONDONTWRITEBYTECODE": "1"}, timeout=10,
    )


def test_v1_packet_check_only_binds_code_without_conferring_authority(tmp_path, synthetic_packet):
    """실제 실행 소스와 plan 바이트는 검산하고 실행 및 claim은 보류한다."""
    code, receipt, plan = synthetic_packet
    output = _synthetic_check_only(tmp_path, code, receipt)
    assert output.returncode == 0, output.stderr
    status = json.loads(output.stdout)
    assert status["receipt_and_plan_shape_verified"] is True
    assert status["approval_semantics_verified"] is False and status["execution_permitted"] is False
    for path in (receipt["single_use"]["marker_path"], plan["diagnostic_root"], plan["result_path"]):
        assert not Path(path).exists()


@pytest.mark.parametrize("scenario,reason", [
    ("missing_lock", "deployment_coverage_mismatch"),
    ("tampered_evidence", "review_hash_mismatch"),
    ("retained_status", "historical_status_mismatch"),
    ("retained_category", "retained_lineage_mismatch"),
    ("old_plan", "plan_schema_mismatch"),
    ("previous_hash", "previous_success_hash_mismatch"),
    ("previous_missing", "referenced_file_unavailable"),
])
def test_v1_packet_rejects_hash_coverage_and_recorded_history_drift(tmp_path, synthetic_packet, scenario, reason):
    """부모 형식과 실제 바이트가 맞아도 과거 계보의 상태가 다르면 읽기 전용으로 거부한다."""
    code, receipt, plan = synthetic_packet
    if scenario == "missing_lock":
        del receipt["deployment"]["files_sha256"]["uv.lock"]
    elif scenario == "tampered_evidence":
        Path(receipt["review_evidence"]["path"]).write_text("synthetic-secret-foreign-review", encoding="utf-8")
    elif scenario == "old_plan":
        plan["schema_version"] = "elp.s1_21.prefix15m_plan.v1"
        plan.pop("history")
        receipt["execution_plan"] = write_synthetic_json(Path(receipt["execution_plan"]["path"]), plan)
    elif scenario in ("previous_hash", "previous_missing"):
        previous = Path(plan["history"]["previous_success"]["path"])
        if scenario == "previous_hash":
            previous.write_text("synthetic-secret-wrong-5m", encoding="utf-8")
        else:
            previous.unlink()
    else:
        entry = receipt["single_use"]["retained_attempts"][0]
        if scenario == "retained_category":
            entry["classification"] = "excluded_interrupted_attempt"
        else:
            path = Path(entry["result"]["path"])
            data = json.loads(path.read_text())
            data["status"] = "running"
            entry["result"] = write_synthetic_json(path, data)
    output = _synthetic_check_only(tmp_path, code, receipt)
    assert output.returncode == 1 and output.stdout == ""
    assert json.loads(output.stderr)["reason"] == reason
    assert "synthetic-secret" not in output.stderr
    for path in (receipt["single_use"]["marker_path"], plan["diagnostic_root"], plan["result_path"]):
        assert not Path(path).exists()


@pytest.fixture
def staged_runtime(tmp_path, synthetic_packet, monkeypatch):
    """격리된 합성 사본에서 이미 검산된 자료와 내부 단계를 따로 시험한다."""
    code, receipt, plan = synthetic_packet
    pin = write_synthetic_json(tmp_path / "synthetic-receipt.json", receipt)
    config = tmp_path / "synthetic-config.json"
    write_synthetic_json(config, {"receipt_path": pin["path"], "expected_receipt_sha256": pin["sha256"]})
    spec = spec_from_file_location("synthetic_once_unit_fixture", code / once.CONTROLLER_FILE)
    module = module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module, module.prepare_run(config), receipt, plan


def test_staged_attempt_observes_resources_after_durable_claim(staged_runtime, monkeypatch):
    """승인 결정 뒤 실행되는 내부 단계의 claim·fsync·live·launch 순서를 확인한다."""
    module, checked, _, plan = staged_runtime
    events = []
    real_fsync = os.fsync

    def fsync(descriptor):
        """새 ledger와 marker의 내구성 완료를 관측한다."""
        fd_path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        real_fsync(descriptor)
        if fd_path == checked.marker_path:
            events.append("marker")
        elif fd_path == checked.marker_path.parent:
            events.append("ledger")

    def observe(parent):
        """합성 live 관측은 marker가 영속화된 뒤만 발생한다."""
        assert events == ["marker", "ledger"]
        events.append("live")
        return 10_000_000_001, 100_000_000_001, 50_000_000_000

    def fake_launch(argv, *, env, cwd):
        """검산된 argv와 mock 자식 수명 피크로 결과 메타데이터를 구성한다."""
        assert events == ["marker", "ledger", "live"]
        events.append("launch")
        options = dict(zip(argv[5::2], argv[6::2], strict=True))
        measured, _ = _measurement()
        for name in measured["limits"]:
            measured["limits"][name] = int(options[f"--{name.replace('_', '-')}"])
        measured.update(run_id=options["--run-id"], code_version=options["--code-version"],
                        source_file_id=options["--expected-sha256"], proc_peak_rss_bytes=6_000_000_001,
                        data_free_bytes=50_000_000_000)
        for sample in measured["phase_diagnostics"].values():
            sample["proc_peak_rss_bytes"] = measured["proc_peak_rss_bytes"]
        return subprocess.CompletedProcess(argv, 0, json.dumps(measured), "")

    monkeypatch.setattr(module.os, "fsync", fsync)
    monkeypatch.setattr(module, "observe_resources", observe)
    monkeypatch.setattr(module, "launch_startup", fake_launch)
    result = module._consume_authorized_attempt(checked)
    assert events == ["marker", "ledger", "live", "launch"]
    assert result["sample_status"] == "passed_diagnostic_sample" and result["operating_candidate"] is False
    assert result["peak_rss_ratio"] == "6000000001/10000000001"
    assert result["allowed_attempt_consumed"] is True and result["marker_state"] == "durable"
    assert json.loads(Path(plan["result_path"]).read_bytes()) == result
    with pytest.raises(ValueError) as caught:
        module._consume_authorized_attempt(checked)
    assert caught.value.reason == "run_path_already_used"
    assert events.count("launch") == 1


@pytest.mark.parametrize("phase", ["marker_file", "marker_parent", "live_low_free", "result_collision"])
def test_staged_attempt_preserves_marker_and_primary_failure(staged_runtime, monkeypatch, phase):
    """부분 claim·live 오류·결과 충돌을 모두 나타내고 실제 launcher는 사용하지 않는다."""
    module, checked, _, _ = staged_runtime
    real_fsync = os.fsync
    calls = []

    def fsync(descriptor):
        """지정한 합성 내구성 단계만 실패시킨다."""
        fd_path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        if ((phase == "marker_file" and fd_path == checked.marker_path)
                or (phase == "marker_parent" and fd_path == checked.marker_path.parent)):
            raise OSError("synthetic-private-fsync")
        real_fsync(descriptor)

    def observe(parent):
        """합성 live 관측값을 반환한다."""
        calls.append("live")
        return 10_000_000_001, 100_000_000_001, 7 if phase == "live_low_free" else 50_000_000_000

    def fake_launch(argv, *, env, cwd):
        """합성 결과 경합을 만들고 승인 runner 형식의 실패만 반환한다."""
        calls.append("launch")
        assert phase == "result_collision"
        checked.result_path.write_text("occupied", encoding="utf-8")
        failure = {"error_type": "SpillObservationError", "reason": "spill_sample_failed", "phase": "gate",
                   "interrupt_status": "failed", "query_status": "raised", "observer_joined": True}
        return subprocess.CompletedProcess(argv, 1, "", json.dumps(failure))

    monkeypatch.setattr(module.os, "fsync", fsync)
    monkeypatch.setattr(module, "observe_resources", observe)
    monkeypatch.setattr(module, "launch_startup", fake_launch)
    result = module._consume_authorized_attempt(checked)
    assert result["allowed_attempt_consumed"] is True and checked.marker_path.is_file()
    assert result["sample_status"] is None and "synthetic-private" not in json.dumps(result)
    if phase.startswith("marker"):
        assert not calls and result["failure"]["phase"] == "claim"
        assert result["marker_state"] == "durability_unconfirmed"
    elif phase == "live_low_free":
        assert calls == ["live"] and result["output_fs_free_bytes_before_launch"] == 7
        assert result["failure"]["reason"] == "data_free_below_minimum"
    else:
        assert calls == ["live", "launch"] and result["result_write_error_type"] == "FileExistsError"
        assert result["failure"]["error_type"] == "SpillObservationError"
        assert result["failure"]["observer_joined"] is True
        assert result["result_write_failure"] == {
            "error_type": "FileExistsError", "phase": "result_persistence", "reason": "result_write_failed",
        }
        assert checked.result_path.read_text(encoding="utf-8") == "occupied"


@pytest.mark.parametrize("scenario,reason", [
    ("startup_bytes", "deployment_hash_mismatch"),
    ("result_exists", "run_path_already_used"),
    ("diagnostic_exists", "run_path_already_used"),
])
def test_staged_attempt_rechecks_changed_preconditions_before_claim(staged_runtime, monkeypatch, scenario, reason):
    """검산 뒤 배포 바이트·출력 이름이 이미 달라지면 marker를 만들지 않는다."""
    module, checked, _, _ = staged_runtime
    if scenario == "startup_bytes":
        (checked.code_root / once.STARTUP_FILE).write_text("synthetic-private-modified", encoding="utf-8")
    elif scenario == "result_exists":
        checked.result_path.write_text("occupied", encoding="utf-8")
    else:
        checked.diagnostic_root.mkdir()
    calls = []

    def forbid(*args, **kwargs):
        """알려진 preflight 변경 뒤에는 자원 관측이나 가짜 기동도 없어야 한다."""
        calls.append(True)
        pytest.fail("preflight 변경 뒤 실행 단계에 진입했습니다")

    monkeypatch.setattr(module, "observe_resources", forbid)
    monkeypatch.setattr(module, "launch_startup", forbid)
    with pytest.raises(ValueError) as caught:
        module._consume_authorized_attempt(checked)
    assert caught.value.reason == reason
    assert not checked.marker_path.exists() and not calls
    if scenario == "result_exists":
        assert checked.result_path.read_text(encoding="utf-8") == "occupied"


def test_staged_concurrent_claim_never_reloads_replaced_plan(staged_runtime, monkeypatch):
    """고정된 메모리 plan으로 동일 marker를 경쟁시키고 승자만 기동한다."""
    module, checked, receipt, bound_plan = staged_runtime
    Path(receipt["execution_plan"]["path"]).write_text(
        json.dumps({**bound_plan, "run_id": "synthetic-replaced-plan"}), encoding="utf-8",
    )
    barrier = Barrier(2, timeout=8)
    original = module.acquire_marker
    calls = []

    def claim(path, payload, *, parent_fd):
        """두 합성 실행자가 실제 O_EXCL 경계에서 경쟁하도록 맞춘다."""
        barrier.wait()
        return original(path, payload, parent_fd=parent_fd)

    def fake_launch(argv, *, env, cwd):
        """검증 시 고정된 인자만 도달했는지 보고 종료를 흉내 낸다."""
        calls.append(argv)
        assert argv[argv.index("--run-id") + 1] == bound_plan["run_id"]
        assert "synthetic-replaced-plan" not in argv
        return subprocess.CompletedProcess(argv, -15, "", "")

    monkeypatch.setattr(module, "acquire_marker", claim)
    monkeypatch.setattr(module, "observe_resources", lambda parent: (12_000_000_000, 100_000_000_001, 50_000_000_000))
    monkeypatch.setattr(module, "launch_startup", fake_launch)
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(module._consume_authorized_attempt, (checked, checked)))
    winner = [result for result in results if result["allowed_attempt_consumed"]]
    loser = [result for result in results if not result["allowed_attempt_consumed"]]
    assert len(winner) == len(loser) == len(calls) == 1
    assert winner[0]["process_state"] == "terminated"
    assert loser[0]["failure"]["reason"] == "allowance_marker_already_used"
    assert json.loads(checked.result_path.read_bytes()) == winner[0]


def _repin_synthetic_receipt(tmp_path, receipt):
    """합성 fixture의 receipt와 별도 pin 파일만 바꾼다."""
    pin = write_synthetic_json(tmp_path / "synthetic-receipt.json", receipt)
    config = tmp_path / "synthetic-config.json"
    write_synthetic_json(config, {"receipt_path": pin["path"], "expected_receipt_sha256": pin["sha256"]})
    return config


def test_public_execute_requires_distinct_project_bootstrap(staged_runtime, tmp_path, monkeypatch, capsys):
    """올바른 합성 receipt라도 프로젝트 신뢰 context 부재를 기동 전에 보고한다."""
    module, checked, receipt, _ = staged_runtime

    def forbid(*args, **kwargs):
        """부트스트랩이 없으면 합성 launcher도 호출하면 안 된다."""
        pytest.fail("프로젝트 ledger 없이 기동했습니다")

    monkeypatch.setattr(module, "launch_startup", forbid)
    trust = json.loads((checked.code_root / "deploy/calibration-trust.json").read_bytes())
    Path(trust["locator_path"]).unlink()
    config = _repin_synthetic_receipt(tmp_path, receipt)
    assert module.main(["--config", str(config), "--execute"]) == 1
    failure = json.loads(capsys.readouterr().err)
    assert (failure["reason"], failure["error_type"]) == ("controller_preflight_failed", "FileNotFoundError")
    assert not checked.marker_path.exists() and not checked.result_path.exists()


def test_public_execute_uses_exact_allowance_slot_and_does_not_accept_reissued_alternate(
    staged_runtime, tmp_path, monkeypatch, capsys,
):
    """고정 슬롯을 소비하고 재발급으로 marker를 바꾸면 같은 root에서도 거부한다."""
    module, checked, receipt, plan = staged_runtime
    ledger = checked.marker_path.parent
    allowance = receipt["operating_authorization"]["allowance_id"]
    marker = ledger / f"allowance-{sha256(allowance.encode('utf-8')).hexdigest()}.json"
    receipt["single_use"]["marker_path"] = str(marker)
    config = _repin_synthetic_receipt(tmp_path, receipt)
    calls = []

    def fake_launch(argv, *, env, cwd):
        """mock 자식의 종료만 기록한다."""
        assert marker.is_file() and not checked.diagnostic_root.exists()
        calls.append(argv)
        return subprocess.CompletedProcess(argv, -15, "", "")

    monkeypatch.setattr(module, "observe_resources", lambda path: (10_000_000_001, 100_000_000_001, 50_000_000_000))
    monkeypatch.setattr(module, "launch_startup", fake_launch)
    assert module.main(["--config", str(config), "--execute"]) == 1
    assert len(calls) == 1 and json.loads(marker.read_bytes())["allowance_id"] == allowance
    assert json.loads(checked.result_path.read_bytes())["process_state"] == "terminated"
    capsys.readouterr()

    receipt["approval_id"] = "synthetic-reissued"
    alternate = ledger / "synthetic-alternate.json"
    receipt["single_use"]["marker_path"] = str(alternate)
    plan["run_id"] = "synthetic-reissued-run"
    plan["diagnostic_root"] = str(checked.diagnostic_root.with_name("synthetic-reissued-diag"))
    plan["result_path"] = str(checked.result_path.with_name("synthetic-reissued-result.json"))
    receipt["execution_plan"] = write_synthetic_json(Path(receipt["execution_plan"]["path"]), plan)
    config = _repin_synthetic_receipt(tmp_path, receipt)
    assert module.main(["--config", str(config), "--execute"]) == 1
    assert json.loads(capsys.readouterr().err)["reason"] == "allowance_marker_path_mismatch"
    assert len(calls) == 1 and not alternate.exists() and not Path(plan["result_path"]).exists()


@pytest.mark.parametrize("kind,reason", [
    ("missing", "trusted_ledger_root_unavailable"),
    ("symlink", "noncanonical_path"),
    ("clone", "unsafe_trusted_ledger_root"),
    ("cleanup", "unsafe_trusted_ledger_root"),
])
def test_trusted_bootstrap_refuses_unsafe_roots(staged_runtime, tmp_path, kind, reason):
    """독립 신뢰 context도 없어졌거나 정리 대상 아래라면 자동 복구하지 않는다."""
    module, checked, _, _ = staged_runtime
    cleanup = ()
    if kind == "missing":
        ledger = tmp_path / "missing-ledger"
    elif kind == "symlink":
        ledger = tmp_path / "ledger-alias"
        ledger.symlink_to(checked.marker_path.parent, target_is_directory=True)
    elif kind == "clone":
        ledger = checked.code_root / "ledger"
        ledger.mkdir()
    else:
        ledger = checked.marker_path.parent
        cleanup = (ledger,)
    with pytest.raises(ValueError) as caught:
        module.verify_allowance_slot(checked, module.TrustedContext(ledger, cleanup_roots=cleanup))
    assert caught.value.reason == reason
    assert not checked.marker_path.exists()
    if kind == "missing":
        assert not ledger.exists()


def test_marker_preserves_primary_and_both_close_errors(tmp_path, monkeypatch):
    """파일 및 부모 fd를 한 번씩만 닫고 원 fsync 예외 객체를 유지한다."""
    marker = tmp_path / "synthetic-one-use.json"
    real_close = os.close
    failure = OSError("synthetic-private-fsync")
    closed = []

    def fsync(fd):
        """첫 파일 동기화에서 주 오류를 발생시킨다."""
        raise failure

    def close(fd):
        """실제 닫기 뒤 fd 역할마다 다른 정리 오류를 발생시킨다."""
        target = Path(os.readlink(f"/proc/self/fd/{fd}"))
        real_close(fd)
        closed.append(target)
        if target == marker:
            raise PermissionError("synthetic-private-file-close")
        raise InterruptedError("synthetic-private-parent-close")

    monkeypatch.setattr(once.os, "fsync", fsync)
    monkeypatch.setattr(once.os, "close", close)
    with pytest.raises(OSError) as caught:
        once.acquire_marker(marker, {"run_id": "synthetic-once"})

    assert caught.value is failure
    assert closed == [marker, marker.parent] and marker.is_file()
    assert once._controller_failure(failure, "claim", "marker_claim_failed")["close_error_types"] == {
        "file": "PermissionError", "parent": "InterruptedError",
    }


def test_result_close_error_keeps_child_failure(staged_runtime, monkeypatch):
    """공유 기록 작성기의 close 오류는 기존 자식 보고를 덮지 않는다."""
    module, checked, _, _ = staged_runtime
    real_close = os.close

    def close(fd):
        """새 결과 파일을 닫은 직후에만 정리 예외를 발생시킨다."""
        target = Path(os.readlink(f"/proc/self/fd/{fd}"))
        real_close(fd)
        if target == checked.result_path:
            raise PermissionError("synthetic-private-result-close")

    def fake_launch(argv, *, env, cwd):
        """안전 진단 JSON을 가진 합성 자식 실패를 반환한다."""
        failure = {"error_type": "SpillObservationError", "reason": "spill_sample_failed", "phase": "gate"}
        return subprocess.CompletedProcess(argv, 1, "", json.dumps(failure))

    monkeypatch.setattr(module.os, "close", close)
    monkeypatch.setattr(module, "observe_resources", lambda _: (12_000_000_000, 100_000_000_001, 50_000_000_000))
    monkeypatch.setattr(module, "launch_startup", fake_launch)
    result = module._consume_authorized_attempt(checked)
    assert result["allowed_attempt_consumed"] is True and checked.result_path.is_file()
    assert result["failure"]["error_type"] == "SpillObservationError"
    assert result["result_write_failure"]["close_error_types"] == {"file": "PermissionError"}
    assert "synthetic-private-result-close" not in json.dumps(result)


def test_claim_unknown_probe_error_preserves_open_failure(staged_runtime, monkeypatch):
    """생성 응답과 재조회가 모두 실패하면 미소진으로 단정하지 않는다."""
    module, checked, _, _ = staged_runtime
    real_open, real_stat = os.open, os.stat
    calls = []
    opening_failed = False

    def open_path(path, flags, *args, **kwargs):
        """합성 marker 원자 생성 실패를 흉내 낸다."""
        nonlocal opening_failed
        if path == checked.marker_path.name and flags & os.O_EXCL:
            opening_failed = True
            raise InterruptedError("synthetic-private-open")
        return real_open(path, flags, *args, **kwargs)

    def stat(path, *args, **kwargs):
        """실패 이후 같은 root FD에서 marker 상태를 볼 수 없는 경계를 만든다."""
        if opening_failed and path == checked.marker_path.name and kwargs.get("dir_fd") is not None:
            raise PermissionError("synthetic-private-probe")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(module.os, "open", open_path)
    monkeypatch.setattr(module.os, "stat", stat)
    monkeypatch.setattr(module, "observe_resources", lambda _: calls.append("live"))
    monkeypatch.setattr(module, "launch_startup", lambda *args, **kwargs: calls.append("launch"))
    result = module._consume_authorized_attempt(checked)
    assert not calls and not checked.result_path.exists()
    assert result["allowed_attempt_consumed"] is None and result["marker_state"] == "unknown"
    assert result["failure"]["error_type"] == "InterruptedError"
    assert result["failure"]["marker_path_exists"] is None
    assert result["failure"]["marker_path_probe_error_type"] == "PermissionError"
    assert "synthetic-private" not in json.dumps(result)


def test_c2_public_execute_keeps_inconsistent_sample_success_and_consumes_marker(
    staged_runtime, tmp_path, monkeypatch, capsys,
):
    """모순된 수명 피크로도 샘플을 저장하고 같은 허용으로 두 번째 기동을 막는다."""
    module, checked, receipt, _ = staged_runtime
    ledger = checked.marker_path.parent
    allowance = receipt["operating_authorization"]["allowance_id"]
    marker = ledger / f"allowance-{sha256(allowance.encode('utf-8')).hexdigest()}.json"
    receipt["single_use"]["marker_path"] = str(marker)
    config = _repin_synthetic_receipt(tmp_path, receipt)
    calls = []

    def fake_launch(argv, *, env, cwd):
        """단계 피크 8GB와 최종 피크 1B를 가진 합성 결과를 반환한다."""
        calls.append(argv)
        options = dict(zip(argv[5::2], argv[6::2], strict=True))
        measured, _ = _measurement()
        for key in measured["limits"]:
            measured["limits"][key] = int(options[f"--{key.replace('_', '-')}"])
        measured.update(run_id=options["--run-id"], code_version=options["--code-version"],
                        source_file_id=options["--expected-sha256"], proc_peak_rss_bytes=1,
                        data_free_bytes=50_000_000_000)
        return subprocess.CompletedProcess(argv, 0, json.dumps(measured), "")

    monkeypatch.setattr(module, "observe_resources", lambda _: (12_000_000_000, 100_000_000_001, 50_000_000_000))
    monkeypatch.setattr(module, "launch_startup", fake_launch)
    arguments = ["--config", str(config), "--execute"]
    assert module.main(arguments) == 0
    result = json.loads(capsys.readouterr().out)
    assert json.loads(checked.result_path.read_bytes()) == result
    assert result["sample_status"] == "passed_diagnostic_sample"
    assert result["peak_rss_bytes"] == 8_000_000_000 and result["peak_rss_ratio"] == "2/3"
    assert result["operating_candidate"] is False
    assert set(result["candidate_exclusion_reasons"]) == {
        "peak_rss_over_60pct_start_available", "rss_observations_inconsistent",
    }
    assert result["measurement"]["proc_peak_rss_bytes"] == 1
    assert result["allowed_attempt_consumed"] is True and result["automatic_retry"] is False
    assert marker.is_file() and not checked.diagnostic_root.exists()
    assert module.main(arguments) == 1 and len(calls) == 1


def test_a5_directory_walk_preserves_open_failure_across_close_failure(tmp_path, monkeypatch):
    """경로 성분 열기 실패와 검증 부모 close 실패가 겹쳐도 최초 오류를 유지한다."""
    observed = tmp_path.stat()
    real_close = os.close
    closed = []

    def close(fd):
        """합성 부모 FD를 실제 닫은 뒤 반환 오류를 한 번 주입한다."""
        info = os.fstat(fd)
        real_close(fd)
        if (info.st_dev, info.st_ino) == (observed.st_dev, observed.st_ino):
            closed.append(fd)
            raise PermissionError("synthetic-private-parent-close")

    monkeypatch.setattr(os, "close", close)
    with pytest.raises(FileNotFoundError):
        with once._open_directory_path(tmp_path / "missing"):
            pytest.fail("없는 합성 디렉터리가 열렸습니다")
    assert len(closed) == 1

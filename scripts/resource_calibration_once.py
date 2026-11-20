"""15M 일회성 controller의 역사·한도·표식 계약을 검증한다."""

import argparse
import builtins
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
import errno
from fractions import Fraction
from hashlib import sha256
from importlib.machinery import PathFinder
import json
import math
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
from threading import Lock
from types import ModuleType, SimpleNamespace


PREFIX_ROWS = 15_000_000
PREVIOUS_ROWS = 5_000_000
BATCH_ROWS = 100_000
THREADS = 4
UNCOMPRESSED_BYTES = 5_668_612_855
PREVIOUS_OUTPUT_CAP = 4_793_305_550
STOPPED_STATUS = "aborted_new_verification_precondition_received"
APPROVED_RUNNER_COMMIT = "04d80357d8d8256450c54d0e40236b3bbaff1672"
RUNNER_FILE = "scripts/resource_calibration.py"
STARTUP_FILE = "scripts/resource_calibration_start.py"
APPROVED_SOURCE_SHA256 = {
    RUNNER_FILE: "44426b9c934d74f4295453317e8ab22f5ae6a959e15a75cee7c57c2988c22bd7",
    STARTUP_FILE: "6ca4fc1f27754c25fcf2c624040de4547838ed5fdf80a1cd33f46e35821a3a14",
}
CONTROLLER_FILE = "scripts/resource_calibration_once.py"
_LEDGER_COMMON_FILE = "scripts/resource_calibration_ledger.py"
_LEDGER_LOADER_FILE = "scripts/resource_calibration_ledger_loader.py"
_LEDGER_TRUST_FILE = "deploy/calibration-trust.json"
_APPROVED_LEDGER_SHA256 = {
    # Veri A6 B 구성요소 판정의 승인 바이트에 고정한다.
    _LEDGER_COMMON_FILE: "31c0350e9c2d257a1274165ef10d24272db6de04697578e01f712246f37786ba",
    _LEDGER_LOADER_FILE: "d3488bcbf2c3aaf2333cf0a87ee0b6fecbc5fc71e59e1fe91be81bb7e7ead7e0",
}
_PROJECT_MODULES = {
    "ingest": (
        "archive", "bronze_classification", "bronze_output", "gzip_archive", "identity", "intermediate",
        "pipeline", "records", "resource_budget", "run_execution", "split_gate",
    ),
    "lake_io": (
        "bronze_runs", "datasets", "local", "lock", "policy", "raw_reader", "run_budget",
        "run_claims", "staging_reader", "staging_stats",
    ),
}
_REQUIRED_DEPLOYMENT = frozenset((
    CONTROLLER_FILE, STARTUP_FILE, RUNNER_FILE, "pyproject.toml", "uv.lock",
    _LEDGER_TRUST_FILE, _LEDGER_COMMON_FILE, _LEDGER_LOADER_FILE,
    *(f"src/{package}/{name}.py" for package, modules in _PROJECT_MODULES.items()
      for name in ("__init__", *modules)),
))
_LOADED_CONTROLLER_CODE = sys._getframe().f_code
_LAUNCH_PARAMETERS = (
    "source_root", "diagnostic_root", "raw_name", "expected_sha256", "prefix_rows", "run_id",
    "code_version", "batch_rows", "memory_limit_bytes", "max_spill_bytes", "max_output_bytes",
    "min_free_bytes", "threads", "spill_dir_name",
)
_SHA256 = re.compile(r"[0-9a-f]{64}")
_REVISION = re.compile(r"[0-9a-f]{40}")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.=-]*")
_APPROVAL_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_ABSOLUTE_TEXT = re.compile(r"/[^\x00]+")
_RELATIVE_FILE = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*")
_ZIP_BASENAME = re.compile(r"[A-Za-z0-9_.-]+[.]zip")
_SPILL_NAME = re.compile(r"[A-Za-z0-9_-]+")
_ISSUANCE_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?Z")
_RESOURCE_POLICY = {
    "memory_limit": "floor_start_mem_available_div_2",
    "min_free": "max_output_plus_max_spill_plus_ceil_output_fs_total_div_20",
    "rss_candidate": "peak_le_floor_3_start_available_div_5_not_abort",
}
_TYPE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_FRAME_NAME = re.compile(r"[A-Za-z0-9_.<>-]{1,128}")
_UTC = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?\+00:00")
_LIMIT_FIELDS = ("batch_rows", "threads", "max_output_bytes", "min_free_bytes", "memory_limit_bytes", "max_spill_bytes")
_SPILL_REASONS = ("spill_sample_failed", "spill_cap_exceeded", "free_bytes_below_minimum",
                  "spill_directory_invalid", "spill_file_invalid")
_CHILD_REASONS = (
    *_SPILL_REASONS, "argument_validation", "prefix_too_short", "raw_integrity_failed", "interrupted",
    "execution_failed", "runner_optimized_mode", "runner_pin_missing", "runner_pin_invalid",
    "runner_origin_mismatch", "runner_sha256_mismatch", "runner_dependency_mismatch",
    "runner_cached_module", "runner_pin_check_failed", "runner_dependency_import_failed",
)
_PHASES = ("argument_validation", "preflight", "intermediate", "split", "gate", "finalize", "unknown")
_RSS_PHASES = ("after_intermediate", "after_split", "before_gate", "after_gate", "failure")
_SAMPLE_STEPS = ("spill_root_lstat", "spill_scan", "spill_file_lstat", "spill_cap_check", "disk_usage", "free_floor_check")


@dataclass(frozen=True)
class HistoricalInputs:
    """서로 대조한 과거 기록에서 새 preflight에 넘길 메타데이터."""

    source_root: str
    raw_name: str
    source_sha256: str
    previous_code_version: str
    previous_runner_sha256: str
    uncompressed_bytes: int
    previous_output_cap: int
    previous_run_id: str
    failed_run_id: str
    stopped_run_id: str
    authorization_delivery: str


@dataclass(frozen=True)
class ReceiptPreflight:
    """실제 바이트와 구조가 확인된 자료를 담지만 실행 자격은 부여하지 않는다."""

    receipt_sha256: str
    receipt: dict
    plan: dict
    code_root: Path
    marker_path: Path
    diagnostic_root: Path
    output_fs_anchor: Path
    result_path: Path
    previous_success: dict
    retained_documents: tuple[dict, ...]
    ledger_sources: tuple[bytes, bytes] = ()


@dataclass(frozen=True)
class TrustedContext:
    """이번 호출에서 검증한 ledger 디렉터리와 보호 경계를 담는다."""

    trusted_ledger_root: Path | str
    cleanup_roots: tuple[Path | str, ...] = ()
    root_fd: int | None = None


# 설치는 같은 호출의 allowance 대조 구간에 한정한다.
_PROJECT_TRUSTED_CONTEXT: TrustedContext | None = None
_CONTEXT_LOCK = Lock()
_LEDGER_PROTECTION_FIELDS = ("protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots")


class _ControllerError(ValueError):
    """원문 없이 고정 사유와 단계만 전달하는 controller 오류."""

    def __init__(self, reason, phase="preflight"):
        super().__init__("일회성 controller 검증에 실패했습니다")
        self.reason = reason
        self.phase = phase


def _require(condition, reason):
    """최적화 모드에서도 같은 명시적 실패 경계를 유지한다."""
    if not condition:
        raise _ControllerError(reason)


def _int(value, minimum=0):
    """bool과 누락값을 규모·바이트 정수로 허용하지 않는다."""
    return type(value) is int and value >= minimum


def _valid_sha256(value):
    """승인 기록의 해시 형식을 검사한다."""
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _exact_fields(obj, names, reason):
    """중첩 JSON 객체에서 누락·추가 필드를 명시적으로 거부한다."""
    _require(type(obj) is dict and obj.keys() == set(names), reason)


def _fixed_values(obj, expected, reason):
    """상수의 값과 타입을 모두 대조해 bool과 float를 int로 허용하지 않는다."""
    _require(all(type(obj.get(key)) is type(value) and obj[key] == value
                 for key, value in expected.items()), reason)


def _file_reference(reference, reason):
    """v1 증거 참조의 구조만 검증한다. 실제 파일과 의미는 별도로 확인한다."""
    _exact_fields(reference, ("path", "sha256"), reason)
    _require(_matches(reference["path"], _ABSOLUTE_TEXT) is not None
             and _valid_sha256(reference["sha256"]), reason)


def _relative_file(value):
    """배포 map에 허용되는 상대 파일명과 점 경로 금지를 적용한다."""
    return _matches(value, _RELATIVE_FILE) is not None and not any(
        part in (".", "..") for part in value.split("/")
    )


def validate_receipt_shape(receipt):
    """receipt v1 exact 구조를 검증한다. 형식 통과는 실행 허용이 아니다."""
    reason = "receipt_schema_mismatch"
    _exact_fields(receipt, (
        "schema_version", "approval_id", "reviewer", "issued_at_utc", "verdict",
        "review_evidence", "deployment", "execution_plan", "operating_authorization", "single_use",
    ), reason)
    _fixed_values(receipt, {
        "schema_version": "elp.s1_21.execution_approval.v1", "reviewer": "veri",
        "verdict": "approved_for_single_unpublished_diagnostic_attempt",
    }, reason)
    _require(_matches(receipt["approval_id"], _APPROVAL_ID) is not None
             and _matches(receipt["issued_at_utc"], _ISSUANCE_TIME) is not None, reason)
    try:
        datetime.fromisoformat(receipt["issued_at_utc"])
    except ValueError as error:
        raise _ControllerError(reason) from error
    for key in ("review_evidence", "execution_plan"):
        _file_reference(receipt[key], reason)

    deployment = receipt["deployment"]
    _exact_fields(deployment, ("code_root", "base_commit", "entrypoint", "files_sha256"), reason)
    files = deployment["files_sha256"]
    _require(_matches(deployment["code_root"], _ABSOLUTE_TEXT) is not None
             and _matches(deployment["base_commit"], _REVISION) is not None
             and _relative_file(deployment["entrypoint"])
             and type(files) is dict and bool(files)
             and all(_relative_file(name) and _valid_sha256(digest) for name, digest in files.items()), reason)

    authorization = receipt["operating_authorization"]
    _exact_fields(authorization, ("issuer", "decision_id", "allowance_id", "evidence"), reason)
    _fixed_values(authorization, {"issuer": "alf"}, reason)
    _require(all(_matches(authorization[key], _APPROVAL_ID) is not None
                 for key in ("decision_id", "allowance_id")), reason)
    _file_reference(authorization["evidence"], reason)

    single_use = receipt["single_use"]
    _exact_fields(single_use, ("marker_path", "max_attempts", "retained_attempts"), reason)
    _fixed_values(single_use, {"max_attempts": 1}, reason)
    retained = single_use["retained_attempts"]
    _require(_matches(single_use["marker_path"], _ABSOLUTE_TEXT) is not None
             and type(retained) is list and bool(retained), reason)
    for entry in retained:
        _exact_fields(entry, ("run_id", "result", "classification", "markers"), reason)
        _require(_matches(entry["run_id"], _APPROVAL_ID) is not None
                 and _choice(entry["classification"], ("historical_failure", "excluded_interrupted_attempt")) is not None
                 and type(entry["markers"]) is list, reason)
        _file_reference(entry["result"], reason)
        for marker in entry["markers"]:
            _file_reference(marker, reason)


def validate_plan_shape(plan):
    """실행 plan v2의 실제 정수와 고정 범위·자원 정책을 검증한다."""
    reason = "plan_schema_mismatch"
    _exact_fields(plan, (
        "schema_version", "operation", "allowance_id", "run_id", "source", "diagnostic_root",
        "output_fs_anchor", "result_path", "parameters", "live_resource_policy", "history",
    ), reason)
    _fixed_values(plan, {
        "schema_version": "elp.s1_21.prefix15m_plan.v2", "operation": "prefix_15000000_unpublished_once",
    }, reason)
    _require(all(_matches(plan[key], _APPROVAL_ID) is not None for key in ("allowance_id", "run_id"))
             and all(_matches(plan[key], _ABSOLUTE_TEXT) is not None
                     for key in ("diagnostic_root", "output_fs_anchor", "result_path")), reason)
    source = plan["source"]
    _exact_fields(source, ("root", "raw_name", "sha256"), reason)
    _require(_matches(source["root"], _ABSOLUTE_TEXT) is not None
             and _matches(source["raw_name"], _ZIP_BASENAME) is not None
             and _valid_sha256(source["sha256"]), reason)
    constants = {
        "prefix_rows": PREFIX_ROWS, "batch_rows": BATCH_ROWS, "threads": THREADS,
        "max_output_bytes": PREVIOUS_OUTPUT_CAP, "max_spill_bytes": UNCOMPRESSED_BYTES,
    }
    parameters = plan["parameters"]
    _exact_fields(parameters, (*constants, "spill_dir_name"), reason)
    _fixed_values(parameters, constants, reason)
    _require(_matches(parameters["spill_dir_name"], _SPILL_NAME) is not None, reason)
    _exact_fields(plan["live_resource_policy"], _RESOURCE_POLICY, reason)
    _fixed_values(plan["live_resource_policy"], _RESOURCE_POLICY, reason)
    _exact_fields(plan["history"], ("previous_success",), reason)
    _file_reference(plan["history"]["previous_success"], reason)


def calculate_limits(*, previous_output_cap, uncompressed_bytes, fs_total_bytes, mem_available_bytes):
    """최초 출력 cap을 유지하고 U, 파일시스템 5% 올림, 시작 메모리 절반을 계산한다."""
    _require(all(_int(value, 1) for value in (previous_output_cap, uncompressed_bytes, fs_total_bytes))
             and _int(mem_available_bytes, 2), "invalid_resource_observation")
    return {
        "batch_rows": BATCH_ROWS, "threads": THREADS, "max_output_bytes": previous_output_cap,
        "max_spill_bytes": uncompressed_bytes,
        "min_free_bytes": previous_output_cap + uncompressed_bytes + (fs_total_bytes + 19) // 20,
        "memory_limit_bytes": mem_available_bytes // 2,
    }


def parse_mem_available(lines):
    """Linux MemAvailable의 KiB 관측을 바이트로 바꾸며 부재·중복·오류를 거부한다."""
    matches = [line.split() for line in lines if line.startswith("MemAvailable:")]
    _require(len(matches) == 1 and len(matches[0]) == 3, "invalid_memavailable")
    _, value, unit = matches[0]
    _require(unit == "kB" and value.isascii() and value.isdecimal() and int(value) > 0, "invalid_memavailable")
    return int(value) * 1024


def _history_parameters(document, rows, status):
    """각 역사 문서의 상태·범위·미게시 표시와 공통 파라미터를 검증한다."""
    _require(type(document) is dict and document.get("status") == status, "historical_status_mismatch")
    _require(document.get("publication_requested") is False
             and document.get("member_crc_or_full_csv_certified") is False, "historical_scope_mismatch")
    parameters = document.get("parameters")
    _require(type(parameters) is dict, "historical_parameters_missing")
    for key, expected in (("prefix_rows", rows), ("batch_rows", BATCH_ROWS), ("threads", THREADS)):
        _require(_int(parameters.get(key)) and parameters[key] == expected, "historical_parameters_mismatch")
    for key in ("raw_name", "run_id"):
        value = parameters.get(key)
        _require(type(value) is str and _NAME.fullmatch(value) is not None, "historical_identifier_invalid")
    _require(type(parameters.get("source_root")) is str and parameters["source_root"].startswith("/")
             and _valid_sha256(parameters.get("expected_sha256")), "historical_source_invalid")
    revision = parameters.get("code_version")
    _require(type(revision) is str and _REVISION.fullmatch(revision) is not None
             and _valid_sha256(document.get("runner_sha256")), "historical_code_invalid")
    return parameters


def _previous_measurement(previous, before):
    """5M 측정의 신원, 논리 범위, U와 표본 검증 범위를 확인한다."""
    measured = previous.get("measurement")
    _require(type(measured) is dict, "historical_measurement_missing")
    for key, expected in (
        ("run_id", before["run_id"]), ("code_version", before["code_version"]),
        ("source_file_id", before["expected_sha256"]),
    ):
        _require(measured.get(key) == expected, "historical_measurement_identity_mismatch")
    for key, expected in (
        ("prefix_rows", PREVIOUS_ROWS), ("source_records", PREVIOUS_ROWS),
        ("source_record_no_first", 1), ("source_record_no_last", PREVIOUS_ROWS),
        ("member_uncompressed_bytes", UNCOMPRESSED_BYTES),
    ):
        _require(_int(measured.get(key)) and measured[key] == expected, "historical_measurement_count_mismatch")
    _require(_int(measured.get("bronze_rows")) and _int(measured.get("quarantine_rows"))
             and measured["bronze_rows"] + measured["quarantine_rows"] == PREVIOUS_ROWS,
             "historical_measurement_count_mismatch")
    _require(measured.get("raw_container_sha256_verified") is True and measured.get("full_csv_validated") is False
             and measured.get("full_member_crc_validated") is False, "historical_measurement_scope_mismatch")
    return measured


def project_output_cap(previous_output_bytes, uncompressed_bytes):
    """5M 관측 출력 × (15M/5M) × 3/2를 정확히 올림하고 U로 제한한다."""
    _require(_int(previous_output_bytes, 1) and _int(uncompressed_bytes, 1), "invalid_output_projection")
    scaled = Fraction(previous_output_bytes * PREFIX_ROWS * 3, PREVIOUS_ROWS * 2)
    ceiling = (scaled.numerator + scaled.denominator - 1) // scaled.denominator
    return min(ceiling, uncompressed_bytes)


def validate_previous_success(previous, plan):
    """plan에 pin된 5M만 검증하고 당시 예산, 관측과 새 출력 산식의 결속을 확인한다."""
    before = _history_parameters(previous, PREVIOUS_ROWS, "passed_diagnostic_sample")
    _require((before["source_root"], before["raw_name"], before["expected_sha256"])
             == (plan["source"]["root"], plan["source"]["raw_name"], plan["source"]["sha256"])
             and before["run_id"] != plan["run_id"], "previous_success_source_mismatch")
    measured = _previous_measurement(previous, before)
    limits = measured.get("limits")
    _require(type(limits) is dict and set(limits) == set(_LIMIT_FIELDS), "previous_success_limits_mismatch")
    for key in _LIMIT_FIELDS:
        minimum = 0 if key in ("min_free_bytes", "max_spill_bytes") else 1
        _require(_int(before.get(key), minimum) and _int(limits[key], minimum)
                 and limits[key] == before[key], "previous_success_limits_mismatch")
    _require(limits["max_spill_bytes"] == 0, "previous_success_limits_mismatch")
    for key in ("intermediate_output_bytes", "final_output_bytes", "output_bytes", "spill_samples"):
        _require(_int(measured.get(key), 1), "previous_success_resource_mismatch")
    _fixed_values(measured, {"observed_spill_max_bytes": 0, "duckdb_threads": THREADS},
                  "previous_success_resource_mismatch")
    _require(measured["intermediate_output_bytes"] + measured["final_output_bytes"] == measured["output_bytes"]
             and measured["output_bytes"] <= limits["max_output_bytes"]
             and _int(measured.get("data_free_bytes")) and measured["data_free_bytes"] >= limits["min_free_bytes"],
             "previous_success_resource_mismatch")
    elapsed = measured.get("elapsed_seconds")
    _require(_int(elapsed, 1) or (type(elapsed) is float and math.isfinite(elapsed) and elapsed > 0),
             "previous_success_elapsed_invalid")
    projected = project_output_cap(measured["output_bytes"], measured["member_uncompressed_bytes"])
    _require(projected == PREVIOUS_OUTPUT_CAP == plan["parameters"]["max_output_bytes"]
             and measured["member_uncompressed_bytes"] == plan["parameters"]["max_spill_bytes"],
             "previous_success_projection_mismatch")
    return before


def validate_history(previous, failed, stopped, old_marker, authorization):
    """5M 성공, 최초 cap 0 실패, U 중단, 기존 표식과 Alf의 새 1회 제외 대상을 대조한다."""
    before = _history_parameters(previous, PREVIOUS_ROWS, "passed_diagnostic_sample")
    first = _history_parameters(failed, PREFIX_ROWS, "failed_no_retry")
    aborted = _history_parameters(stopped, PREFIX_ROWS, STOPPED_STATUS)
    for key in ("source_root", "raw_name", "expected_sha256", "code_version"):
        _require(before[key] == first[key] == aborted[key], "historical_source_or_code_mismatch")
    run_ids = {before["run_id"], first["run_id"], aborted["run_id"]}
    _require(len(run_ids) == 3 and previous["runner_sha256"] == failed["runner_sha256"]
             == stopped.get("runner_v1_sha256"), "historical_identity_mismatch")
    measured = _previous_measurement(previous, before)
    for parameters, spill in ((first, 0), (aborted, UNCOMPRESSED_BYTES)):
        _require(_int(parameters.get("max_output_bytes")) and parameters["max_output_bytes"] == PREVIOUS_OUTPUT_CAP
                 and _int(parameters.get("max_spill_bytes")) and parameters["max_spill_bytes"] == spill,
                 "historical_cap_mismatch")
    termination = stopped.get("termination")
    _require(type(termination) is dict and type(termination.get("exit_code")) is int
             and termination["exit_code"] == -15 and termination.get("source") == "process.kill"
             and stopped.get("automatic_retry") is False, "operator_stop_unverified")
    reference = stopped.get("superseded_failed_result")
    _require(type(old_marker) is dict and old_marker.get("run_id") == aborted["run_id"]
             and type(reference) is str and reference.startswith("/")
             and old_marker.get("superseded_failed_result") == reference, "historical_marker_mismatch")
    _require(type(authorization) is dict and authorization.get("decision_owner") == "Alf"
             and _int(authorization.get("new_authorized_attempt_count"), 1)
             and authorization["new_authorized_attempt_count"] == 1
             and authorization.get("excluded_incomplete_run") == aborted["run_id"]
             and authorization.get("excluded_incomplete_run_status") == STOPPED_STATUS
             and authorization.get("old_marker_preserved") is True
             and _valid_sha256(authorization.get("decision_source_completed_delivery")),
             "alf_authorization_mismatch")
    return HistoricalInputs(
        source_root=before["source_root"], raw_name=before["raw_name"], source_sha256=before["expected_sha256"],
        previous_code_version=before["code_version"], previous_runner_sha256=previous["runner_sha256"],
        uncompressed_bytes=measured["member_uncompressed_bytes"], previous_output_cap=first["max_output_bytes"],
        previous_run_id=before["run_id"], failed_run_id=first["run_id"], stopped_run_id=aborted["run_id"],
        authorization_delivery=authorization["decision_source_completed_delivery"],
    )


def acquire_marker(path, payload, *, parent_fd=None):
    """새 표식을 배타 생성하고 성공 또는 부분 실패 뒤에도 제거하거나 재사용하지 않는다."""
    _write_new_record(path, payload, parent_fd=parent_fd)


def _write_new_record(path, payload, *, parent_fd=None):
    """기존 부모 디스크립터 아래에서 파일을 배타 생성하고 두 단계로 동기화한다."""
    encoded = (json.dumps(payload, ensure_ascii=False, allow_nan=False, sort_keys=True) + "\n").encode("utf-8")
    parent = descriptor = None
    created = False
    primary = None
    close_errors = {}
    try:
        parent = (os.dup(parent_fd) if parent_fd is not None else os.open(
            path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
        ))
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
        # 생성 호출의 응답을 받기 전에는 이 호출의 생성 여부를 확정할 수 없다.
        created = None
        try:
            descriptor = os.open(path.name, flags, 0o600, dir_fd=parent)
        except FileExistsError:
            created = False
            raise
        created = True
        pending = memoryview(encoded)
        while pending:
            written = os.write(descriptor, pending)
            if written == 0:
                raise OSError("record_write_no_progress")
            pending = pending[written:]
        os.fsync(descriptor)
    except (Exception, KeyboardInterrupt) as error:
        primary = error
    finally:
        # close 오류 뒤에는 fd 번호가 재사용될 수 있으므로 각 fd는 한 번만 닫는다.
        # 파일 단계가 모두 끝난 경우에만 부모 디렉터리를 동기화한다.
        for role, fd in (("file", descriptor), ("parent", parent)):
            if fd is None:
                continue
            if role == "parent" and primary is None:
                try:
                    os.fsync(fd)
                except (Exception, KeyboardInterrupt) as error:
                    primary = error
            try:
                os.close(fd)
            except (Exception, KeyboardInterrupt) as error:
                close_errors[role] = _error_type(error)
                if primary is None:
                    primary = error
    if primary is not None:
        # 모든 정리를 끝낸 뒤 생성 사실과 정리 오류를 주 예외 객체에 함께 전달한다.
        primary.exclusive_record_created = created
        primary.record_close_error_types = close_errors
        raise primary


def validate_measurement(measured, parameters, *, uncompressed_bytes):
    """승인된 runner의 샘플 신원·범위·합계·실측 한도를 검증한다."""
    _require(type(measured) is dict and type(parameters) is dict, "measurement_missing")
    for key, expected in (
        ("run_id", parameters.get("run_id")), ("code_version", parameters.get("code_version")),
        ("source_file_id", parameters.get("expected_sha256")),
    ):
        _require(type(expected) is str and bool(expected) and measured.get(key) == expected,
                 "measurement_identity_mismatch")
    _require(_valid_sha256(measured.get("source_file_id")), "measurement_identity_mismatch")
    for key, expected in (
        ("prefix_rows", PREFIX_ROWS), ("source_records", PREFIX_ROWS),
        ("source_record_no_first", 1), ("source_record_no_last", PREFIX_ROWS),
        ("member_uncompressed_bytes", uncompressed_bytes), ("duckdb_threads", THREADS),
    ):
        _require(_int(measured.get(key), 1) and measured[key] == expected, "measurement_range_mismatch")
    _require(_int(measured.get("bronze_rows")) and _int(measured.get("quarantine_rows"))
             and measured["bronze_rows"] + measured["quarantine_rows"] == PREFIX_ROWS,
             "measurement_count_mismatch")
    for key, expected in (
        ("raw_container_sha256_verified", True), ("full_csv_validated", False),
        ("full_member_crc_validated", False), ("spill_absolute_peak_guaranteed", False),
    ):
        _require(measured.get(key) is expected, "measurement_scope_mismatch")
    _require(measured.get("published", False) is False
             and measured.get("publication_requested", False) is False, "measurement_scope_mismatch")
    _require(measured.get("output_budget_scope") == "completed_write_checkpoints"
             and measured.get("memory_limit_scope") == "duckdb_gate"
             and measured.get("proc_peak_rss_scope") == "process_lifetime"
             and measured.get("spill_sample_interval_seconds") == 0.05, "measurement_scope_mismatch")

    limits = measured.get("limits")
    _require(type(limits) is dict, "measurement_limits_missing")
    for key in _LIMIT_FIELDS:
        expected = parameters.get(key)
        _require(_int(expected, 1) and _int(limits.get(key), 1) and limits[key] == expected,
                 "measurement_limits_mismatch")
    for key in ("intermediate_output_bytes", "final_output_bytes", "output_bytes", "data_free_bytes",
                "proc_peak_rss_bytes", "spill_samples"):
        _require(_int(measured.get(key), 1), "measurement_value_missing")
    _require(_int(measured.get("observed_spill_max_bytes")), "measurement_value_missing")
    _require(measured["intermediate_output_bytes"] + measured["final_output_bytes"] == measured["output_bytes"]
             and measured["output_bytes"] <= limits["max_output_bytes"]
             and measured["data_free_bytes"] >= limits["min_free_bytes"]
             and measured["observed_spill_max_bytes"] <= limits["max_spill_bytes"],
             "measurement_cap_or_sum_mismatch")
    elapsed = measured.get("elapsed_seconds")
    _require(_int(elapsed, 1) or (type(elapsed) is float and math.isfinite(elapsed) and elapsed > 0),
             "measurement_value_missing")
    _validate_measurement_trace(measured.get("phase_diagnostics"))


def _validate_measurement_trace(trace):
    """정상 완료 단계와 각 실제 RSS 또는 관측 오류 유형을 검증한다."""
    reason = "measurement_trace_invalid"
    _exact_fields(trace, _RSS_PHASES[:-1], reason)
    for sample in trace.values():
        _exact_fields(sample, (
            "proc_peak_rss_bytes", "proc_peak_rss_error_type",
            "proc_current_rss_bytes", "proc_current_rss_error_type",
        ), reason)
        for scope in ("peak", "current"):
            value = sample[f"proc_{scope}_rss_bytes"]
            error = sample[f"proc_{scope}_rss_error_type"]
            _require((_int(value, 1) and error is None)
                     or (value is None and _matches(error, _TYPE_NAME) is not None), reason)


def classify_rss_candidate(*, start_mem_available_bytes, peak_rss_bytes):
    """Alf의 60% 후보 기준을 정수와 기약분수로 계산한다."""
    _require(_int(start_mem_available_bytes, 1) and _int(peak_rss_bytes, 1), "invalid_rss_observation")
    limit = 3 * start_mem_available_bytes // 5
    candidate = peak_rss_bytes <= limit
    ratio = Fraction(peak_rss_bytes, start_mem_available_bytes)
    return {
        "start_mem_available_bytes": start_mem_available_bytes,
        "rss_candidate_limit_bytes": limit,
        "peak_rss_bytes": peak_rss_bytes,
        "peak_rss_ratio": f"{ratio.numerator}/{ratio.denominator}",
        "operating_candidate": candidate,
        "candidate_exclusion_reasons": [] if candidate else ["peak_rss_over_60pct_start_available"],
    }


def sample_result(measured, parameters, *, uncompressed_bytes, start_mem_available_bytes):
    """검증된 수명 피크의 최댓값과 시간 순서로 운영 후보를 판정한다."""
    validate_measurement(measured, parameters, uncompressed_bytes=uncompressed_bytes)
    trace = measured["phase_diagnostics"]
    # 검증을 마친 값만 사용하고 단계 순서는 JSON 키 나열과 독립적으로 고정한다.
    observations = [trace[phase]["proc_peak_rss_bytes"] for phase in _RSS_PHASES[:-1]]
    observations.append(measured["proc_peak_rss_bytes"])
    observed_peaks = [peak for peak in observations if peak is not None]
    candidate = classify_rss_candidate(
        start_mem_available_bytes=start_mem_available_bytes, peak_rss_bytes=max(observed_peaks),
    )
    # 수명 피크 감소는 원래 관측값과 샘플 성공을 보존한 채 후보에서만 제외한다.
    if any(before > after for before, after in zip(observed_peaks, observed_peaks[1:])):
        candidate["operating_candidate"] = False
        candidate["candidate_exclusion_reasons"].append("rss_observations_inconsistent")
    return {"sample_status": "passed_diagnostic_sample", **candidate}


def canonical_path(value):
    """절대 경로의 철자와 해석 결과를 확인하며 별칭과 점 경로를 허용하지 않는다."""
    _require(isinstance(value, (str, Path)), "noncanonical_path")
    text = str(value)
    path = Path(text)
    _require(_matches(text, _ABSOLUTE_TEXT) is not None and str(path) == text
             and not any(part in (".", "..") for part in path.parts)
             and path.resolve() == path, "noncanonical_path")
    return path


def _json_pairs(pairs):
    """중복 키에 의해 승인·경로 값이 덮이는 문서를 거부한다."""
    obj = dict(pairs)
    _require(len(obj) == len(pairs), "duplicate_json_key")
    return obj


def _nonfinite_json(value):
    """JSON의 비표준 유한 외 숫자를 거부한다."""
    raise _ControllerError("invalid_json_number")


def _finite_json_float(text):
    """측정의 유한 실수만 유지하며 지수 오버플로로 생긴 무한대도 거부한다."""
    value = float(text)
    _require(math.isfinite(value), "invalid_json_number")
    return value


def _decode_json(value, *, integers_only=False):
    """JSON 문서 원문을 오류 출력에 쓰지 않고 객체 한 건만 읽는다."""
    try:
        obj = json.loads(
            value, object_pairs_hook=_json_pairs, parse_constant=_nonfinite_json,
            parse_float=_nonfinite_json if integers_only else _finite_json_float,
        )
    except (ValueError, UnicodeError) as error:
        if isinstance(error, _ControllerError):
            raise
        raise _ControllerError("invalid_json") from error
    _require(type(obj) is dict, "invalid_json_object")
    return obj


def _read_json(path):
    """설정과 과거 기록 JSON만 읽는다."""
    _require(path.suffix.lower() == ".json" and path.is_file(), "json_file_unavailable")
    return _decode_json(path.read_text(encoding="utf-8"))


def _related(left, right):
    """같은 경로나 서로를 포함하는 두 경로를 찾는다."""
    return left.is_relative_to(right) or right.is_relative_to(left)


def read_pinned_file(reference, *, reason):
    """별도로 제시된 pin으로 실제 파일 바이트를 검증한 뒤에만 내용을 반환한다."""
    _file_reference(reference, reason)
    path = canonical_path(reference["path"])
    _require(path.is_file(), "referenced_file_unavailable")
    payload = path.read_bytes()
    _require(sha256(payload).hexdigest() == reference["sha256"], reason)
    return payload


def reject_file_aliases(paths):
    """증거 파일이 다른 이름의 동일 inode를 중복 참조하면 거부한다."""
    identities = set()
    for path in paths:
        metadata = canonical_path(path).stat()
        identity = metadata.st_dev, metadata.st_ino
        _require(identity not in identities, "evidence_file_alias")
        identities.add(identity)


def _verify_project_origins(root, bound_files):
    """부모 패키지를 import하지 않고 통제된 자식 검색 경로의 출처를 검증한다."""
    search = [str(root), str(root / "src")]
    for package, directory in (
        ("scripts", root / "scripts"), ("ingest", root / "src/ingest"), ("lake_io", root / "src/lake_io"),
    ):
        spec = PathFinder.find_spec(package, search)
        _require(spec is not None and spec.submodule_search_locations is not None
                 and list(spec.submodule_search_locations) == [str(directory)], "deployment_origin_mismatch")
        if package != "scripts" or spec.origin is not None:
            origin = directory / "__init__.py"
            _require(spec.origin == str(origin) and origin.relative_to(root).as_posix() in bound_files,
                     "deployment_origin_mismatch")
        modules = (
            "resource_calibration", "resource_calibration_ledger", "resource_calibration_ledger_loader",
        ) if package == "scripts" else _PROJECT_MODULES[package]
        for name in modules:
            child = PathFinder.find_spec(f"{package}.{name}", [str(directory)])
            origin = directory / f"{name}.py"
            _require(child is not None and child.origin == str(origin)
                     and child.submodule_search_locations is None, "deployment_origin_mismatch")


@contextmanager
def _open_directory_path(path, *, root_fd=None):
    """슬래시 또는 빌린 루트 FD부터 디렉터리 성분을 no-follow로 연다."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    held = []
    primary = None
    current = root_fd
    try:
        if current is None:
            current = os.open("/", flags)
            held.append(current)
        for name in path.parts[1:] if root_fd is None else path.parts:
            current = os.open(name, flags, dir_fd=current)
            held.append(current)
        yield current
    except BaseException as error:
        primary = error
    finally:
        for fd in reversed(held):
            try:
                os.close(fd)
            except BaseException as error:
                if primary is None:
                    primary = error
        if primary is not None:
            raise primary


def _fd_identity(info):
    """같은 FD 및 이름에 결속된 파일의 장치와 inode를 반환한다."""
    return info.st_dev, info.st_ino


def _read_deployment_file(root_fd, name, expected_sha):
    """검증한 배포 트리의 동일 파일 FD에서 관측하고 읽은 바이트를 반환한다."""
    _require(_relative_file(name) and _valid_sha256(expected_sha), "deployment_hash_mismatch")
    relative = Path(name)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    try:
        with _open_directory_path(relative.parent, root_fd=root_fd) as parent:
            fd = os.open(relative.name, flags, dir_fd=parent)
            primary = None
            try:
                info = os.fstat(fd)
                _require(stat.S_ISREG(info.st_mode), "referenced_file_unavailable")
                raw = b"".join(iter(lambda: os.read(fd, 64 * 1024), b""))
                _require(sha256(raw).hexdigest() == expected_sha, "deployment_hash_mismatch")
                observed = os.stat(relative.name, dir_fd=parent, follow_symlinks=False)
                _require(_fd_identity(observed) == _fd_identity(info), "deployment_origin_mismatch")
            except BaseException as error:
                primary = error
            finally:
                try:
                    os.close(fd)
                except BaseException as error:
                    if primary is None:
                        primary = error
                if primary is not None:
                    raise primary
            return raw, _fd_identity(info)
    except FileNotFoundError as error:
        raise _ControllerError("referenced_file_unavailable") from error
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.ENOTDIR):
            raise _ControllerError("deployment_origin_mismatch") from error
        raise


def verify_deployment(deployment, *, ledger_sources=None):
    """필수 배포 map, FD 바이트, 실제 controller 코드 및 모듈 출처를 대조한다."""
    declared = deployment["code_root"]
    root = Path(declared)
    _require(root.anchor == "/" and str(root) == declared and ".." not in root.parts, "noncanonical_path")
    files = deployment["files_sha256"]
    _require(deployment["entrypoint"] == CONTROLLER_FILE and _REQUIRED_DEPLOYMENT <= files.keys(),
             "deployment_coverage_mismatch")
    for name, digest in (APPROVED_SOURCE_SHA256 | _APPROVED_LEDGER_SHA256).items():
        _require(files.get(name) == digest, "deployment_hash_mismatch")
    identities = set()
    sources = {}
    try:
        with _open_directory_path(root) as root_fd:
            _require(canonical_path(__file__) == root / CONTROLLER_FILE, "deployment_origin_mismatch")
            for name, digest in files.items():
                payload, identity = _read_deployment_file(root_fd, name, digest)
                _require(identity not in identities, "evidence_file_alias")
                identities.add(identity)
                if name == CONTROLLER_FILE:
                    loaded = compile(payload, str(root / name), "exec", dont_inherit=True, optimize=0)
                    _require(_LOADED_CONTROLLER_CODE == loaded, "controller_loaded_code_mismatch")
                if ledger_sources is not None and name in _APPROVED_LEDGER_SHA256:
                    sources[name] = payload
            _verify_project_origins(root, files)
    except OSError as error:
        raise _ControllerError("deployment_origin_mismatch") from error
    if ledger_sources is not None:
        ledger_sources.extend((sources[_LEDGER_COMMON_FILE], sources[_LEDGER_LOADER_FILE]))
    return root


def _new_output_path(value):
    """새 출력 이름과 기존 부모를 읽기 전용으로 확인한다."""
    path = canonical_path(value)
    _require(path.parent.is_dir(), "run_parent_unavailable")
    try:
        path.lstat()
    except FileNotFoundError:
        return path
    raise _ControllerError("run_path_already_used")


def _fresh_paths(marker, plan, protected):
    """ledger 부모를 초기화하지 않고 새 출력과 증거·원본 사이의 충돌을 거부한다."""
    result = []
    for value in (marker, plan["diagnostic_root"], plan["result_path"]):
        path = _new_output_path(value)
        _require(not any(_related(path, existing) for existing in (*protected, *result)), "unsafe_run_path")
        result.append(path)
    return tuple(result)


def observe_resources(diagnostic_parent):
    """새 진단 루트의 기존 부모 FS와 바로 읽은 MemAvailable을 반환한다."""
    fs = os.statvfs(diagnostic_parent)
    _require(_int(fs.f_blocks, 1) and _int(fs.f_frsize, 1) and _int(fs.f_bavail)
             and fs.f_bavail <= fs.f_blocks, "invalid_filesystem_observation")
    with Path("/proc/meminfo").open(encoding="ascii") as meminfo:
        available = parse_mem_available(meminfo)
    return available, fs.f_blocks * fs.f_frsize, fs.f_bavail * fs.f_frsize


def _invocation(root, python, parameters):
    """플래그와 환경을 명시한 신규 startup 자식 명령을 구성한다."""
    argv = [
        str(python), "-B", "-s", "-P", str(root / STARTUP_FILE),
        "--expected-runner-root", str(root), "--expected-runner-sha256", APPROVED_SOURCE_SHA256[RUNNER_FILE],
    ]
    for key in _LAUNCH_PARAMETERS:
        argv.extend((f"--{key.replace('_', '-')}", str(parameters[key])))
    env = {
        "PYTHONPATH": os.pathsep.join((str(root), str(root / "src"))),
        "PYTHONDONTWRITEBYTECODE": "1", "PYTHONNOUSERSITE": "1", "PYTHONSAFEPATH": "1",
        "LC_ALL": "C.UTF-8", "TMPDIR": str(Path(parameters["diagnostic_root"]).parent),
    }
    return argv, env


def _retained_parameters(entry, document):
    """해시 검증된 과거 기록의 상태·cap·운영자 중단 사실만 검사한다."""
    interrupted = entry["classification"] == "excluded_interrupted_attempt"
    status = STOPPED_STATUS if interrupted else "failed_no_retry"
    spill = UNCOMPRESSED_BYTES if interrupted else 0
    parameters = _history_parameters(document, PREFIX_ROWS, status)
    _fixed_values(parameters, {
        "max_spill_bytes": spill, "max_output_bytes": PREVIOUS_OUTPUT_CAP,
    }, "historical_cap_mismatch")
    if interrupted:
        termination = document.get("termination")
        _require(bool(entry["markers"]) and document.get("automatic_retry") is False
                 and type(termination) is dict, "operator_stop_unverified")
        _fixed_values(termination, {"exit_code": -15, "source": "process.kill"}, "operator_stop_unverified")
    return parameters


def prepare_run(config_path):
    """외부 pin, receipt, 증거, 배포, plan 순으로 확인한다. 기동이나 claim은 하지 않는다."""
    _require(sys.platform == "linux" and "microsoft" in os.uname().release.lower(), "wsl_required")
    config_path = canonical_path(config_path)
    config = _read_json(config_path)
    _exact_fields(config, ("receipt_path", "expected_receipt_sha256"), "configuration_schema_mismatch")
    receipt_reference = {"path": config["receipt_path"], "sha256": config["expected_receipt_sha256"]}
    raw = read_pinned_file(receipt_reference, reason="receipt_hash_mismatch")
    receipt = _decode_json(raw, integers_only=True)
    validate_receipt_shape(receipt)

    authorization = receipt["operating_authorization"]
    evidence = (
        (receipt["review_evidence"], "review_hash_mismatch"),
        (authorization["evidence"], "alf_hash_mismatch"),
        (receipt["execution_plan"], "plan_hash_mismatch"),
    )
    used = [config_path, canonical_path(receipt_reference["path"])]
    used.extend(canonical_path(reference["path"]) for reference, _ in evidence)
    reject_file_aliases(used)
    _, _, plan_bytes = (read_pinned_file(reference, reason=reason) for reference, reason in evidence)

    ledger_sources = []
    code_root = verify_deployment(receipt["deployment"], ledger_sources=ledger_sources)
    plan = _decode_json(plan_bytes, integers_only=True)
    validate_plan_shape(plan)
    _require(plan["allowance_id"] == authorization["allowance_id"], "allowance_id_mismatch")
    source = canonical_path(plan["source"]["root"])
    previous_ref = plan["history"]["previous_success"]
    previous_path = canonical_path(previous_ref["path"])
    _require(not previous_path.is_relative_to(source), "evidence_overlaps_source")
    previous = _decode_json(read_pinned_file(previous_ref, reason="previous_success_hash_mismatch"))
    previous_parameters = validate_previous_success(previous, plan)
    used.append(previous_path)
    retained = receipt["single_use"]["retained_attempts"]
    retained_ids = {entry["run_id"] for entry in retained}
    _require(len(retained_ids) == len(retained)
             and not retained_ids.intersection((plan["run_id"], previous_parameters["run_id"])),
             "retained_run_identity_mismatch")
    _require({entry["classification"] for entry in retained} == {"historical_failure", "excluded_interrupted_attempt"},
             "retained_lineage_mismatch")
    failures = {canonical_path(entry["result"]["path"]) for entry in retained
                if entry["classification"] == "historical_failure"}
    _require(_matches(plan["run_id"], _NAME) is not None
             and _matches(plan["source"]["raw_name"], _NAME) is not None, "runner_name_mismatch")
    historical_data = []
    for entry in retained:
        reference = entry["result"]
        used.append(canonical_path(reference["path"]))
        data = _decode_json(read_pinned_file(reference, reason="retained_result_hash_mismatch"))
        parameters = _retained_parameters(entry, data)
        _require(parameters.get("run_id") == entry["run_id"]
                 and parameters.get("expected_sha256") == plan["source"]["sha256"]
                 and parameters.get("raw_name") == plan["source"]["raw_name"]
                 and parameters.get("source_root") == plan["source"]["root"], "retained_run_identity_mismatch")
        interrupted = entry["classification"] == "excluded_interrupted_attempt"
        previous_field = "previous_success_result" if interrupted else "previous_result"
        if previous_field in data:
            # 기존 문자열은 pin된 파일과 대조만 하며 그 경로를 다시 따라가지 않는다.
            _require(data[previous_field] == str(previous_path), "retained_lineage_mismatch")
        legacy_runner = data.get("runner_v1_sha256") if interrupted else data["runner_sha256"]
        _require(legacy_runner == previous["runner_sha256"]
                 and parameters["code_version"] == previous_parameters["code_version"],
                 "historical_source_or_code_mismatch")
        if interrupted:
            link = canonical_path(data.get("superseded_failed_result"))
            _require(link in failures, "retained_lineage_mismatch")
        historical_data.append(data)
        for marker in entry["markers"]:
            used.append(canonical_path(marker["path"]))
            marker_data = _decode_json(read_pinned_file(marker, reason="retained_marker_hash_mismatch"))
            _require(marker_data.get("run_id") == entry["run_id"], "retained_marker_identity_mismatch")
            if interrupted:
                _require(canonical_path(marker_data.get("superseded_failed_result")) == link,
                         "retained_lineage_mismatch")
    reject_file_aliases(used)
    _require(source.is_dir(), "source_root_unavailable")
    old_roots = [canonical_path(data["parameters"].get("diagnostic_root")) for data in (previous, *historical_data)]
    _require(not any(path.is_relative_to(source) for path in used), "evidence_overlaps_source")
    marker, diagnostic, result = _fresh_paths(
        receipt["single_use"]["marker_path"], plan, (*used, source, code_root, *old_roots),
    )
    anchor = canonical_path(plan["output_fs_anchor"])
    _require(anchor.is_dir() and diagnostic.is_relative_to(anchor)
             and anchor.stat().st_dev == diagnostic.parent.stat().st_dev, "output_fs_anchor_mismatch")
    return ReceiptPreflight(receipt_reference["sha256"], receipt, plan, code_root, marker, diagnostic, anchor,
                            result, previous, tuple(historical_data), tuple(ledger_sources))


def _verified_ledger_modules(checked):
    """해시 검증에 사용한 두 소스 바이트를 캐시·재읽기 없이 직접 실행한다."""
    # 적재된 코드의 실행 원본을 증명할 수 없는 캐시는 교체하거나 재사용하지 않는다.
    package = sys.modules.get("scripts")
    cached_children = vars(package) if isinstance(package, ModuleType) else {}
    for relative in _APPROVED_LEDGER_SHA256:
        name = Path(relative).stem
        _require(f"scripts.{name}" not in sys.modules and name not in cached_children,
                 "ledger_helper_cached_module")
    common_source, loader_source = checked.ledger_sources
    common = ModuleType("scripts.resource_calibration_ledger")
    common.__file__ = str(checked.code_root / _LEDGER_COMMON_FILE)
    exec(compile(common_source, common.__file__, "exec", dont_inherit=True, optimize=0), vars(common))
    loader = ModuleType("scripts.resource_calibration_ledger_loader")
    loader.__file__ = str(checked.code_root / _LEDGER_LOADER_FILE)

    def import_ledger_dependency(name, globals=None, locals=None, fromlist=(), level=0):
        """로더의 승인된 common import만 위에서 실행한 동일 배포 모듈에 결속한다."""
        if name == "scripts" and fromlist == ("resource_calibration_ledger",) and level == 0:
            return SimpleNamespace(resource_calibration_ledger=common)
        return builtins.__import__(name, globals, locals, fromlist, level)

    loader.__dict__["__builtins__"] = {**vars(builtins), "__import__": import_ledger_dependency}
    exec(compile(loader_source, loader.__file__, "exec", dont_inherit=True, optimize=0), vars(loader))
    return common, loader


@contextmanager
def _activated_execution_ledger(checked):
    """receipt에 묶인 결정과 v4 파일을 대조하고 claim에 쓸 FD 수명을 유지한다."""
    common, loader = _verified_ledger_modules(checked)
    loaded = loader.load_execution_context(str(checked.code_root), checked.receipt["deployment"])
    decision = loaded["path_decision"]
    protected = {field: decision[field] for field in _LEDGER_PROTECTION_FIELDS}
    context = {
        "config_path": decision["config_path"], "locator_path": decision["locator_path"],
        "path_decision_id": decision["decision_id"], "protected_sets": protected,
        "code_root": str(checked.code_root),
    }
    with common.verify_activated_ledger(context) as verified:
        _require(verified["root_path"] == decision["root_path"]
                 and verified["activation_path"] == decision["activation_path"], "ledger_decision_binding_mismatch")
        cleanup = tuple(dict.fromkeys(path for paths in protected.values() for path in paths))
        yield TrustedContext(Path(verified["root_path"]), cleanup, verified["root_fd"])


def _reset_trusted_context():
    """이전 호출이 남긴 context를 공개 검증 전에 폐기한다."""
    global _PROJECT_TRUSTED_CONTEXT
    with _CONTEXT_LOCK:
        _PROJECT_TRUSTED_CONTEXT = None


def _verify_installed_allowance_slot(checked, trusted):
    """현재 검증 결과만 allowance 검사 동안 설치한 뒤 즉시 폐기한다."""
    global _PROJECT_TRUSTED_CONTEXT
    with _CONTEXT_LOCK:
        _PROJECT_TRUSTED_CONTEXT = trusted
        try:
            verify_allowance_slot(checked, trusted)
        finally:
            _PROJECT_TRUSTED_CONTEXT = None


def load_trusted_context():
    """프로젝트 설치 기준만 사용하며 CLI·파일 인자·환경에서 대체값을 얻지 않는다."""
    _require(_PROJECT_TRUSTED_CONTEXT is not None, "trusted_ledger_root_unconfigured")
    return _PROJECT_TRUSTED_CONTEXT


def verify_allowance_slot(checked, trusted_context):
    """독립 ledger의 고정 슬롯을 검증하며 기존 이름을 재사용하거나 만들지 않는다."""
    _require(type(trusted_context) is TrustedContext, "trusted_ledger_root_unconfigured")
    _require(type(trusted_context.cleanup_roots) is tuple, "invalid_trusted_context")
    ledger = canonical_path(trusted_context.trusted_ledger_root)
    _require(ledger.is_dir(), "trusted_ledger_root_unavailable")
    history = (checked.previous_success, *checked.retained_documents)
    blocked = (
        checked.code_root, canonical_path(checked.plan["source"]["root"]),
        checked.diagnostic_root, checked.result_path,
        *(canonical_path(run["parameters"]["diagnostic_root"]) for run in history),
        *(canonical_path(path) for path in trusted_context.cleanup_roots),
    )
    _require(not any(_related(ledger, path) for path in blocked), "unsafe_trusted_ledger_root")

    authorization = checked.receipt["operating_authorization"]
    single = checked.receipt["single_use"]
    allowance = authorization["allowance_id"]
    _require(_matches(allowance, _APPROVAL_ID) is not None and allowance == checked.plan["allowance_id"],
             "allowance_id_mismatch")
    _fixed_values(single, {"max_attempts": 1}, "receipt_schema_mismatch")
    expected = ledger / f"allowance-{sha256(allowance.encode('utf-8')).hexdigest()}.json"
    _require(single["marker_path"] == str(expected) and checked.marker_path == expected,
             "allowance_marker_path_mismatch")
    if trusted_context.root_fd is None:
        return _new_output_path(expected)
    try:
        os.stat(expected.name, dir_fd=trusted_context.root_fd, follow_symlinks=False)
    except FileNotFoundError:
        return expected
    raise _ControllerError("run_path_already_used")


def launch_startup(argv, *, env, cwd) -> subprocess.CompletedProcess[str]:
    """통제된 새 프로세스에서만 승인 startup CLI를 호출하는 단일 접점이다."""
    return subprocess.run(argv, env=env, cwd=cwd, capture_output=True, text=True, encoding="utf-8", check=False)



def _obj(value):
    """허용 필드를 읽을 딕셔너리만 취한다."""
    return value if type(value) is dict else {}


def _matches(value, pattern):
    """허용 형식에 맞는 고정 메타데이터 문자열만 취한다."""
    return value if type(value) is str and pattern.fullmatch(value) is not None else None


def _error_type(error):
    """controller 경계 밖에서 온 예외의 클래스 이름도 안전한 형식만 남긴다."""
    return _matches(type(error).__name__, _TYPE_NAME) or "UnknownError"


def _choice(value, options):
    """등록된 진단 분류에 해당하는 문자열만 취한다."""
    return value if type(value) is str and value in options else None


def _safe_int(value):
    """누락된 측정은 None으로 보존한다."""
    return value if _int(value) else None


def _safe_bool(value):
    """실제 bool 값과 관측 불명 상태를 구분한다."""
    return value if type(value) is bool else None


def _safe_phases(phases):
    """runner가 공개한 RSS 단계별 수치와 오류 종류만 복사한다."""
    result = {}
    for name, sample in _obj(phases).items():
        if name in _RSS_PHASES and type(sample) is dict:
            result[name] = {
                f"proc_{key}_rss_bytes": _safe_int(sample.get(f"proc_{key}_rss_bytes"))
                for key in ("peak", "current")
            }
            result[name].update({
                f"proc_{key}_rss_error_type": _matches(sample.get(f"proc_{key}_rss_error_type"), _TYPE_NAME)
                for key in ("peak", "current")
            })
    return result


def _safe_chain(chain):
    """승인 runner의 최대 원인 수와 코드 위치 필드만 이어서 기록한다."""
    if type(chain) is not list:
        return []
    result = []
    for index, value in enumerate(chain[:12]):
        node = _obj(value)
        parent = node.get("parent")
        frames = node.get("frames")
        result.append({
            "error_type": _matches(node.get("error_type"), _TYPE_NAME),
            "relation": _choice(node.get("relation"), ("root", "cause", "context")),
            "parent": parent if _int(parent) and parent < index else None,
            "frames": [{
                "file_basename": _matches(_obj(frame).get("file_basename"), _FRAME_NAME),
                "function": _matches(_obj(frame).get("function"), _FRAME_NAME),
                "line": _safe_int(_obj(frame).get("line")),
            } for frame in frames[:16]] if type(frames) is list else [],
        })
    return result


def _safe_sample(sample):
    """실제 spill·free 수치와 누락 상태만 복사한다."""
    return {key: _safe_int(_obj(sample).get(key)) for key in ("spill_bytes", "free_bytes")}


def _safe_observed(observed):
    """실패 표본과 마지막 성공 표본을 승인된 필드로 구분한다."""
    attempted = _obj(observed.get("failed_sample"))
    last = observed.get("last_successful_sample")
    return {
        **_safe_sample(observed),
        "scope": _choice(observed.get("scope"), ("spill_guard_sample", "last_successful_sample", "unavailable")),
        "observed_spill_max_bytes_before_failure": _safe_int(observed.get("observed_spill_max_bytes_before_failure")),
        "failed_sample": {key: _safe_bool(attempted.get(key))
                          for key in ("attempted", "completed", "spill_completed", "free_completed")},
        "failure_step": _choice(observed.get("failure_step"), _SAMPLE_STEPS),
        "last_successful_sample": _safe_sample(last) if type(last) is dict else None,
    }


def _safe_observer(observer):
    """spill 경로 원문 없이 실패 순간의 관측 상태와 원인 종류만 복사한다."""
    sample = _obj(observer.get("sample"))
    return {
        "message_category": _choice(observer.get("message_category"), _SPILL_REASONS),
        **{key: _matches(observer.get(key), _TYPE_NAME)
           for key in ("error_type", "cause_type", "context_type", "spill_path_probe_error_type")},
        "spill_path_exists_at_failure": _safe_bool(observer.get("spill_path_exists_at_failure")),
        "observed_spill_max_bytes_before_failure": _safe_int(observer.get("observed_spill_max_bytes_before_failure")),
        "captured_at_utc": _matches(observer.get("captured_at_utc"), _UTC),
        "sample": {
            **_safe_sample(sample),
            "free_scope": _choice(sample.get("free_scope"), ("measured", "not_attempted", "unavailable")),
        },
    }


def preserve_child_error(stderr):
    """승인된 자식 구조만 복사하고 원문·경로·locals·임의 필드는 출력하지 않는다."""
    child = _decode_json(stderr)
    error_type = _matches(child.get("error_type"), _TYPE_NAME)
    phase = _choice(child.get("phase"), _PHASES)
    reason = _choice(child.get("reason"), _CHILD_REASONS)
    _require(error_type is not None and phase is not None and reason is not None, "invalid_child_error_report")
    limits = _obj(child.get("limits"))
    result = {
        "error_type": error_type, "phase": phase, "reason": reason,
        "limits": {key: limits[key] for key in _LIMIT_FIELDS if _int(limits.get(key))},
        "error_chain": _safe_chain(child.get("error_chain")),
        "phase_diagnostics": _safe_phases(child.get("phase_diagnostics")),
        "interrupt_attempted": _safe_bool(child.get("interrupt_attempted")),
        "interrupt_status": _choice(child.get("interrupt_status"), ("returned", "failed", "not_attempted", "unknown")),
        "interrupt_error_type": _matches(child.get("interrupt_error_type"), _TYPE_NAME),
        "query_status": _choice(child.get("query_status"), ("not_started", "returned", "raised", "unknown")),
        "observer_joined": _safe_bool(child.get("observer_joined")),
    }
    if type(child.get("observed")) is dict:
        result["observed"] = _safe_observed(child["observed"])
    if type(child.get("observer_diagnostic")) is dict:
        result["observer_diagnostic"] = _safe_observer(child["observer_diagnostic"])
    return result


def _measurement_record(measured, parameters):
    """검증된 성공 메타데이터에서 runner의 공개 수치만 취한다."""
    fields = (
        "run_id", "code_version", "source_file_id", "prefix_rows", "source_records", "source_record_no_first",
        "source_record_no_last", "bronze_rows", "quarantine_rows", "member_uncompressed_bytes",
        "raw_container_sha256_verified", "full_csv_validated", "full_member_crc_validated",
        "spill_absolute_peak_guaranteed", "output_budget_scope", "memory_limit_scope", "proc_peak_rss_scope",
        "spill_sample_interval_seconds", "intermediate_output_bytes", "final_output_bytes", "output_bytes",
        "data_free_bytes", "proc_peak_rss_bytes", "spill_samples", "observed_spill_max_bytes",
        "duckdb_threads", "elapsed_seconds",
    )
    return {
        **{key: measured[key] for key in fields},
        "limits": {key: parameters[key] for key in _LIMIT_FIELDS},
        "phase_diagnostics": _safe_phases(measured.get("phase_diagnostics")),
    }


def _controller_failure(error, phase, fallback):
    """controller 내부 분류 또는 단계의 고정 대체 사유만 남긴다."""
    failure = {
        "error_type": _error_type(error), "phase": phase,
        "reason": error.reason if type(error) is _ControllerError else fallback,
    }
    if phase in ("claim", "result_persistence"):
        close_errors = getattr(error, "record_close_error_types", None)
        if type(close_errors) is dict:
            safe_close_errors = {
                role: kind for role in ("file", "parent")
                if (kind := _matches(close_errors.get(role), _TYPE_NAME)) is not None
            }
            if safe_close_errors:
                failure["close_error_types"] = safe_close_errors
    return failure


def _record_claim_failure(result, path, error, *, parent_fd=None):
    """생성 확인과 불명 상태를 나누고 재조회 오류는 부가 정보로만 남긴다."""
    created = getattr(error, "exclusive_record_created", None)
    already_present = created is False and isinstance(error, FileExistsError)
    failure = _controller_failure(
        error, "claim", "allowance_marker_already_used" if already_present else "marker_claim_failed",
    )
    result["failure"] = failure
    if created is True:
        result.update(allowed_attempt_consumed=True, marker_state="durability_unconfirmed")
    elif already_present:
        result["marker_state"] = "already_present"
    elif created is not False:
        result.update(allowed_attempt_consumed=None, marker_state="unknown")
        # 이름의 현재 존재 여부는 참고 정보이며 이 호출이 생성했다는 증거가 아니다.
        failure["marker_path_exists"] = None
        failure["marker_path_probe_error_type"] = None
        try:
            if parent_fd is None:
                path.lstat()
            else:
                os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            failure["marker_path_exists"] = False
        except (Exception, KeyboardInterrupt) as probe_error:
            failure["marker_path_probe_error_type"] = _error_type(probe_error)
        else:
            failure["marker_path_exists"] = True


def completed_child_result(outcome, parameters, *, uncompressed_bytes, start_mem_available_bytes):
    """자식의 실제 종료와 검증된 샘플을 분리하며 모든 원문을 버린다."""
    result = {"exit_code": None, "process_state": "launch_unknown", "sample_status": None}
    try:
        _require(type(outcome) is subprocess.CompletedProcess and type(outcome.returncode) is int,
                 "child_exit_status_unknown")
        code = outcome.returncode
        result.update(exit_code=code, process_state="terminated" if code < 0 else "exited")
        _require(type(outcome.stderr) is str, "child_stderr_unobserved")
        if outcome.stderr:
            result["failure"] = preserve_child_error(outcome.stderr)
        elif code != 0:
            result["failure"] = {
                "error_type": "ChildProcessError", "phase": "launch",
                "reason": "child_terminated" if code < 0 else "child_failed_without_report",
            }
        else:
            _require(type(outcome.stdout) is str, "child_stdout_unobserved")
            measured = _decode_json(outcome.stdout)
            selected = sample_result(
                measured, parameters, uncompressed_bytes=uncompressed_bytes,
                start_mem_available_bytes=start_mem_available_bytes,
            )
            result["measurement"] = _measurement_record(measured, parameters)
            result.update(selected)
    except (Exception, KeyboardInterrupt) as error:
        result["failure"] = _controller_failure(error, "output_validation", "child_output_invalid")
    return result


def _start_resources(checked):
    """claim 후 실제 출력 FS와 새 MemAvailable에서 실행 한도를 계산한다."""
    anchor = canonical_path(checked.output_fs_anchor)
    parent = canonical_path(checked.diagnostic_root.parent)
    _require(anchor.is_dir() and parent.is_dir()
             and anchor.stat().st_dev == parent.stat().st_dev, "output_fs_anchor_mismatch")
    available, total, free = observe_resources(anchor)
    fixed = checked.plan["parameters"]
    limits = calculate_limits(
        previous_output_cap=fixed["max_output_bytes"], uncompressed_bytes=fixed["max_spill_bytes"],
        fs_total_bytes=total, mem_available_bytes=available,
    )
    _require(_int(free) and free <= total, "invalid_filesystem_observation")
    source = checked.plan["source"]
    parameters = {
        "source_root": source["root"], "diagnostic_root": str(checked.diagnostic_root),
        "raw_name": source["raw_name"], "expected_sha256": source["sha256"],
        "prefix_rows": fixed["prefix_rows"], "run_id": checked.plan["run_id"],
        "code_version": checked.receipt["deployment"]["base_commit"],
        "spill_dir_name": fixed["spill_dir_name"], **limits,
    }
    return parameters, {
        "start_mem_available_bytes": available, "output_fs_total_bytes": total,
        "output_fs_free_bytes_before_launch": free, "limits": limits,
    }


def _attempt_record(checked):
    """검증한 참조와 신규 시도의 기록 범위를 고정한다."""
    return {
        "receipt_sha256": checked.receipt_sha256,
        "approval_id": checked.receipt["approval_id"],
        "allowance_id": checked.plan["allowance_id"], "run_id": checked.plan["run_id"],
        "base_commit": checked.receipt["deployment"]["base_commit"],
        "controller_sha256": checked.receipt["deployment"]["files_sha256"][CONTROLLER_FILE],
        "status": "failed_permitted_remeasurement_no_further_retry", "sample_status": None,
        "allowed_attempt_consumed": False, "automatic_retry": False,
        "marker_state": "unclaimed", "process_state": "not_started", "exit_code": None,
        "publication_requested": False, "member_crc_or_full_csv_certified": False,
        "initial_failure_cause": "unresolved", "full_month_execution": "held_pending_rss_cause",
    }


def _claim_verified_allowance(checked, result):
    """검증한 root FD로만 배타 생성하고 정리 실패에서도 소비 증거를 보존한다."""
    marker = checked.marker_path
    payload = {
        **{key: result[key] for key in ("receipt_sha256", "approval_id", "allowance_id", "run_id")},
        "status": "claimed", "allowed_attempt_consumed": True, "automatic_retry": False,
    }
    try:
        with _activated_execution_ledger(checked) as trusted:
            _verify_installed_allowance_slot(checked, trusted)
            with _open_directory_path(marker.parent) as current:
                original, observed = os.fstat(trusted.root_fd), os.fstat(current)
                _require(_fd_identity(original) == _fd_identity(observed), "ledger_root_identity_mismatch")
            try:
                acquire_marker(marker, payload, parent_fd=trusted.root_fd)
            except (Exception, KeyboardInterrupt) as error:
                _record_claim_failure(result, marker, error, parent_fd=trusted.root_fd)
            else:
                result.update(allowed_attempt_consumed=True, marker_state="durable")
    except (Exception, KeyboardInterrupt) as error:
        if "failure" not in result and result["marker_state"] == "unclaimed":
            raise
        if "failure" in result:
            result["failure"]["ledger_cleanup_error_type"] = _error_type(error)
        else:
            result["failure"] = _controller_failure(error, "claim", "ledger_cleanup_failed")
    return "failure" not in result


def _consume_authorized_attempt(checked):
    """의미 검증을 마친 객체에서만 호출하는 claim 이후의 단일 상태기계."""
    python = _absolute_python()
    # 검산 이후 알려진 변경은 marker 소비보다 먼저 거부한다.
    _require(verify_deployment(checked.receipt["deployment"]) == checked.code_root,
             "deployment_origin_mismatch")
    _new_output_path(checked.diagnostic_root)
    _new_output_path(checked.result_path)
    result = _attempt_record(checked)
    if not _claim_verified_allowance(checked, result):
        return result

    phase = "deployment_recheck"
    try:
        # 이 재검사는 승인 plan/receipt를 다시 읽거나 실행 인자를 새 값으로 바꾸지 않는다.
        _require(verify_deployment(checked.receipt["deployment"]) == checked.code_root,
                 "deployment_origin_mismatch")
        phase = "live_resources"
        parameters, resources = _start_resources(checked)
        result.update(resources)
        _require(resources["output_fs_free_bytes_before_launch"] >= parameters["min_free_bytes"],
                 "data_free_below_minimum")
        argv, env = _invocation(checked.code_root, python, parameters)
        phase = "launch"
        result["process_state"] = "launch_unknown"
        outcome = launch_startup(argv, env=env, cwd=checked.code_root)
        result.update(completed_child_result(
            outcome, parameters, uncompressed_bytes=UNCOMPRESSED_BYTES,
            start_mem_available_bytes=resources["start_mem_available_bytes"],
        ))
        if result["sample_status"] == "passed_diagnostic_sample":
            result["status"] = result["sample_status"]
    except (Exception, KeyboardInterrupt) as error:
        result["failure"] = _controller_failure(error, phase, "controller_attempt_failed")
        if phase == "launch":
            # launcher가 던진 예외의 임의 사유는 공개하지 않는다.
            result["failure"]["reason"] = "controller_attempt_failed"
    try:
        _write_new_record(checked.result_path, result)
    except (Exception, KeyboardInterrupt) as error:
        secondary = _controller_failure(error, "result_persistence", "result_write_failed")
        result["result_write_failure"] = secondary
        result["result_write_error_type"] = secondary["error_type"]
    return result


def _absolute_python():
    """검증된 controller의 현재 가상환경 진입 경로를 새 자식에서도 사용한다."""
    python = Path(sys.executable)
    _require(python.is_absolute() and python.is_file() and os.access(python, os.X_OK),
             "python_executable_unavailable")
    return python


class _ArgumentParser(argparse.ArgumentParser):
    """인자 원문을 안전 보고서로 전달하지 않는 parser."""

    def error(self, message):
        """파싱 실패의 고정 단계와 사유를 설정한다."""
        raise _ControllerError("invalid_arguments", "argument_validation")


def main(argv=None) -> int:
    """읽기 전용 검산과 독립 ledger를 검증한 단일 실제 실행 분기를 제공한다."""
    _reset_trusted_context()
    try:
        _require(sys.flags.optimize == 0, "controller_optimized_mode")
        parser = _ArgumentParser(description=__doc__, allow_abbrev=False)
        parser.add_argument("--config", required=True)
        parser.add_argument("--execute", action="store_true")
        args = parser.parse_args(argv)
        checked = prepare_run(args.config)
        if args.execute:
            # Alf 허용과 판정문 내용의 대조는 별도 pin을 전달하는 발급자의 책임이다.
            result = _consume_authorized_attempt(checked)
            passed = (result["sample_status"] == "passed_diagnostic_sample"
                      and "failure" not in result and "result_write_failure" not in result)
            print(json.dumps(result), file=sys.stdout if passed else sys.stderr)
            return 0 if passed else 1
        print(json.dumps({
            "status": "check_only", "execution_permitted": False,
            "receipt_and_plan_shape_verified": True, "approval_semantics_verified": False,
            "previous_success_verified": True, "plan_schema_version": checked.plan["schema_version"],
            "publication_requested": False, "member_crc_or_full_csv_certified": False,
            "base_commit": checked.receipt["deployment"]["base_commit"],
            "prefix_rows": checked.plan["parameters"]["prefix_rows"],
        }))
        return 0
    except (Exception, KeyboardInterrupt) as error:
        phase, reason = (error.phase, error.reason) if isinstance(error, _ControllerError) else (
            "preflight", "controller_preflight_failed",
        )
        print(json.dumps({
            "error_type": _error_type(error), "phase": phase, "reason": reason,
        }), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

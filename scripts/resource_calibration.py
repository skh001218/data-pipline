"""원본 ZIP의 앞 N개 논리 레코드로 독립 staging의 자원 사용량을 교정한다."""

import argparse
from collections import deque
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from itertools import islice
import json
from pathlib import Path
import re
import resource
import shutil
import stat
import sys
from threading import Event, Thread
from time import monotonic
from types import FunctionType, SimpleNamespace
import zipfile

from ingest.archive import open_zip_csv
from ingest.bronze_output import write_bronze_staging
from ingest.identity import source_event_id
from ingest.intermediate import stage_records
from ingest.pipeline import _read_intermediate
from ingest.records import iter_csv_records
from ingest.run_execution import RunExecution
from ingest.split_gate import validate_split_staging
from lake_io.local import LocalBackend, PathEscapeError
from lake_io.policy import DatasetPolicy
from lake_io.raw_reader import RawIntegrityError, open_raw_container
from lake_io.run_budget import check_run_budget
from lake_io.staging_reader import list_staging_parquets, validate_staging_name


_SPILL_INTERVAL_SECONDS = 0.05
_LIMIT_RANGES = {
    "prefix_rows": (1, (1 << 63) - 1), "batch_rows": (1, sys.maxsize),
    "memory_limit_bytes": (1, None), "max_spill_bytes": (0, None),
    "max_output_bytes": (1, None), "min_free_bytes": (0, None), "threads": (1, 4),
}
_FAILURE_PHASES = ("argument_validation", "preflight", "intermediate", "split", "gate", "finalize")
_RSS_PHASES = ("after_intermediate", "after_split", "before_gate", "after_gate", "failure")
_SPILL_REASONS = (
    "spill_sample_failed", "spill_cap_exceeded", "free_bytes_below_minimum",
    "spill_directory_invalid", "spill_file_invalid",
)
_TYPE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_FRAME_FILE = re.compile(r"[A-Za-z0-9_.<>-]{1,128}")
_UTC_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?\+00:00")
_CHAIN_LIMIT = 12
_FRAME_LIMIT = 16
_SAMPLE_STEPS = (
    "spill_root_lstat", "spill_scan", "spill_file_lstat", "spill_cap_check", "disk_usage", "free_floor_check",
)


class PrefixTooShortError(ValueError):
    """정상적으로 읽을 수 있었던 논리 레코드가 요구한 N개보다 적다."""


class SpillObservationError(RuntimeError):
    """전용 spill 경로의 자원 검사를 완료할 수 없다."""


class _PrefixComplete(Exception):
    """ZIP의 정상 종료 drain만 건너뛰기 위한 내부 제어 신호."""


def _stage_prefix(source, diagnostic, raw_name, source_id, prefix_rows, run_id, writer_limits,
                  after_batch):
    """raw 진입·종료를 검사하고 승인된 CSV reader의 앞 N개를 중간 writer에 전달한다."""
    with open_raw_container(source, raw_name, source_id) as raw:
        # ZIP 중앙 디렉터리에서 U만 얻는다. 멤버 구조와 읽기 검사는 생산 어댑터가 맡는다.
        with zipfile.ZipFile(raw) as archive:
            members = archive.infolist()
            if len(members) != 1:
                raise ValueError("ZIP 멤버 수가 일치하지 않습니다")
            declared_bytes = members[0].file_size
        raw.seek(0)
        try:
            with open_zip_csv(raw, max_uncompressed_bytes=declared_bytes) as (stream, metadata):
                if declared_bytes != metadata["uncompressed_bytes"]:
                    raise ValueError("ZIP 멤버의 선언 크기가 변경되었습니다")
                # reader를 먼저 닫아 텍스트·바이너리 버퍼를 분리한다. islice는 N+1행을 요청하지 않는다.
                with closing(iter_csv_records(stream, source_id)) as records:
                    intermediate = stage_records(
                        diagnostic, run_id, source_id, islice(records, prefix_rows),
                        **writer_limits, after_batch=after_batch,
                    )
                if intermediate.row_count != prefix_rows:
                    raise PrefixTooShortError("요청한 prefix 행 수에 도달하지 못했습니다")
                raise _PrefixComplete
        except _PrefixComplete:
            # ZIP 밖에서 신호를 소비하면 raw가 정상 종료되어 전체 컨테이너 SHA와 경로를 재검사한다.
            pass
    return intermediate, declared_bytes


def _exception_types(error):
    """예외 체인의 유형만 기록하고 메시지와 값은 읽지 않는다."""
    return {
        "error_type": type(error).__name__,
        "cause_type": None if error.__cause__ is None else type(error.__cause__).__name__,
        "context_type": None if error.__context__ is None else type(error.__context__).__name__,
    }


def _spill_failure_snapshot(spill, error, observed_max, max_spill_bytes, *, sample_values):
    """정리 전 실패 순간의 전용 spill 상태와 고정된 분류를 기록한다."""
    captured_at = datetime.now(UTC).isoformat()
    category = "spill_sample_failed"
    # 생산 경로의 고정 검사 메시지만 분류하고 예외 메시지는 반환하지 않는다.
    if type(error) is SpillObservationError and error.args == ("gate 실행 중 디스크 한도 초과",):
        category = "spill_cap_exceeded" if observed_max > max_spill_bytes else "free_bytes_below_minimum"
    elif type(error) is PathEscapeError:
        if error.args == ("spill 디렉터리 유형 불일치",):
            category = "spill_directory_invalid"
        elif error.args == ("spill 파일 유형 또는 장치 불일치",):
            category = "spill_file_invalid"
    # 경로 자체만 확인한다. 조회 실패는 원래 샘플 예외와 별개로 남긴다.
    probe_error_type = None
    try:
        spill.lstat()
    except (FileNotFoundError, NotADirectoryError):
        exists = False
    except Exception as probe_error:
        exists = None
        probe_error_type = type(probe_error).__name__
    else:
        exists = True
    # 원래 guard가 이 표본에서 완료한 값만 사용하고 가용량은 다시 읽지 않는다.
    free_bytes = _safe_bytes(sample_values.get("free_bytes"))
    if free_bytes is not None:
        free_scope = "measured"
    elif sample_values.get("failure_step") in ("disk_usage", "free_floor_check"):
        free_scope = "unavailable"
    else:
        free_scope = "not_attempted"
    return {
        "message_category": category,
        **_exception_types(error),
        "spill_path_exists_at_failure": exists,
        "spill_path_probe_error_type": probe_error_type,
        "observed_spill_max_bytes_before_failure": observed_max,
        "captured_at_utc": captured_at,
        "sample": {
            "spill_bytes": _safe_bytes(sample_values.get("spill_bytes")),
            "free_bytes": free_bytes,
            "free_scope": free_scope,
        },
    }


def _check_split(backend, run_id, source_id, output, limits):
    """원본 gate의 연결에만 threads를 추가하고 해당 연결의 spill을 관측한다."""
    observed = {"observed_spill_max_bytes": 0, "spill_samples": 0}
    scope = dict(validate_split_staging.__globals__)
    original_connect = scope["duckdb"].connect

    @contextmanager
    def connect(database, *, config):
        """실제 gate 연결에서 스레드 설정을 확인하고 샘플러를 연결 수명 안에서 정리한다."""
        spill = backend._data_path(Path(config["temp_directory"]))
        run_path = backend._data_path(backend.data / "_staging" / run_id)
        if spill.parent != run_path:
            raise PathEscapeError("gate의 전용 spill 경로가 실행 경계 밖입니다")

        with original_connect(database, config={**config, "threads": limits["threads"]}) as connection:
            (actual_threads,) = connection.execute("SELECT current_setting('threads')").fetchone()
            if actual_threads != limits["threads"]:
                raise ValueError("gate의 DuckDB threads 설정 불일치")
            observed["duckdb_threads"] = actual_threads
            stop = Event()
            failures = []
            last_successful_sample = None
            query_status = "not_started"
            observer_joined = False

            def guard_state():
                """기존 조회 결과와 SQL·observer의 종료 상태를 별도 필드로 전달한다."""
                return {
                    "last_successful_sample": last_successful_sample,
                    "query_status": query_status, "observer_joined": observer_joined,
                }

            def measure_spill(sample_values):
                # 승인 스캐너로 이 연결의 spill만 열거한다. 파일 내용은 읽지 않는다.
                sample_values["failure_step"] = "spill_root_lstat"
                directory = spill.lstat()
                if not stat.S_ISDIR(directory.st_mode):
                    raise PathEscapeError("spill 디렉터리 유형 불일치")
                total = 0
                sample_values["failure_step"] = "spill_scan"
                for path in backend._scan_staging(spill):
                    sample_values["failure_step"] = "spill_file_lstat"
                    info = path.lstat()
                    if info.st_dev != directory.st_dev or not stat.S_ISREG(info.st_mode):
                        raise PathEscapeError("spill 파일 유형 또는 장치 불일치")
                    total += info.st_size
                observed["observed_spill_max_bytes"] = max(observed["observed_spill_max_bytes"], total)
                observed["spill_samples"] += 1
                sample_values["spill_bytes"] = total
                sample_values["failure_step"] = "spill_cap_check"
                if total > limits["max_spill_bytes"] or read_free_bytes(sample_values) < limits["min_free_bytes"]:
                    raise SpillObservationError("gate 실행 중 디스크 한도 초과")

            def read_free_bytes(sample_values):
                # 기존 가용량 조회의 반환값을 보존한다. spill 초과 시에는 호출되지 않는다.
                sample_values["failure_step"] = "disk_usage"
                free_bytes = shutil.disk_usage(spill).free
                sample_values["free_bytes"] = free_bytes
                sample_values["failure_step"] = "free_floor_check"
                return free_bytes

            def sample():
                # 통과한 표본은 실패 표본의 일부 값으로 덮어쓰지 않는다.
                nonlocal last_successful_sample
                sample_values = {"sample_attempted": True}
                try:
                    measure_spill(sample_values)
                except Exception as error:
                    error.observer_diagnostic = _spill_failure_snapshot(
                        spill, error, observed["observed_spill_max_bytes"], limits["max_spill_bytes"],
                        sample_values=sample_values,
                    )
                    if observed["spill_samples"]:
                        sample_values["observed_spill_max_bytes_before_failure"] = observed["observed_spill_max_bytes"]
                    error.spill_guard_diagnostic = {**sample_values, **guard_state()}
                    raise
                else:
                    last_successful_sample = sample_values

            def observe():
                # 샘플링 오류는 gate에 전달하고 진행 중인 SQL 취소를 요청한다.
                while not stop.wait(_SPILL_INTERVAL_SECONDS):
                    try:
                        sample()
                    except Exception as error:
                        failures.append(error)
                        error.spill_guard_diagnostic["interrupt_attempted"] = True
                        try:
                            connection.interrupt()
                        except Exception as interrupt_error:
                            # 취소 실패는 기존 측정 오류와 별도로 유형만 보존한다.
                            error.spill_guard_diagnostic["interrupt_status"] = "failed"
                            error.spill_guard_diagnostic["interrupt_error_type"] = type(interrupt_error).__name__
                        else:
                            error.spill_guard_diagnostic["interrupt_status"] = "returned"
                        return

            sample()
            observer = Thread(target=observe, name="prefix-spill-observer")
            observer.start()
            query_error = None
            try:
                query_status = "running"
                yield connection
            except BaseException as error:
                query_error = error
                query_status = "raised"
                raise
            else:
                query_status = "returned"
            finally:
                stop.set()
                observer.join()
                observer_joined = True
                if failures:
                    try:
                        raise SpillObservationError("spill 측정 실패") from failures[0]
                    except SpillObservationError as error:
                        # cause와 context가 확정된 뒤 타입만 갱신한다. 경로는 재조회하지 않는다.
                        error.observer_diagnostic = {
                            **failures[0].observer_diagnostic, **_exception_types(error),
                        }
                        error.spill_guard_diagnostic = {
                            **failures[0].spill_guard_diagnostic, **guard_state(),
                        }
                        interrupt_type = _safe_type_name(error.spill_guard_diagnostic.get("interrupt_error_type"))
                        if interrupt_type is not None:
                            error.add_note(f"interrupt_error_type={interrupt_type}")
                        raise
                if query_error is not None:
                    query_error.spill_guard_diagnostic = guard_state()
            sample()

    # 생산 함수의 코드와 SQL은 그대로 실행한다. 함수 전역 사본에서만 연결을 감싸
    # 동시에 실행되는 다른 DuckDB 연결이나 생산 모듈에는 설정이 적용되지 않는다.
    scope["duckdb"] = SimpleNamespace(connect=connect)
    gate = FunctionType(validate_split_staging.__code__, scope)
    checked = gate(
        backend, run_id, source_id, expected_source_records=output.input_rows,
        expected_partitions=output.partitions, memory_limit_bytes=limits["memory_limit_bytes"],
        max_spill_bytes=limits["max_spill_bytes"], spill_dir_name=limits["spill_dir_name"],
    )
    if "duckdb_threads" not in observed:
        raise ValueError("gate 연결에서 DuckDB 설정을 확인하지 못했습니다")
    return checked, observed


def _current_rss_bytes():
    """Linux proc 상태에서 현재 RSS만 읽어 바이트로 환산한다."""
    with Path("/proc/self/status").open(encoding="ascii") as status:
        for line in status:
            if line.startswith("VmRSS:"):
                value, unit = line.split()[1:]
                if unit == "kB":
                    return int(value) * 1024
                break
    raise ValueError("proc 상태의 VmRSS 형식을 확인할 수 없습니다")


def _phase_rss():
    """수명 피크와 현재 RSS를 따로 읽고 각 관측 실패의 유형만 남긴다."""
    try:
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
        peak_error = None
    except Exception as error:
        peak = None
        peak_error = type(error).__name__
    try:
        current = _current_rss_bytes()
        current_error = None
    except Exception as error:
        current = None
        current_error = type(error).__name__
    return {
        "proc_peak_rss_bytes": peak, "proc_peak_rss_error_type": peak_error,
        "proc_current_rss_bytes": current, "proc_current_rss_error_type": current_error,
    }


def _plain_dict(value):
    """보고서에 사용하는 진단 매핑의 기본 타입을 제한한다."""
    return value if type(value) is dict else {}


def _safe_type_name(value):
    """예외 타입 필드에 짧은 클래스 식별자만 허용한다."""
    return value if type(value) is str and _TYPE_NAME.fullmatch(value) else None


def _safe_bytes(value):
    """알 수 없는 바이트 수치를 0으로 바꾸지 않는다."""
    return value if type(value) is int and value >= 0 else None


def _valid_limit(name, value):
    """실행 검증과 같은 정수 범위를 보고서의 한도에도 적용한다."""
    lower, upper = _LIMIT_RANGES[name]
    return type(value) is int and value >= lower and (upper is None or value <= upper)


def _safe_limits(values):
    """허용된 한도 이름과 검증된 정수만 복사한다."""
    return {name: values[name] for name in _LIMIT_RANGES if _valid_limit(name, values.get(name))}


def _safe_frames(traceback):
    """안쪽 프레임을 우선 보존하며 제한된 개수의 코드 위치만 남긴다."""
    frames = deque(maxlen=_FRAME_LIMIT)
    while traceback is not None:
        code = traceback.tb_frame.f_code
        filename = Path(code.co_filename).name
        function = code.co_name
        frames.append({
            "file_basename": filename if _FRAME_FILE.fullmatch(filename) else None,
            "function": function if _FRAME_FILE.fullmatch(function) else None,
            "line": traceback.tb_lineno,
        })
        traceback = traceback.tb_next
    return list(frames)


def _safe_error_chain(error):
    """원문 없이 cause/context의 타입과 연결을 최대 12개의 고유 예외까지 기록한다."""
    chain = []
    pending = [(error, "root", None)]
    seen = set()
    while pending and len(chain) < _CHAIN_LIMIT:
        node, relation, parent = pending.pop(0)
        if id(node) in seen:
            continue
        seen.add(id(node))
        index = len(chain)
        chain.append({
            "relation": relation, "parent": parent,
            "error_type": _safe_type_name(type(node).__name__) or "UnknownError",
            "frames": _safe_frames(node.__traceback__),
        })
        for edge, linked in (("cause", node.__cause__), ("context", node.__context__)):
            if linked is not None:
                pending.append((linked, edge, index))
    return chain


def _safe_phase_diagnostics(error):
    """등록된 단계의 RSS 수치와 관측 오류 타입만 직렬화한다."""
    phases = _plain_dict(getattr(error, "phase_diagnostics", None))
    result = {}
    for phase in _RSS_PHASES:
        if phase in phases:
            sample = _plain_dict(phases[phase])
            result[phase] = {
                "proc_peak_rss_bytes": _safe_bytes(sample.get("proc_peak_rss_bytes")),
                "proc_peak_rss_error_type": _safe_type_name(sample.get("proc_peak_rss_error_type")),
                "proc_current_rss_bytes": _safe_bytes(sample.get("proc_current_rss_bytes")),
                "proc_current_rss_error_type": _safe_type_name(sample.get("proc_current_rss_error_type")),
            }
    return result


def _safe_observed(guard):
    """실패 표본과 마지막 통과 표본을 분리하고 미완료 수치를 비워 둔다."""
    attempted = guard.get("sample_attempted") is True
    spill_bytes = _safe_bytes(guard.get("spill_bytes")) if attempted else None
    free_bytes = _safe_bytes(guard.get("free_bytes")) if attempted else None
    last_sample = _plain_dict(guard.get("last_successful_sample"))
    last_spill = _safe_bytes(last_sample.get("spill_bytes"))
    last_free = _safe_bytes(last_sample.get("free_bytes"))
    last_success = (
        {"spill_bytes": last_spill, "free_bytes": last_free}
        if last_spill is not None and last_free is not None else None
    )
    step = guard.get("failure_step")
    if not attempted or type(step) is not str or step not in _SAMPLE_STEPS:
        step = None
    scope = "unavailable"
    if attempted:
        scope = "spill_guard_sample"
    elif last_success is not None:
        scope = "last_successful_sample"
    return {
        "scope": scope,
        "spill_bytes": spill_bytes, "free_bytes": free_bytes,
        "observed_spill_max_bytes_before_failure": _safe_bytes(
            guard.get("observed_spill_max_bytes_before_failure"),
        ) if attempted else None,
        "failed_sample": {
            "attempted": attempted, "completed": spill_bytes is not None and free_bytes is not None,
            "spill_completed": spill_bytes is not None, "free_completed": free_bytes is not None,
        },
        "failure_step": step,
        "last_successful_sample": last_success,
    }


def build_error_report(error, *, limits=None) -> dict:
    """CLI와 API 호출자가 공유할 허용 목록 기반 실패 보고서를 만든다."""
    state = _plain_dict(getattr(error, "_calibration_failure", None))
    phase = state.get("phase")
    if type(phase) is not str or phase not in _FAILURE_PHASES:
        phase = "unknown"
    actual_limits = _safe_limits(_plain_dict(state.get("limits")))
    if phase != "argument_validation":
        actual_limits = {**_safe_limits(_plain_dict(limits)), **actual_limits}

    observer = _plain_dict(getattr(error, "observer_diagnostic", None))
    guard = _plain_dict(getattr(error, "spill_guard_diagnostic", None))
    category = observer.get("message_category")
    if type(category) is not str or category not in _SPILL_REASONS:
        category = None
    if category is not None:
        reason = category
    elif phase == "argument_validation":
        reason = "argument_validation"
    elif isinstance(error, PrefixTooShortError):
        reason = "prefix_too_short"
    elif isinstance(error, RawIntegrityError):
        reason = "raw_integrity_failed"
    elif isinstance(error, KeyboardInterrupt):
        reason = "interrupted"
    else:
        reason = "execution_failed"

    chain = _safe_error_chain(error)
    interrupt_attempted = guard.get("interrupt_attempted") is True
    interrupt_status = guard.get("interrupt_status")
    if not interrupt_attempted:
        interrupt_status = "not_attempted"
    elif type(interrupt_status) is not str or interrupt_status not in ("returned", "failed"):
        interrupt_status = "unknown"
    query_status = guard.get("query_status")
    if type(query_status) is not str or query_status not in ("not_started", "returned", "raised"):
        query_status = "unknown"
    observer_joined = guard.get("observer_joined")
    report = {
        "error_type": chain[0]["error_type"],
        "reason": reason, "phase": phase, "limits": actual_limits,
        "observed": _safe_observed(guard),
        "phase_diagnostics": {} if phase == "argument_validation" else _safe_phase_diagnostics(error),
        "error_chain": chain,
        "interrupt_attempted": interrupt_attempted,
        "interrupt_status": interrupt_status,
        "interrupt_error_type": _safe_type_name(guard.get("interrupt_error_type")),
        "query_status": query_status,
        "observer_joined": observer_joined if type(observer_joined) is bool else None,
    }
    if category is not None:
        exists = observer.get("spill_path_exists_at_failure")
        captured = observer.get("captured_at_utc")
        sample = _plain_dict(observer.get("sample"))
        free_scope = sample.get("free_scope")
        report["observer_diagnostic"] = {
            "message_category": category, "error_type": chain[0]["error_type"],
            "cause_type": _safe_type_name(observer.get("cause_type")),
            "context_type": _safe_type_name(observer.get("context_type")),
            "spill_path_exists_at_failure": exists if type(exists) is bool else None,
            "spill_path_probe_error_type": _safe_type_name(observer.get("spill_path_probe_error_type")),
            "observed_spill_max_bytes_before_failure": report["observed"]["observed_spill_max_bytes_before_failure"],
            "captured_at_utc": captured if type(captured) is str and _UTC_TIMESTAMP.fullmatch(captured) else None,
            "sample": {
                "spill_bytes": _safe_bytes(sample.get("spill_bytes")),
                "free_bytes": _safe_bytes(sample.get("free_bytes")),
                "free_scope": free_scope if type(free_scope) is str
                and free_scope in ("measured", "not_attempted", "unavailable") else "unavailable",
            },
        }
    return report


def run_prefix(
    *, source_root, diagnostic_root, raw_name, expected_sha256, prefix_rows, run_id, code_version,
    batch_rows, memory_limit_bytes, max_spill_bytes, max_output_bytes, min_free_bytes, threads,
    spill_dir_name,
) -> dict:
    """읽기 전용 원본과 독립 진단 lake에서 앞 N개 staging을 검증하고 메타데이터를 돌려준다."""
    phase_diagnostics = {}
    failure_state = {"phase": "argument_validation"}
    try:
        result = _run_prefix(
            source_root=source_root, diagnostic_root=diagnostic_root, raw_name=raw_name,
            expected_sha256=expected_sha256, prefix_rows=prefix_rows, run_id=run_id,
            code_version=code_version, batch_rows=batch_rows, memory_limit_bytes=memory_limit_bytes,
            max_spill_bytes=max_spill_bytes, max_output_bytes=max_output_bytes,
            min_free_bytes=min_free_bytes, threads=threads, spill_dir_name=spill_dir_name,
            phase_diagnostics=phase_diagnostics, failure_state=failure_state,
        )
    except BaseException as error:
        # 원래 실패와 체인을 유지하면서 이미 성공한 경계 및 실패 시점의 RSS를 전달한다.
        phase_diagnostics["failure"] = _phase_rss()
        error.phase_diagnostics = phase_diagnostics
        error._calibration_failure = failure_state
        raise
    result["phase_diagnostics"] = phase_diagnostics
    return result


def _run_prefix(
    *, source_root, diagnostic_root, raw_name, expected_sha256, prefix_rows, run_id, code_version,
    batch_rows, memory_limit_bytes, max_spill_bytes, max_output_bytes, min_free_bytes, threads,
    spill_dir_name, phase_diagnostics, failure_state,
):
    """기존 교정 절차를 실행하고 단계 경계의 RSS를 별도로 수집한다."""
    started = monotonic()
    limits = {
        "prefix_rows": prefix_rows, "batch_rows": batch_rows, "memory_limit_bytes": memory_limit_bytes,
        "max_spill_bytes": max_spill_bytes, "max_output_bytes": max_output_bytes,
        "min_free_bytes": min_free_bytes, "threads": threads,
    }
    for name, value in limits.items():
        if not _valid_limit(name, value):
            raise ValueError("교정 한도 입력의 정수 범위가 올바르지 않습니다")
    for name in (raw_name, run_id, spill_dir_name):
        validate_staging_name(name)
    if not raw_name.endswith(".zip"):
        raise ValueError("ZIP 원본이 필요합니다")
    if type(code_version) is not str or not code_version:
        raise ValueError("코드 버전 식별자가 필요합니다")
    source_event_id(expected_sha256, 1)

    # 루트를 해석한 뒤 비교하여 심볼릭 별칭과 양방향 경로 포함을 함께 막는다.
    source = LocalBackend(source_root, policy=DatasetPolicy("maintenance"))
    diagnostic = LocalBackend(diagnostic_root, policy=DatasetPolicy("real"))
    if source.root.is_relative_to(diagnostic.root) or diagnostic.root.is_relative_to(source.root):
        raise ValueError("원본과 진단 루트는 서로 독립적이어야 합니다")

    failure_state.update(phase="preflight", limits=limits)
    diagnostic._data_path(diagnostic.data).mkdir(parents=True, exist_ok=True)
    run_path = diagnostic._data_path(diagnostic.data / "_staging" / run_id)
    if run_path.exists():
        raise FileExistsError("같은 run의 staging이 이미 존재합니다")
    partition = f"source_file_id={expected_sha256}"
    intermediate_key = ("bronze_real", partition)
    writer_limits = {
        "batch_rows": batch_rows, "max_output_bytes": max_output_bytes,
        "min_free_bytes": min_free_bytes,
    }

    def check_budget(expected_partitions=()):
        """배치 및 단계 경계에서 중간을 포함한 전체 run의 출력과 가용량을 검사한다."""
        return check_run_budget(
            diagnostic, run_id, expected_partitions=expected_partitions, spill_paths=(),
            max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
        )

    def execute():
        """중간·분할·ID gate를 한 번 수행하고 기록 값 대신 계측 메타데이터만 수집한다."""
        if check_budget().output_bytes:
            raise FileExistsError("같은 run의 기존 산출물이 있습니다")
        failure_state["phase"] = "intermediate"
        intermediate, declared_bytes = _stage_prefix(
            source, diagnostic, raw_name, expected_sha256, prefix_rows, run_id, writer_limits,
            after_batch=lambda: check_budget((intermediate_key,)),
        )
        phase_diagnostics["after_intermediate"] = _phase_rss()
        intermediate_bytes = check_budget((intermediate_key,)).output_bytes
        failure_state["phase"] = "split"
        files = list_staging_parquets(
            diagnostic, run_id, "bronze_real", {partition: intermediate.file_count},
        )[partition]
        with closing(_read_intermediate(files, batch_rows)) as records:
            output = write_bronze_staging(
                diagnostic, run_id, expected_sha256, records, **writer_limits,
                after_batch=lambda partitions: check_budget((intermediate_key, *partitions)),
            )
        phase_diagnostics["after_split"] = _phase_rss()
        if not intermediate.row_count == output.input_rows == output.bronze_rows + output.quarantine_rows:
            raise ValueError("중간 및 분할 writer의 행 합계 불일치")
        expected = (intermediate_key, *output.partitions)
        check_budget(expected)
        phase_diagnostics["before_gate"] = _phase_rss()
        failure_state["phase"] = "gate"
        checked, observed = _check_split(diagnostic, run_id, expected_sha256, output, {
            "memory_limit_bytes": memory_limit_bytes, "max_spill_bytes": max_spill_bytes,
            "spill_dir_name": spill_dir_name, "threads": threads, "min_free_bytes": min_free_bytes,
        })
        phase_diagnostics["after_gate"] = _phase_rss()
        failure_state["phase"] = "finalize"
        if (checked.source_records, checked.bronze_rows, checked.quarantine_rows) != (
            intermediate.row_count, output.bronze_rows, output.quarantine_rows,
        ):
            raise ValueError("writer 및 ID gate의 행 합계 불일치")
        budget = check_budget(expected)
        return {
            "run_id": run_id, "code_version": code_version, "source_file_id": expected_sha256,
            "prefix_rows": prefix_rows, "source_record_no_first": 1, "source_record_no_last": prefix_rows,
            "source_records": checked.source_records, "bronze_rows": checked.bronze_rows,
            "quarantine_rows": checked.quarantine_rows, "member_uncompressed_bytes": declared_bytes,
            "raw_container_sha256_verified": True, "full_csv_validated": False,
            "full_member_crc_validated": False,
            "csv_reader_read_ahead_possible": True,
            "intermediate_output_bytes": intermediate_bytes, "output_bytes": budget.output_bytes,
            "final_output_bytes": budget.output_bytes - intermediate_bytes,
            "data_free_bytes": budget.free_bytes,
            "output_budget_scope": "completed_write_checkpoints",
            "memory_limit_scope": "duckdb_gate",
            "spill_sample_interval_seconds": _SPILL_INTERVAL_SECONDS,
            "spill_absolute_peak_guaranteed": False,
            "limits": {
                **writer_limits, "memory_limit_bytes": memory_limit_bytes,
                "max_spill_bytes": max_spill_bytes, "threads": threads,
            },
            **observed,
        }

    # 진단 backend의 일회성 예약만 사용하며 running 종료가 자격을 폐기한다.
    execution = RunExecution.claim(
        diagnostic, run_id, expected_sha256, code_version=code_version,
        read_current_active=lambda source_id: None,
    )
    with execution.running():
        result = execution.stage(execute)
    # Linux의 ru_maxrss는 프로세스 시작 이후의 KiB 최대치이므로 fresh process로 호출한다.
    result["proc_peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    result["proc_peak_rss_scope"] = "process_lifetime"
    result["elapsed_seconds"] = monotonic() - started
    return result


class _ArgumentParser(argparse.ArgumentParser):
    """잘못된 CLI 값과 원문에 포함될 수 있는 민감한 문자열의 출력을 막는다."""

    def error(self, message):
        """파서 원문 대신 상위 CLI에 고정 실패 단계를 전달한다."""
        error = ValueError("교정 CLI 인자가 유효하지 않습니다")
        error._calibration_failure = {"phase": "argument_validation"}
        raise error


def main(argv=None) -> int:
    """명시적인 입력만 받아 동일한 run_prefix를 실행하고 결과 JSON을 출력한다."""
    try:
        parser = _ArgumentParser(description=__doc__, allow_abbrev=False)
        for name in ("source-root", "diagnostic-root", "raw-name", "expected-sha256", "run-id",
                     "code-version", "spill-dir-name"):
            parser.add_argument(f"--{name}", required=True)
        for name in ("prefix-rows", "batch-rows", "memory-limit-bytes", "max-spill-bytes",
                     "max-output-bytes", "min-free-bytes", "threads"):
            parser.add_argument(f"--{name}", required=True, type=int)
        encoded = json.dumps(run_prefix(**vars(parser.parse_args(argv))), ensure_ascii=False)
    except (Exception, KeyboardInterrupt) as error:
        print(json.dumps(build_error_report(error)), file=sys.stderr)
        return 1
    print(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

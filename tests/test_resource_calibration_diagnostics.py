"""합성 ZIP으로 spill 관측 실패의 구조화 진단을 검증한다."""

from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import builtins
import io
import json
import os
from pathlib import Path
import shutil
from threading import Event, current_thread
import zipfile

import pytest

from ingest import split_gate
from ingest.run_execution import ExecutionState, RunExecution
from lake_io.local import LocalBackend
from lake_io.policy import DatasetPolicy
from scripts import resource_calibration as runner


MARKER = "synthetic-private-marker-should-not-be-logged"
SUCCESS_PHASES = ("after_intermediate", "after_split", "before_gate", "after_gate")
DIAGNOSTIC_FIELDS = {
    "message_category", "error_type", "cause_type", "context_type",
    "spill_path_exists_at_failure", "spill_path_probe_error_type",
    "observed_spill_max_bytes_before_failure", "captured_at_utc", "sample",
}


@pytest.fixture
def prefix_fixture(tmp_path):
    """두 레코드짜리 ZIP과 별도 진단 lake로 생산 경로를 호출한다."""
    source = tmp_path / "source"
    raw = source / "raw"
    raw.mkdir(parents=True)
    member = (
        "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
        "2019-10-01 00:00:00 UTC,view,1,2,,,1.00,3,session\n"
        "2019-10-01 01:00:00 UTC,view,4,2,,,2.00,3,session\n"
    )
    path = raw / "fixture.zip"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as container:
        container.writestr("fixture.csv", member)
    digest = sha256(path.read_bytes()).hexdigest()
    diagnostic = tmp_path / "diagnostic"
    options = dict(
        source_root=source, diagnostic_root=diagnostic, raw_name=path.name,
        expected_sha256=digest, prefix_rows=1, run_id="fixture-diagnostic",
        code_version="cc81c650a196d0fbe63d9ce11213e00423814461", batch_rows=1,
        memory_limit_bytes=64 * 1024 * 1024, max_spill_bytes=0,
        max_output_bytes=1024 * 1024, min_free_bytes=0, threads=1,
        spill_dir_name="fixture-spill",
    )
    yield options
    assert sha256(path.read_bytes()).hexdigest() == digest
    assert not (source / "data").exists()


def assert_observer_details(
    error, *, expected_root, expected_probe_type=None, expected_peak=0,
    expected_category="spill_sample_failed",
):
    """진단의 고정 필드와 예외 체인 타입, 실패 순간의 측정값을 확인한다."""
    diagnostic = error.observer_diagnostic
    assert set(diagnostic) == DIAGNOSTIC_FIELDS
    assert diagnostic["message_category"] == expected_category
    assert diagnostic["spill_path_exists_at_failure"] is expected_root
    assert diagnostic["spill_path_probe_error_type"] == expected_probe_type
    assert diagnostic["error_type"] == type(error).__name__
    assert diagnostic["cause_type"] == (type(error.__cause__).__name__ if error.__cause__ else None)
    assert diagnostic["context_type"] == (type(error.__context__).__name__ if error.__context__ else None)
    assert diagnostic["observed_spill_max_bytes_before_failure"] == expected_peak
    captured = datetime.fromisoformat(diagnostic["captured_at_utc"])
    assert captured.utcoffset() == timezone.utc.utcoffset(captured)
    assert MARKER not in json.dumps(diagnostic)
    assert str(error) not in json.dumps(diagnostic)
    return diagnostic


@pytest.mark.parametrize("root_state", ["present", "removed", "probe-denied"])
def test_sample_permission_error_records_only_safe_metadata(prefix_fixture, monkeypatch, capsys, root_state):
    """첫 표본 오류의 객체와 실패 순간의 root 존재 여부를 확인한다."""
    scan = LocalBackend._scan_staging
    failure = PermissionError(13, MARKER, Path(MARKER))
    cause = OSError(MARKER)
    spill_roots = []
    probes = []
    original_stat = Path.stat

    def scan_with_permission_error(path):
        if path.name.startswith("fixture-spill-"):
            if root_state == "removed":
                path.rmdir()
            spill_roots.append(path)
            raise failure from cause
        return scan(path)

    def stat_with_probe_failure(path, *args, **kwargs):
        if root_state == "probe-denied" and path in spill_roots and not probes:
            probes.append(path)
            raise PermissionError(13, MARKER, path)
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_with_permission_error))
    monkeypatch.setattr(Path, "stat", stat_with_probe_failure)
    with pytest.raises(PermissionError) as caught:
        runner.run_prefix(**prefix_fixture)
    assert caught.value is failure
    assert caught.value.__cause__ is cause
    assert bool(probes) == (root_state == "probe-denied")
    assert len(spill_roots) == 1 and not spill_roots[0].exists()
    assert_observer_details(
        caught.value, expected_root={"present": True, "removed": False, "probe-denied": None}[root_state],
        expected_probe_type="PermissionError" if root_state == "probe-denied" else None,
    )
    assert capsys.readouterr() == ("", "")


def test_sample_file_disappearance_keeps_underlying_failure(prefix_fixture, monkeypatch, capsys):
    """scanner가 반환한 합성 파일이 크기 조회 전에 사라져도 예외 유형을 보존한다."""
    scan = LocalBackend._scan_staging

    def scan_then_unlink(path):
        if not path.name.startswith("fixture-spill-"):
            return scan(path)
        vanished = path / MARKER
        vanished.write_bytes(b"synthetic spill")
        paths = scan(path)
        vanished.unlink()
        return paths

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_then_unlink))
    with pytest.raises(FileNotFoundError) as caught:
        runner.run_prefix(**prefix_fixture)
    assert Path(caught.value.filename).name == MARKER
    assert_observer_details(caught.value, expected_root=True)
    report = runner.build_error_report(caught.value)
    assert report["reason"] == "spill_sample_failed"
    assert report["observed"]["spill_bytes"] is None
    assert report["observed"]["free_bytes"] is None
    assert MARKER not in json.dumps(report)
    assert capsys.readouterr() == ("", "")


def trace_gate_connection(monkeypatch, on_query, on_interrupt):
    """실제 소형 DuckDB 연결의 쿼리와 interrupt 경로를 관찰한다."""
    connect = split_gate.duckdb.connect

    class ObservedConnection:
        """생산 gate가 연 연결로 쿼리와 취소를 전달한다."""

        def __init__(self, connection, config):
            self.connection = connection
            self.config = config

        def execute(self, query, *args):
            if "GROUP BY GROUPING SETS" in query:
                on_query(Path(self.config["temp_directory"]), query, args, self.connection)
            return self.connection.execute(query, *args)

        def interrupt(self):
            self.connection.interrupt()
            on_interrupt()

    @contextmanager
    def connect_observed(database, *, config):
        with connect(database, config=config) as connection:
            yield ObservedConnection(connection, config)

    monkeypatch.setattr(split_gate.duckdb, "connect", connect_observed)


@pytest.mark.parametrize(
    ("guard", "interrupt_fails"),
    [("spill", False), ("spill", True), ("free", True)],
    ids=["spill", "spill-interrupt-failed", "free-interrupt-failed"],
)
def test_background_spill_guard_preserves_cause_and_interrupts(
    prefix_fixture, monkeypatch, capsys, guard, interrupt_fails,
):
    """spill·가용량 상한의 검사 순서와 취소 예외의 독립 진단을 확인한다."""
    interrupted = Event()
    sampled = Event()
    scan = LocalBackend._scan_staging
    disk_usage = shutil.disk_usage
    observer_threads = []
    spill_checks = []
    spill_roots = []
    original_event = runner.Event
    waits = []

    class WatchedEvent(original_event):
        """실제 이벤트 동작을 유지하며 observer가 요청한 주기를 기록한다."""

        def wait(self, timeout=None):
            waits.append(timeout)
            return super().wait(timeout)

    def scan_with_gate_boundary(path):
        if path.name.startswith("fixture-spill-") and current_thread() is not main_thread:
            assert sampled.wait(timeout=3)
            observer_threads.append(current_thread())
        return scan(path)

    def disk_usage_observed(path):
        if Path(path).name.startswith("fixture-spill-"):
            spill_checks.append(current_thread())
            if guard == "free":
                usage = disk_usage(path)
                return usage._replace(free=0 if current_thread() is not main_thread else 100)
        return disk_usage(path)

    def before_query(spill, query, args, connection):
        spill_roots.append(spill)
        (spill / MARKER).write_bytes(b"x")
        sampled.set()
        assert interrupted.wait(timeout=3)
        # 실행 중 SQL 취소와 함께 바깥 예외의 기존 context가 보존되는지 확인한다.
        raise sql_failure

    def interrupt_observed():
        interrupted.set()
        if interrupt_fails:
            raise PermissionError(13, MARKER)

    main_thread = current_thread()
    sql_failure = RuntimeError(MARKER)
    category = "spill_cap_exceeded" if guard == "spill" else "free_bytes_below_minimum"
    if guard == "free":
        prefix_fixture.update(max_spill_bytes=1, min_free_bytes=1)
    monkeypatch.setattr(runner, "Event", WatchedEvent)
    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_with_gate_boundary))
    monkeypatch.setattr(shutil, "disk_usage", disk_usage_observed)
    trace_gate_connection(monkeypatch, before_query, interrupt_observed)

    with pytest.raises(runner.SpillObservationError) as caught:
        runner.run_prefix(**prefix_fixture)
    assert type(caught.value.__cause__) is runner.SpillObservationError
    assert caught.value.__context__ is sql_failure
    assert len(observer_threads) == 1 and not observer_threads[0].is_alive()
    assert len(spill_roots) == 1 and not spill_roots[0].exists()
    assert spill_checks == ([main_thread] if guard == "spill" else [main_thread, observer_threads[0]])
    assert waits == [0.05]
    # 공식 실패 시점 스냅샷에서 실제 0과 단축 평가로 읽지 않은 값을 구분한다.
    sample = caught.value.observer_diagnostic["sample"]
    assert sample == {
        "spill_bytes": 1,
        "free_bytes": None if guard == "spill" else 0,
        "free_scope": "not_attempted" if guard == "spill" else "measured",
    }
    assert_observer_details(
        caught.value, expected_root=True, expected_peak=1, expected_category=category,
    )
    report_builder = getattr(runner, "build_error_report", None)
    assert callable(report_builder), "관측 및 취소 실패를 직렬화할 공통 안전 API가 필요하다"
    report = report_builder(caught.value)
    assert report["interrupt_attempted"] is True
    assert report["interrupt_error_type"] == ("PermissionError" if interrupt_fails else None)
    assert report["interrupt_status"] == ("failed" if interrupt_fails else "returned")
    assert report["query_status"] == "raised"
    assert report["observer_joined"] is True
    assert report["reason"] == category
    assert report["phase"] == "gate"
    assert report["observed"]["scope"] == "spill_guard_sample"
    assert report["observed"]["spill_bytes"] == 1
    assert report["observed"]["free_bytes"] == (None if guard == "spill" else 0)
    assert report["observer_diagnostic"]["sample"] == sample
    assert report["observed"]["last_successful_sample"]["spill_bytes"] == 0
    assert report["observed"]["failed_sample"] == {
        "attempted": True, "completed": guard == "free",
        "spill_completed": True, "free_completed": guard == "free",
    }
    assert report["observed"]["failure_step"] == ("spill_cap_check" if guard == "spill" else "free_floor_check")
    assert report["limits"]["max_spill_bytes"] == prefix_fixture["max_spill_bytes"]
    assert report["limits"]["min_free_bytes"] == prefix_fixture["min_free_bytes"]
    assert [(item["relation"], item["error_type"]) for item in report["error_chain"]] == [
        ("root", "SpillObservationError"),
        ("cause", "SpillObservationError"),
        ("context", "RuntimeError"),
    ]
    assert MARKER not in json.dumps(report)
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("scenario", ["disk-read", "scan-race", "lstat-race", "native-and-race"])
def test_failed_observation_is_separate_from_last_completed_sample(
    prefix_fixture, monkeypatch, capsys, scenario,
):
    """직전 성공 표본과 불완전한 실패 표본을 실제 scanner·SQL 경로에서 구분한다."""
    main = current_thread()
    ready = Event()
    interrupted = Event()
    scan = LocalBackend._scan_staging
    lstat = os.lstat
    disk_usage = shutil.disk_usage
    abort = RunExecution.abort
    spill_roots = []
    disk_reads = []
    observer_threads = []
    executions = set()
    native_errors = []
    prefix_fixture["max_spill_bytes"] = 16
    injected_disk_error = PermissionError(13, MARKER)

    def scan_observed(path):
        if not path.name.startswith("fixture-spill-"):
            return scan(path)
        victim = path / MARKER
        if current_thread() is main:
            victim.write_bytes(b"abc")
            return scan(path)
        assert ready.wait(timeout=3)
        observer_threads.append(current_thread())
        paths = scan(path)
        if scenario in {"lstat-race", "native-and-race"}:
            victim.unlink()
        return paths

    def stat_observed(path, *args, **kwargs):
        # 승인 scanner가 열거한 바로 그 합성 파일을 scanner의 lstat 전에 없앤다.
        if (scenario == "scan-race" and current_thread() is not main
                and isinstance(path, (str, Path)) and Path(path).name == MARKER):
            Path(path).unlink()
        return lstat(path, *args, **kwargs)

    def disk_usage_observed(path):
        if Path(path).name.startswith("fixture-spill-"):
            disk_reads.append(current_thread())
            if current_thread() is not main and scenario == "disk-read":
                raise injected_disk_error
            return disk_usage(path)._replace(free=100)
        return disk_usage(path)

    def abort_observed(execution):
        executions.add(execution)
        return abort(execution)

    def before_query(spill, query, args, connection):
        spill_roots.append(spill)
        (spill / MARKER).write_bytes(b"abcde")
        ready.set()
        assert interrupted.wait(timeout=3)
        if scenario == "native-and-race":
            try:
                connection.execute("SELECT CAST('synthetic-invalid' AS INTEGER)").fetchall()
            except split_gate.duckdb.ConversionException as error:
                native_errors.append(error)
                raise

    def interrupt_fails():
        interrupted.set()
        raise PermissionError(13, MARKER)

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_observed))
    monkeypatch.setattr(os, "lstat", stat_observed)
    monkeypatch.setattr(shutil, "disk_usage", disk_usage_observed)
    monkeypatch.setattr(RunExecution, "abort", abort_observed)
    trace_gate_connection(monkeypatch, before_query, interrupt_fails)

    with pytest.raises(runner.SpillObservationError) as caught:
        runner.run_prefix(**prefix_fixture)
    assert len(observer_threads) == len(spill_roots) == len(executions) == 1
    assert not observer_threads[0].is_alive()
    assert not spill_roots[0].exists()
    assert next(iter(executions)).state is ExecutionState.ABORTED
    assert disk_reads == ([main, observer_threads[0]] if scenario == "disk-read" else [main])
    if scenario == "disk-read":
        assert caught.value.__cause__ is injected_disk_error
    else:
        assert isinstance(caught.value.__cause__, FileNotFoundError)
    if scenario == "native-and-race":
        assert native_errors == [caught.value.__context__]

    sample = caught.value.observer_diagnostic["sample"]
    assert sample == {
        "spill_bytes": 5 if scenario == "disk-read" else None,
        "free_bytes": None,
        "free_scope": "unavailable" if scenario == "disk-read" else "not_attempted",
    }
    report = runner.build_error_report(caught.value)
    assert report["observer_diagnostic"]["sample"] == sample
    assert report["interrupt_attempted"] is True
    assert report["interrupt_error_type"] == "PermissionError"
    assert report["interrupt_status"] == "failed"
    assert report["observer_joined"] is True
    assert report["query_status"] == ("raised" if scenario == "native-and-race" else "returned")
    assert report["reason"] == "spill_sample_failed"
    assert report["phase"] == "gate"
    assert report["observed"]["spill_bytes"] == (5 if scenario == "disk-read" else None)
    assert report["observed"]["free_bytes"] is None
    last_sample = report["observed"]["last_successful_sample"]
    failed_sample = report["observed"]["failed_sample"]
    assert (last_sample["spill_bytes"], last_sample["free_bytes"]) == (3, 100)
    assert failed_sample["attempted"] is True and failed_sample["completed"] is False
    assert failed_sample["spill_completed"] is (scenario == "disk-read")
    assert failed_sample["free_completed"] is False
    assert report["observed"]["failure_step"] == {
        "disk-read": "disk_usage",
        "scan-race": "spill_scan",
        "lstat-race": "spill_file_lstat",
        "native-and-race": "spill_file_lstat",
    }[scenario]
    chain = report["error_chain"]
    assert [(item["relation"], item["error_type"]) for item in chain[:2]] == [
        ("root", "SpillObservationError"),
        ("cause", "PermissionError" if scenario == "disk-read" else "FileNotFoundError"),
    ]
    if scenario == "native-and-race":
        assert (chain[2]["relation"], chain[2]["error_type"]) == ("context", "ConversionException")
        assert any(frame["function"] == "before_query" for frame in chain[2]["frames"])
    for item in chain:
        assert item["frames"]
        for frame in item["frames"]:
            assert set(frame) == {"file_basename", "function", "line"}
            basename = frame["file_basename"]
            assert basename is None or Path(basename).name == basename
            assert type(frame["line"]) is int and frame["line"] > 0
    encoded = json.dumps(report)
    assert MARKER not in encoded and "synthetic-invalid" not in encoded
    assert str(prefix_fixture["diagnostic_root"]) not in encoded
    assert capsys.readouterr() == ("", "")


def test_cli_invalid_value_reports_safe_argument_phase(capsys):
    """검증되지 않은 CLI 입력에서 값이나 원문을 내보내지 않고 실패 단계를 알린다."""
    assert runner.main(["--threads", MARKER]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert MARKER not in captured.err
    report = json.loads(captured.err)
    assert report["phase"] == "argument_validation"
    assert report["reason"] == "argument_validation"
    assert report["limits"] == {}
    assert report["observed"]["scope"] == "unavailable"
    assert report["observed"]["spill_bytes"] is report["observed"]["free_bytes"] is None
    assert report["interrupt_attempted"] is False
    assert report["interrupt_error_type"] is None


def test_cli_and_api_serialize_same_gate_failure(prefix_fixture, monkeypatch, capsys):
    """실제 CLI 진입점과 API 호출자가 동일한 안전 실패 정보를 받는지 확인한다."""
    scan = LocalBackend._scan_staging
    original_run_prefix = runner.run_prefix
    captured_errors = []
    cause = OSError(MARKER)
    failure = PermissionError(13, MARKER, Path(MARKER))

    def scan_fails(path):
        if path.name.startswith("fixture-spill-"):
            raise failure from cause
        return scan(path)

    def capture_failure(**options):
        try:
            return original_run_prefix(**options)
        except PermissionError as error:
            captured_errors.append(error)
            raise

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_fails))
    monkeypatch.setattr(runner, "run_prefix", capture_failure)
    argv = []
    for name, value in prefix_fixture.items():
        argv.extend((f"--{name.replace('_', '-')}", str(value)))

    assert runner.main(argv) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert MARKER not in captured.err and str(prefix_fixture["diagnostic_root"]) not in captured.err
    report = json.loads(captured.err)
    assert captured_errors == [failure]
    assert captured_errors[0].__cause__ is cause
    assert report["error_type"] == "PermissionError"
    assert report["reason"] == "spill_sample_failed"
    assert report["phase"] == "gate"
    assert report["limits"]["max_spill_bytes"] == 0
    assert all(type(value) is int for value in report["limits"].values())
    assert report["interrupt_attempted"] is False
    assert report["interrupt_error_type"] is None
    assert [(item["relation"], item["error_type"]) for item in report["error_chain"]] == [
        ("root", "PermissionError"), ("cause", "OSError"),
    ]
    assert report == runner.build_error_report(failure)


def test_phase_rss_diagnostics_follow_successful_pipeline(prefix_fixture, monkeypatch):
    """단계 계측을 추가해도 생산 gate 쿼리와 정상 spill 표본 수가 유지된다."""
    waits = []
    scans = []
    queries = []
    scan = LocalBackend._scan_staging
    main_thread = current_thread()

    class StopOnlyEvent(Event):
        """첫 주기 요청을 기록하고 실제 종료 신호까지 기다린다."""

        def wait(self, timeout=None):
            waits.append(timeout)
            return super().wait()

    def scan_observed(path):
        if path.name.startswith("fixture-spill-"):
            scans.append(current_thread())
        return scan(path)

    def capture_query(spill, query, args, connection):
        queries.append((query, args))

    monkeypatch.setattr(runner, "Event", StopOnlyEvent)
    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_observed))
    trace_gate_connection(monkeypatch, capture_query, lambda: pytest.fail("정상 실행에서 SQL 취소"))
    result = runner.run_prefix(**prefix_fixture)
    assert (result["source_records"], result["bronze_rows"], result["quarantine_rows"]) == (1, 1, 0)
    assert result["spill_sample_interval_seconds"] == 0.05
    assert result["spill_samples"] == 2
    assert result["observed_spill_max_bytes"] == 0
    assert waits == [0.05] and scans == [main_thread, main_thread]

    # 동일한 합성 staging을 생산 함수에 직접 넘겨 SQL과 바인딩을 비교한다.
    backend = LocalBackend(prefix_fixture["diagnostic_root"], policy=DatasetPolicy("real"))
    original = split_gate.validate_split_staging(
        backend, prefix_fixture["run_id"], prefix_fixture["expected_sha256"],
        expected_source_records=1,
        expected_partitions={("bronze_real", "event_date=2019-10-01"): split_gate.SplitPartitionCounts(1, 1)},
        memory_limit_bytes=prefix_fixture["memory_limit_bytes"],
        max_spill_bytes=0, spill_dir_name="reference-spill",
    )
    assert original.source_records == original.bronze_rows == 1
    assert len(queries) == 2 and queries[0] == queries[1]
    phases = result["phase_diagnostics"]
    assert tuple(phases) == SUCCESS_PHASES
    for phase in phases.values():
        assert phase["proc_peak_rss_bytes"] > 0
        assert phase["proc_current_rss_bytes"] > 0
        assert phase["proc_peak_rss_error_type"] is None
        assert phase["proc_current_rss_error_type"] is None
    peaks = [phase["proc_peak_rss_bytes"] for phase in phases.values()]
    assert peaks == sorted(peaks)


def deny_current_rss_read(monkeypatch):
    """합성 표식이 포함된 /proc 읽기 오류를 주입한다."""
    def wrap(original):
        def open_observed(file, *args, **kwargs):
            if str(file) == "/proc/self/status":
                raise PermissionError(13, MARKER, file)
            return original(file, *args, **kwargs)

        return open_observed

    monkeypatch.setattr(builtins, "open", wrap(builtins.open))
    monkeypatch.setattr(io, "open", wrap(io.open))


def test_phase_current_rss_read_failure_does_not_reject_success(prefix_fixture, monkeypatch, capsys):
    """현재 RSS 읽기 오류를 기록하고 기존 성공 집계와 피크 메타데이터를 반환한다."""
    deny_current_rss_read(monkeypatch)
    result = runner.run_prefix(**prefix_fixture)
    assert result["source_records"] == 1
    assert result["proc_peak_rss_bytes"] > 0
    phases = result["phase_diagnostics"]
    assert tuple(phases) == SUCCESS_PHASES
    for phase in phases.values():
        assert phase["proc_current_rss_bytes"] is None
        assert phase["proc_current_rss_error_type"] == "PermissionError"
        assert phase["proc_peak_rss_bytes"] > 0
    assert MARKER not in json.dumps(phases)
    assert capsys.readouterr() == ("", "")


def test_phase_current_rss_read_failure_does_not_replace_spill_error(prefix_fixture, monkeypatch, capsys):
    """spill 관측 실패와 동시에 RSS 읽기가 실패해도 원래 예외를 유지한다."""
    deny_current_rss_read(monkeypatch)
    scan = LocalBackend._scan_staging
    failure = PermissionError(13, MARKER)

    def scan_with_permission_error(path):
        if path.name.startswith("fixture-spill-"):
            raise failure
        return scan(path)

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_with_permission_error))
    with pytest.raises(PermissionError) as caught:
        runner.run_prefix(**prefix_fixture)
    assert caught.value is failure
    phases = caught.value.phase_diagnostics
    assert tuple(phases) == (*SUCCESS_PHASES[:-1], "failure")
    assert phases["failure"]["proc_current_rss_bytes"] is None
    assert phases["failure"]["proc_current_rss_error_type"] == "PermissionError"
    assert phases["failure"]["proc_peak_rss_bytes"] > 0
    assert MARKER not in json.dumps(phases)
    assert capsys.readouterr() == ("", "")


def test_phase_peak_rss_read_failure_does_not_replace_success(prefix_fixture, monkeypatch, capsys):
    """첫 단계의 피크 관측만 실패해도 이후 단계와 기존 프로세스 피크 값이 남는다."""
    original = runner.resource.getrusage
    calls = []

    def first_read_fails(who):
        calls.append(who)
        if len(calls) == 1:
            raise OSError(MARKER)
        return original(who)

    monkeypatch.setattr(runner.resource, "getrusage", first_read_fails)
    result = runner.run_prefix(**prefix_fixture)
    phases = result["phase_diagnostics"]
    assert tuple(phases) == SUCCESS_PHASES
    first = phases["after_intermediate"]
    assert first["proc_peak_rss_bytes"] is None
    assert first["proc_peak_rss_error_type"] == "OSError"
    assert first["proc_current_rss_bytes"] > 0
    assert phases["after_split"]["proc_peak_rss_bytes"] > 0
    assert result["proc_peak_rss_bytes"] > 0
    assert MARKER not in json.dumps(phases)
    assert capsys.readouterr() == ("", "")

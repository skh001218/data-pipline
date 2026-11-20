"""합성 ZIP으로 prefix 교정의 읽기 전용 및 단계 경계 계약을 검증한다."""

from datetime import datetime, timedelta
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Event, enumerate as active_threads
from types import SimpleNamespace
import zipfile

import pyarrow.parquet as pq
import pytest

from ingest.identity import source_event_id
from ingest import split_gate
from lake_io.local import LocalBackend
from lake_io import raw_reader
from scripts import resource_calibration as calibration


_HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
_ROW = '2019-10-01 00:00:00 UTC,view,1,2,,"합성\n브랜드",1.0,3,fixture\n'
_TAIL = '"' + "x" * 25_000


@pytest.fixture
def arguments(tmp_path):
    """후미 미완성 논리 행을 포함한 원본과 독립 진단 경로를 제공한다."""
    source = tmp_path / "source"
    (source / "raw").mkdir(parents=True)
    path = source / "raw" / "fixture.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("fixture.csv", _HEADER + _ROW + "bad,row\n" + _TAIL)
    return dict(
        source_root=source, diagnostic_root=tmp_path / "diagnostic", raw_name=path.name,
        expected_sha256=sha256(path.read_bytes()).hexdigest(), prefix_rows=2,
        run_id="unit-prefix", code_version="unit", batch_rows=1,
        memory_limit_bytes=64 << 20, max_spill_bytes=2 << 20,
        max_output_bytes=2 << 20, min_free_bytes=0, threads=2, spill_dir_name="spill",
    )


def test_prefix_uses_readonly_raw_and_preserves_ids(arguments, monkeypatch):
    """raw 앞뒤의 해시 검사 및 원본 ID, 실제 출력합계와 gate 설정을 확인한다."""
    original_open = raw_reader.os.open
    original_check = raw_reader._check_content
    root = arguments["source_root"]
    path = root / "raw" / arguments["raw_name"]
    before = path.read_bytes()
    before_stat = path.stat()
    opened_read_only = []
    hashes = []

    def record_open(name, flags, *args, **kwargs):
        # 디스크립터 기준 raw 파일 열기에도 쓰기 플래그가 없어야 한다.
        if name == path.name:
            opened_read_only.append(flags & os.O_ACCMODE)
        return original_open(name, flags, *args, **kwargs)

    def record_check(source, expected):
        # 생산 raw 검증 호출을 기록하고 실제 검사를 계속 수행한다.
        hashes.append(expected)
        return original_check(source, expected)

    monkeypatch.setattr(raw_reader.os, "open", record_open)
    monkeypatch.setattr(raw_reader, "_check_content", record_check)
    result = calibration.run_prefix(**arguments)

    digest = arguments["expected_sha256"]
    assert opened_read_only == [os.O_RDONLY]
    assert hashes == [digest, digest]
    assert path.read_bytes() == before
    assert path.stat().st_mtime_ns == before_stat.st_mtime_ns
    assert list(root.iterdir()) == [root / "raw"]
    assert result["source_file_id"] == digest
    assert result["source_records"] == 2
    assert result["bronze_rows"] == result["quarantine_rows"] == 1
    assert result["duckdb_threads"] == 2
    assert result["full_csv_validated"] is False
    assert result["full_member_crc_validated"] is False
    assert "합성" not in json.dumps(result, ensure_ascii=False)
    data = arguments["diagnostic_root"] / "data"
    files = list((data / "_staging").rglob("*.parquet"))
    intermediate = [p for p in files if p.parent.name == f"source_file_id={digest}"
                    and p.parent.parent.name == "bronze_real"]
    assert result["intermediate_output_bytes"] == sum(p.stat().st_size for p in intermediate)
    assert result["output_bytes"] == sum(p.stat().st_size for p in files)
    assert result["final_output_bytes"] == result["output_bytes"] - result["intermediate_output_bytes"]
    for paths in (intermediate, [p for p in files if p not in intermediate]):
        ids = sorted(
            (row["source_file_id"], row["source_record_no"], row["source_event_id"])
            for p in paths
            for row in pq.ParquetFile(p).read(columns=[
                "source_file_id", "source_record_no", "source_event_id",
            ]).to_pylist()
        )
        assert ids == [(digest, i, source_event_id(digest, i)) for i in (1, 2)]


@pytest.mark.parametrize("field,value", [
    ("threads", 5), ("threads", True), ("batch_rows", 0), ("batch_rows", 1.5),
    ("memory_limit_bytes", False), ("prefix_rows", 0), ("max_spill_bytes", -1),
])
def test_invalid_limits_have_no_side_effects(arguments, field, value):
    """수치 인자를 검사한 후에만 진단 경로를 생성한다."""
    arguments[field] = value
    with pytest.raises(ValueError):
        calibration.run_prefix(**arguments)
    assert not arguments["diagnostic_root"].exists()


@pytest.mark.parametrize("relationship", ["same", "ancestor", "descendant", "alias"])
def test_overlapping_roots_rejected(arguments, relationship):
    """직접 중첩과 심볼릭 별칭으로 원본 경로에 기록하는 것을 막는다."""
    root = arguments["source_root"]
    if relationship == "alias":
        arguments["diagnostic_root"].symlink_to(root, target_is_directory=True)
    else:
        arguments["diagnostic_root"] = {
            "same": root, "ancestor": root.parent, "descendant": root / "diagnostic",
        }[relationship]
    with pytest.raises(ValueError):
        calibration.run_prefix(**arguments)
    assert list(root.iterdir()) == [root / "raw"]


def test_short_prefix_reports_safe_error(arguments, capsys):
    """부족한 입력을 명확히 분류하면서 CLI에서 레코드와 원문 예외를 숨긴다."""
    raw = arguments["source_root"] / "raw" / arguments["raw_name"]
    with zipfile.ZipFile(raw, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("fixture.csv", _HEADER + _ROW)
    arguments["expected_sha256"] = sha256(raw.read_bytes()).hexdigest()
    argv = [part for key, value in arguments.items()
            for part in (f"--{key.replace('_', '-')}", str(value))]
    assert calibration.main(argv) == 1
    channels = capsys.readouterr()
    report = json.loads(channels.err)
    assert report["error_type"] == "PrefixTooShortError"
    assert report["reason"] == "prefix_too_short"
    assert report["phase"] == "intermediate"
    assert report["limits"]["prefix_rows"] == 2
    assert report["observed"]["spill_bytes"] is None
    assert channels.out == ""


def test_output_checkpoint_stops_before_split(arguments, monkeypatch):
    """중간 출력이 전체 run 상한을 넘는 즉시 후속 단계 진입을 막는다."""
    arguments["max_output_bytes"] = 1

    def unexpected(*args, **kwargs):
        pytest.fail("중간 출력 상한 초과 후 분할 writer 호출")

    monkeypatch.setattr(calibration, "write_bronze_staging", unexpected)
    with pytest.raises(ValueError):
        calibration.run_prefix(**arguments)


def test_unread_member_tail_is_not_drained(arguments):
    """앞 행 이후에만 CRC가 틀린 합성 멤버를 읽지 않고 교정을 완료한다."""
    raw = arguments["source_root"] / "raw" / arguments["raw_name"]
    marker = b"tail-marker-for-crc"
    with zipfile.ZipFile(raw, "w", zipfile.ZIP_STORED) as archive:
        archive.writestr("fixture.csv", (_HEADER + _ROW + "bad,row\n" + _TAIL).encode() + marker)
    raw.write_bytes(raw.read_bytes().replace(marker, b"Tail-marker-for-crc"))
    arguments["expected_sha256"] = sha256(raw.read_bytes()).hexdigest()
    assert calibration.run_prefix(**arguments)["full_member_crc_validated"] is False


def test_failed_raw_final_check_stops_before_split(arguments, monkeypatch):
    """중간 stage가 성공해도 raw 정상 종료 검사 실패 후에는 분할하지 않는다."""
    original = raw_reader._check_content
    checks = 0

    def fail_on_exit(source, expected):
        # 두 번째 검사 호출만 합성 무결성 실패로 바꾼다.
        nonlocal checks
        checks += 1
        if checks == 2:
            raise raw_reader.RawIntegrityError("합성 raw 변경")
        return original(source, expected)

    def unexpected(*args, **kwargs):
        pytest.fail("raw 종료 검사 실패 후 분할 writer 호출")

    monkeypatch.setattr(raw_reader, "_check_content", fail_on_exit)
    monkeypatch.setattr(calibration, "write_bronze_staging", unexpected)
    with pytest.raises(raw_reader.RawIntegrityError):
        calibration.run_prefix(**arguments)
    assert checks == 2


def test_existing_version_with_same_run_is_not_counted_as_new_output(arguments):
    """같은 run ID의 기존 버전을 새 중간 출력으로 합산하지 않는다."""
    data = arguments["diagnostic_root"] / "data"
    version = data / "bronze_real" / "event_date=2019-10-01" / f"v={arguments['run_id']}"
    version.mkdir(parents=True)
    existing = version / "existing.parquet"
    existing.write_bytes(b"other fixture")
    with pytest.raises(FileExistsError):
        calibration.run_prefix(**arguments)
    assert existing.read_bytes() == b"other fixture"
    assert not (data / "_staging").exists()


def test_fresh_cli_emits_only_diagnostic_metadata(arguments):
    """별도 Python 프로세스에서 같은 함수를 호출하고 관측 범위를 명시한다."""
    argv = [part for key, value in arguments.items()
            for part in (f"--{key.replace('_', '-')}", str(value))]
    completed = subprocess.run(
        [sys.executable, "-m", "scripts.resource_calibration", *argv],
        check=True, capture_output=True, text=True,
    )
    result = json.loads(completed.stdout)
    assert completed.stderr == ""
    assert result["proc_peak_rss_bytes"] > 0
    assert result["proc_peak_rss_scope"] == "process_lifetime"
    assert result["memory_limit_scope"] == "duckdb_gate"
    assert result["output_budget_scope"] == "completed_write_checkpoints"
    assert result["csv_reader_read_ahead_possible"] is True
    assert result["spill_samples"] >= 2
    assert result["spill_sample_interval_seconds"] > 0
    assert result["spill_absolute_peak_guaranteed"] is False
    assert result["elapsed_seconds"] > 0
    assert "fixture" not in completed.stdout


def _assert_observer_diagnostic(
    error, *, category, exists, probe_error=None, peak=0,
    spill_bytes=None, free_bytes=None, free_scope="not_attempted",
):
    """실패 진단의 허용 필드, 예외 타입 및 UTC 형식을 확인한다."""
    diagnostic = error.observer_diagnostic
    captured = datetime.fromisoformat(diagnostic["captured_at_utc"])
    assert captured.utcoffset() == timedelta(0)
    assert diagnostic == {
        "message_category": category,
        "error_type": type(error).__name__,
        "cause_type": type(error.__cause__).__name__ if error.__cause__ is not None else None,
        "context_type": type(error.__context__).__name__ if error.__context__ is not None else None,
        "spill_path_exists_at_failure": exists,
        "spill_path_probe_error_type": probe_error,
        "observed_spill_max_bytes_before_failure": peak,
        "captured_at_utc": diagnostic["captured_at_utc"],
        "sample": {"spill_bytes": spill_bytes, "free_bytes": free_bytes, "free_scope": free_scope},
    }
    assert "synthetic-secret" not in json.dumps(diagnostic)


def test_observer_cap_failure_keeps_original_threshold_order(arguments, monkeypatch):
    """cap 0을 초과하면 가용량을 읽지 않고 정리 전 경로 상태를 기록한다."""
    arguments["max_spill_bytes"] = 0
    scan = LocalBackend._scan_staging
    disk_usage = calibration.shutil.disk_usage
    spill_paths = []

    def seed_spill(path):
        # 실제 gate 연결이 만든 전용 디렉터리에 합성 바이트만 넣는다.
        if path.name.startswith("spill-"):
            spill_paths.append(path)
            (path / "synthetic-secret-spill").write_bytes(b"x")
        return scan(path)

    def forbid_spill_free_probe(path):
        # 원래 조건의 단축 평가가 유지되면 spill 경로의 가용량은 읽지 않는다.
        if path.name.startswith("spill-"):
            pytest.fail("spill 상한을 초과한 뒤 가용량 검사 호출")
        return disk_usage(path)

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(seed_spill))
    monkeypatch.setattr(calibration.shutil, "disk_usage", forbid_spill_free_probe)
    with pytest.raises(calibration.SpillObservationError) as caught:
        calibration.run_prefix(**arguments)
    _assert_observer_diagnostic(
        caught.value, category="spill_cap_exceeded", exists=True, peak=1, spill_bytes=1,
    )
    report = calibration.build_error_report(caught.value)
    assert report["reason"] == "spill_cap_exceeded"
    assert report["observed"]["spill_bytes"] == 1
    assert report["observed"]["free_bytes"] is None
    assert report["observed"]["scope"] == "spill_guard_sample"
    assert report["observed"]["last_successful_sample"] is None
    assert report["observed"]["failed_sample"] == {
        "attempted": True, "completed": False, "spill_completed": True, "free_completed": False,
    }
    assert report["limits"]["max_spill_bytes"] == 0
    assert report["interrupt_attempted"] is False
    assert report["query_status"] == "not_started"
    assert report["observer_joined"] is False
    assert len(spill_paths) == 1
    assert not spill_paths[0].exists()


@pytest.mark.parametrize("missing", [False, True], ids=["probe-permission-error", "spill-root-missing"])
def test_observer_presence_probe_preserves_measurement_error(arguments, monkeypatch, missing):
    """존재 조회 실패나 부재가 원래 측정 예외 및 그 cause를 가리지 않는다."""
    scan = LocalBackend._scan_staging
    lstat = Path.lstat
    probe_target = None
    measurement_cause = OSError("synthetic-secret-cause")
    original = PermissionError("synthetic-secret-measurement")

    def fail_measurement(path):
        # 실패 직후의 존재 조회에서만 오류를 주입하고 정상 정리는 허용한다.
        nonlocal probe_target
        if path.name.startswith("spill-"):
            probe_target = path
            raise original from measurement_cause
        return scan(path)

    def fail_probe(path):
        nonlocal probe_target
        if path == probe_target:
            probe_target = None
            if missing:
                raise FileNotFoundError("synthetic-secret-missing")
            raise PermissionError("synthetic-secret-probe")
        return lstat(path)

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(fail_measurement))
    monkeypatch.setattr(Path, "lstat", fail_probe)
    with pytest.raises(PermissionError) as caught:
        calibration.run_prefix(**arguments)
    assert caught.value is original
    assert caught.value.__cause__ is measurement_cause
    _assert_observer_diagnostic(
        caught.value, category="spill_sample_failed", exists=False if missing else None,
        probe_error=None if missing else "PermissionError",
    )


@pytest.mark.parametrize(("interrupt_fails", "query_raises"), [
    (False, True), (True, True), (True, False),
])
def test_background_observer_keeps_cause_context_and_pre_cleanup_snapshot(
    arguments, monkeypatch, capsys, interrupt_fails, query_raises,
):
    """백그라운드 실패의 cause·context와 실패 순간 메타데이터를 보존한다."""
    scan = LocalBackend._scan_staging
    connect = split_gate.duckdb.connect
    interrupted = Event()
    measurement_error = FileNotFoundError("synthetic-secret-measurement")
    query_errors = []
    spill_paths = []
    claims = []
    claim = calibration.RunExecution.claim

    def capture_claim(*args, **kwargs):
        """합성 run의 종료 상태와 예약 횟수를 관찰한다."""
        execution = claim(*args, **kwargs)
        claims.append(execution)
        return execution

    def fail_second_sample(path):
        # 첫 샘플에서만 바이트를 관측시킨 뒤 두 번째 샘플에서 스캔 오류를 재현한다.
        if path.name.startswith("spill-"):
            spill_paths.append(path)
            if len(spill_paths) == 1:
                (path / "synthetic-secret-spill").write_bytes(b"abc")
            else:
                raise measurement_error
        return scan(path)

    class Connection:
        """합성 gate를 observer 취소 신호까지 대기시키고 설정 조회는 실제 연결에 위임한다."""

        def __init__(self, wrapped):
            self.wrapped = wrapped

        def __enter__(self):
            self.wrapped.__enter__()
            return self

        def __exit__(self, *exc):
            return self.wrapped.__exit__(*exc)

        def execute(self, sql, *parameters):
            if "GROUP BY GROUPING SETS" in sql:
                assert interrupted.wait(3), "observer가 취소 신호를 보내지 않았습니다"
                if query_raises:
                    try:
                        return self.wrapped.execute("SELECT CAST('synthetic-secret-query' AS INTEGER)").fetchall()
                    except Exception as error:
                        query_errors.append(error)
                        raise
            return self.wrapped.execute(sql, *parameters)

        def interrupt(self):
            interrupted.set()
            if interrupt_fails:
                raise OSError("synthetic-secret-interrupt")

    def traced_connect(*args, **kwargs):
        """실제 gate의 연결을 테스트에 필요한 취소 신호로 감싼다."""
        return Connection(connect(*args, **kwargs))

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(fail_second_sample))
    monkeypatch.setattr(split_gate.duckdb, "connect", traced_connect)
    monkeypatch.setattr(calibration.RunExecution, "claim", staticmethod(capture_claim))
    with pytest.raises(calibration.SpillObservationError) as caught:
        calibration.run_prefix(**arguments)
    error = caught.value
    assert error.__cause__ is measurement_error
    if query_raises:
        assert query_errors and error.__context__ is query_errors[0]
        assert type(error.__context__).__name__ == "ConversionException"
    else:
        assert error.__context__ is None
    assert [execution.state for execution in claims] == ["aborted"]
    assert not list((arguments["diagnostic_root"] / "data").rglob("v=*"))
    _assert_observer_diagnostic(error, category="spill_sample_failed", exists=True, peak=3)
    _assert_observer_diagnostic(measurement_error, category="spill_sample_failed", exists=True, peak=3)
    assert error.observer_diagnostic["captured_at_utc"] == measurement_error.observer_diagnostic["captured_at_utc"]
    assert interrupted.is_set()
    assert all(thread.name != "prefix-spill-observer" for thread in active_threads())
    assert len(spill_paths) == 2 and not spill_paths[0].exists()

    def fail_from_cli(**kwargs):
        """CLI가 예외 메시지와 체인의 원문을 출력하지 않는지 확인한다."""
        raise error

    monkeypatch.setattr(calibration, "run_prefix", fail_from_cli)
    argv = [part for key, value in arguments.items()
            for part in (f"--{key.replace('_', '-')}", str(value))]
    assert calibration.main(argv) == 1
    channels = capsys.readouterr()
    report = json.loads(channels.err)
    assert report == calibration.build_error_report(error)
    assert report["error_type"] == "SpillObservationError"
    assert report["reason"] == "spill_sample_failed"
    assert report["phase"] == "gate"
    assert report["interrupt_attempted"] is True
    assert report["interrupt_error_type"] == ("OSError" if interrupt_fails else None)
    assert report["interrupt_status"] == ("failed" if interrupt_fails else "returned")
    assert report["query_status"] == ("raised" if query_raises else "returned")
    assert report["observer_joined"] is True
    assert report["observed"]["spill_bytes"] is None
    assert report["observed"]["free_bytes"] is None
    assert report["observed"]["observed_spill_max_bytes_before_failure"] == 3
    assert report["observed"]["last_successful_sample"]["spill_bytes"] == 3
    assert report["observed"]["last_successful_sample"]["free_bytes"] > 0
    assert report["observed"]["failed_sample"] == {
        "attempted": True, "completed": False, "spill_completed": False, "free_completed": False,
    }
    expected_chain = [("root", "SpillObservationError"), ("cause", "FileNotFoundError")]
    if query_raises:
        expected_chain.append(("context", "ConversionException"))
    assert [(item["relation"], item["error_type"]) for item in report["error_chain"]] == expected_chain
    assert any(frame["function"] == "fail_second_sample" for frame in report["error_chain"][1]["frames"])
    if query_raises:
        assert any(frame["function"] == "execute" for frame in report["error_chain"][2]["frames"])
    assert "synthetic-secret" not in channels.err
    assert channels.out == ""


def test_success_records_peak_and_current_rss_at_each_phase(arguments, monkeypatch):
    """성공 경계에서 현재 RSS와 수명 피크를 독립적으로 바이트 단위로 기록한다."""
    open_path = Path.open
    current_kib = iter((1, 2, 3, 4))
    peak_kib = iter((10, 20, 30, 40, 50))

    def synthetic_status(path, *args, **kwargs):
        # proc 관측만 합성하고 원본 및 staging 파일 읽기는 실제 API로 진행한다.
        if path == Path("/proc/self/status"):
            return StringIO(f"Name:\tpython\nVmRSS:\t{next(current_kib)} kB\n")
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", synthetic_status)
    monkeypatch.setattr(calibration.resource, "getrusage", lambda who: SimpleNamespace(ru_maxrss=next(peak_kib)))
    result = calibration.run_prefix(**arguments)

    phases = result["phase_diagnostics"]
    assert list(phases) == ["after_intermediate", "after_split", "before_gate", "after_gate"]
    for index, sample in enumerate(phases.values(), start=1):
        assert sample == {
            "proc_peak_rss_bytes": index * 10 * 1024,
            "proc_peak_rss_error_type": None,
            "proc_current_rss_bytes": index * 1024,
            "proc_current_rss_error_type": None,
        }
    assert result["proc_peak_rss_bytes"] == 50 * 1024
    assert result["proc_peak_rss_scope"] == "process_lifetime"


def test_failed_phase_preserves_exception_while_recording_unavailable_rss(arguments, monkeypatch):
    """OS 관측 실패를 None과 클래스명으로 남기며 분할 실패의 체인을 유지한다."""
    open_path = Path.open
    original = ValueError("synthetic-secret-writer")
    cause = RuntimeError("synthetic-secret-writer-cause")

    def unavailable_status(path, *args, **kwargs):
        if path == Path("/proc/self/status"):
            raise FileNotFoundError("synthetic-secret-status")
        return open_path(path, *args, **kwargs)

    def unavailable_peak(who):
        raise PermissionError("synthetic-secret-peak")

    def fail_split(*args, **kwargs):
        raise original from cause

    monkeypatch.setattr(Path, "open", unavailable_status)
    monkeypatch.setattr(calibration.resource, "getrusage", unavailable_peak)
    monkeypatch.setattr(calibration, "write_bronze_staging", fail_split)
    with pytest.raises(ValueError) as caught:
        calibration.run_prefix(**arguments)

    assert caught.value is original and caught.value.__cause__ is cause
    phases = caught.value.phase_diagnostics
    assert list(phases) == ["after_intermediate", "failure"]
    for sample in phases.values():
        assert sample == {
            "proc_peak_rss_bytes": None,
            "proc_peak_rss_error_type": "PermissionError",
            "proc_current_rss_bytes": None,
            "proc_current_rss_error_type": "FileNotFoundError",
        }
    assert "synthetic-secret" not in json.dumps(phases)


def test_spill_free_guard_records_the_single_actual_free_read(arguments, monkeypatch):
    """spill 상한을 통과한 뒤 가용량 검사가 실제 읽은 값만 기록한다."""
    arguments["min_free_bytes"] = 1
    disk_usage = calibration.shutil.disk_usage
    spill_reads = []

    def measured_free(path):
        if path.name.startswith("spill-"):
            spill_reads.append(path)
            return SimpleNamespace(free=0)
        return disk_usage(path)

    monkeypatch.setattr(calibration.shutil, "disk_usage", measured_free)
    with pytest.raises(calibration.SpillObservationError) as caught:
        calibration.run_prefix(**arguments)
    _assert_observer_diagnostic(
        caught.value, category="free_bytes_below_minimum", exists=True,
        spill_bytes=0, free_bytes=0, free_scope="measured",
    )
    report = calibration.build_error_report(caught.value)
    assert report["reason"] == "free_bytes_below_minimum"
    assert report["observed"]["spill_bytes"] == 0
    assert report["observed"]["free_bytes"] == 0
    assert report["observer_diagnostic"]["sample"] == caught.value.observer_diagnostic["sample"]
    assert report["observed"]["failed_sample"] == {
        "attempted": True, "completed": True, "spill_completed": True, "free_completed": True,
    }
    assert len(spill_reads) == 1


def test_spill_disk_usage_error_keeps_only_completed_spill_value(arguments, monkeypatch):
    """가용량 조회 실패는 같은 예외로 전파하며 누락 수치를 재조회하지 않는다."""
    disk_usage = calibration.shutil.disk_usage
    spill_reads = []
    failure = FileNotFoundError("synthetic-secret-free")

    def fail_free(path):
        if path.name.startswith("spill-"):
            spill_reads.append(path)
            raise failure
        return disk_usage(path)

    monkeypatch.setattr(calibration.shutil, "disk_usage", fail_free)
    with pytest.raises(FileNotFoundError) as caught:
        calibration.run_prefix(**arguments)
    assert caught.value is failure
    _assert_observer_diagnostic(
        failure, category="spill_sample_failed", exists=True, spill_bytes=0, free_scope="unavailable",
    )
    report = calibration.build_error_report(failure)
    assert report["reason"] == "spill_sample_failed"
    assert report["observed"]["spill_bytes"] == 0
    assert report["observed"]["free_bytes"] is None
    assert report["observed"]["failure_step"] == "disk_usage"
    assert report["observed"]["failed_sample"] == {
        "attempted": True, "completed": False, "spill_completed": True, "free_completed": False,
    }
    assert len(spill_reads) == 1
    assert "synthetic-secret" not in json.dumps(report)


def test_observer_snapshot_keeps_missing_spill_file_unmeasured(arguments, monkeypatch):
    """열거 직후 사라진 파일을 0으로 집계하거나 가용량을 조회하지 않는다."""
    scan = LocalBackend._scan_staging
    disk_usage = calibration.shutil.disk_usage

    def remove_after_scan(path):
        if not path.name.startswith("spill-"):
            return scan(path)
        victim = path / "synthetic-secret-vanished"
        victim.write_bytes(b"x")
        files = scan(path)
        victim.unlink()
        return files

    def forbid_spill_usage(path):
        if path.name.startswith("spill-"):
            pytest.fail("spill 파일 소실 후 가용량 검사 호출")
        return disk_usage(path)

    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(remove_after_scan))
    monkeypatch.setattr(calibration.shutil, "disk_usage", forbid_spill_usage)
    with pytest.raises(FileNotFoundError) as caught:
        calibration.run_prefix(**arguments)
    _assert_observer_diagnostic(caught.value, category="spill_sample_failed", exists=True)
    report = calibration.build_error_report(caught.value)
    assert report["observed"]["failure_step"] == "spill_file_lstat"
    assert "synthetic-secret" not in json.dumps(report)


@pytest.mark.parametrize("parse_failure", [True, False], ids=["parse", "range"])
def test_invalid_cli_error_report_does_not_echo_tokens(arguments, capsys, parse_failure):
    """파서 오류는 고정 단계를 쓰고 검증되지 않은 입력을 출력하지 않는다."""
    if parse_failure:
        argv = ["--threads", "synthetic-secret-invalid"]
    else:
        arguments.update(threads=5, code_version="synthetic-secret-invalid")
        argv = [part for key, value in arguments.items()
                for part in (f"--{key.replace('_', '-')}", str(value))]
    assert calibration.main(argv) == 1
    channels = capsys.readouterr()
    report = json.loads(channels.err)
    assert report["phase"] == report["reason"] == "argument_validation"
    assert report["limits"] == {}
    assert report["phase_diagnostics"] == {}
    assert report["observed"]["scope"] == "unavailable"
    assert report["observed"]["spill_bytes"] is report["observed"]["free_bytes"] is None
    assert "synthetic-secret" not in channels.err


def test_safe_report_bounds_cyclic_chain_and_filters_supplied_limits():
    """원문 없는 cause/context 그래프를 순환과 길이 한도 안에서 기록한다."""
    root = ValueError("synthetic-secret-root")
    cause = OSError("synthetic-secret-cause")
    root.__cause__ = cause
    cause.__context__ = root
    node = root
    for _ in range(40):
        node.__context__ = RuntimeError("synthetic-secret-context")
        node = node.__context__
    report = calibration.build_error_report(root, limits={
        "max_spill_bytes": 0, "max_output_bytes": -9, "threads": True,
        "batch_rows": "synthetic-secret-batch", "credential": "synthetic-secret",
    })
    assert report["limits"] == {"max_spill_bytes": 0}
    assert 2 < len(report["error_chain"]) <= 12
    assert all(set(item) == {"relation", "parent", "error_type", "frames"} for item in report["error_chain"])
    assert "synthetic-secret" not in json.dumps(report)


def test_fresh_cli_failure_emits_safe_structured_json(arguments):
    """독립 프로세스의 실패 JSON에도 입력 경로 및 오류 원문은 포함되지 않는다."""
    arguments["raw_name"] = "synthetic-secret-raw.zip"
    argv = [part for key, value in arguments.items()
            for part in (f"--{key.replace('_', '-')}", str(value))]
    completed = subprocess.run(
        [sys.executable, "-m", "scripts.resource_calibration", *argv],
        capture_output=True, text=True, timeout=10,
    )
    assert completed.returncode == 1 and completed.stdout == ""
    report = json.loads(completed.stderr)
    assert report["error_type"] == "FileNotFoundError"
    assert report["phase"] == "intermediate"
    assert report["limits"]["batch_rows"] == arguments["batch_rows"]
    assert report["observed"]["spill_bytes"] is None
    assert "synthetic-secret" not in completed.stderr
    assert str(arguments["source_root"]) not in completed.stderr

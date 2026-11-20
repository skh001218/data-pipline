"""S1-21의 미게시 prefix 경로를 실제 합성 ZIP과 로컬 진단 staging으로 검증한다."""

import csv
import importlib
import inspect
import io
import json
import shutil
import subprocess
import sys
import zipfile
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from threading import Event, current_thread, enumerate as live_threads
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow.parquet as pq
import pytest

from ingest import archive, bronze_output, intermediate, pipeline, records, split_gate
from ingest.run_execution import RunExecution
import lake_io
from lake_io import LocalBackend, bronze_runs, raw_reader, run_metadata


HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
FIXTURE_FIELD = "합성전용개행표식"
CODE_VERSION = "cc81c650a196d0fbe63d9ce11213e00423814461"
RUN_ID = "prefix-fixture"
ERRORS = (ValueError, TypeError, OSError, RuntimeError)
ID_COLUMNS = ["source_file_id", "source_record_no", "source_event_id"]


@pytest.fixture
def runner():
    """모듈이 없어도 테스트를 수집하고 호출 준비 단계에서 부재를 드러낸다."""
    return importlib.import_module("scripts.resource_calibration")


@pytest.fixture
def make_zip(tmp_path):
    """격리 행까지 포함한 합성 원본과 독립 진단 루트를 만든다."""
    source = tmp_path / "source"
    (source / "raw").mkdir(parents=True)
    diagnostic = tmp_path / "diagnostic"
    diagnostic.mkdir()
    # 정상·실패 경로가 기존의 다른 진단 자료를 건드리지 않는지 확인한다.
    sentinel = diagnostic / "other-diagnostic.txt"
    sentinel.write_bytes(b"keep other diagnostic")
    created = []

    def make(*, malformed_tail=False, bad_crc=False, bad_header=False):
        text = io.StringIO(newline="")
        writer = csv.writer(text)
        writer.writerow(HEADER.split(",") if not bad_header else ["test_invalid_header"])
        writer.writerow([
            "2019-10-01 00:00:00 UTC", "view", "0001", "2", "",
            FIXTURE_FIELD + "\r\n둘째 줄", "1.00", "3", "session",
        ])
        writer.writerow(["열이 부족한 합성 행"])
        if not malformed_tail:
            writer.writerow(["2019-10-02 00:00:00 UTC", "cart", "4", "5", "", "", "2", "6", "s"])
        else:
            # UTF-8은 정상이며, 세 번째 논리 레코드를 읽으면 따옴표 오류가 발생한다.
            text.write('"' + "x" * 32768)
        payload = text.getvalue().encode("utf-8")
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as container:
            container.writestr("fixture.csv", payload)
        container_bytes = bytearray(buffer.getvalue())
        if bad_crc:
            # CSV 앞부분은 읽되 스트림을 끝까지 drain하면 실패하는 ZIP을 만든다.
            assert malformed_tail
            offset = container_bytes.rindex(b"PK\x01\x02")
            container_bytes[offset + 16] ^= 1
        filename = f"fixture-{len(created)}.zip"
        source_file = source / "raw" / filename
        source_file.write_bytes(container_bytes)
        digest = sha256(container_bytes).hexdigest()
        created.append((source_file, digest))
        return dict(
            source_root=source,
            diagnostic_root=diagnostic,
            raw_name=filename,
            expected_sha256=digest,
            prefix_rows=2,
            run_id=RUN_ID,
            code_version=CODE_VERSION,
            batch_rows=1,
            memory_limit_bytes=64 * 1024 * 1024,
            max_spill_bytes=0,
            max_output_bytes=1024 * 1024,
            min_free_bytes=0,
            threads=2,
            spill_dir_name="fixture-spill",
        ), len(payload)

    yield make

    assert sorted(source.iterdir()) == [source / "raw"]
    assert sorted((source / "raw").iterdir()) == [path for path, _ in created]
    for path, digest in created:
        assert sha256(path.read_bytes()).hexdigest() == digest
    assert sentinel.read_bytes() == b"keep other diagnostic"
    manifests = diagnostic / "data" / "_manifests"
    # 일회성 실행 claim은 허용하되 게시·활성 메타데이터는 허용하지 않는다.
    assert all(path.relative_to(manifests).parts[0] == "_claims"
               for path in manifests.rglob("*.json"))
    assert not any((diagnostic / "data").rglob("v=*"))
    assert not (diagnostic / "raw").exists()


def replace_api(monkeypatch, runner, module, name, replacement, *alias_modules):
    """생산 모듈 경유 호출과 이미 가져온 동일 함수 별칭을 함께 감시한다."""
    original = getattr(module, name)
    aliases = [
        (namespace, key)
        for namespace in (runner, *alias_modules)
        for key, value in vars(namespace).items()
        if value is original
    ]
    monkeypatch.setattr(module, name, replacement)
    for namespace, key in aliases:
        monkeypatch.setattr(namespace, key, replacement)


@pytest.fixture(autouse=True)
def forbid_publication(runner, monkeypatch):
    """게시, manifest, 활성화, 원본 수집과 월 진입점을 호출 즉시 실패시킨다."""
    spies = []
    targets = (
        (LocalBackend, "ingest_raw", ()),
        (LocalBackend, "publish", ()),
        (LocalBackend, "_publish", ()),
        (LocalBackend, "cleanup", ()),
        (bronze_runs, "publish_bronze_run", (lake_io, pipeline)),
        (bronze_runs, "_publish_bronze_run", ()),
        (bronze_runs._Activation, "replace", ()),
        (run_metadata, "write_run_manifest", (lake_io,)),
        (run_metadata, "write_active_pointer", (lake_io,)),
        (RunExecution, "publish", ()),
        (RunExecution, "attempt_activation", ()),
        (pipeline, "run_monthly_pipeline", ()),
    )
    for module, name, aliases in targets:
        spy = Mock(side_effect=AssertionError(f"금지된 API 호출: {name}"))
        replace_api(monkeypatch, runner, module, name, spy, *aliases)
        spies.append(spy)
    yield
    for spy in spies:
        spy.assert_not_called()


def read_ids(paths):
    """합성 Parquet에서 provenance 필드만 읽고 실제 행 수를 확인한다."""
    rows = []
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            rows.extend(parquet.read(columns=ID_COLUMNS).to_pylist())
    return sorted(rows, key=lambda row: row["source_record_no"])


def observe_gate_query(monkeypatch, event):
    """생산 gate SQL에만 관측 콜백을 달고 나머지는 실제 연결에 위임한다."""
    connect = split_gate.duckdb.connect

    class TracedConnection:
        """실제 DuckDB 연결에 쿼리와 설정 확인을 위임한다."""

        def __init__(self, connection, config):
            self.connection = connection
            self.config = config

        def execute(self, query, *parameters):
            if "GROUP BY GROUPING SETS" in query:
                event(self.connection, self.config, query)
            return self.connection.execute(query, *parameters)

        def __getattr__(self, name):
            return getattr(self.connection, name)

    @contextmanager
    def connect_traced(*positional, **keywords):
        """연결별 설정을 보존하면서 실제 컨텍스트의 수명을 유지한다."""
        with connect(*positional, **keywords) as connection:
            yield TracedConnection(connection, dict(keywords["config"]))

    monkeypatch.setattr(split_gate.duckdb, "connect", connect_traced)
    return connect_traced


def test_api_requires_explicit_keyword_arguments(runner, make_zip):
    """API에 필수 입력만 두고 진단 한도를 묵시적으로 채우지 않는다."""
    args, _ = make_zip()
    parameters = inspect.signature(runner.run_prefix).parameters
    assert set(parameters) == set(args)
    assert all(parameter.kind is inspect.Parameter.KEYWORD_ONLY
               and parameter.default is inspect.Parameter.empty
               for parameter in parameters.values())


@pytest.mark.parametrize(
    ("malformed_tail", "bad_crc"),
    [(False, False), (True, False), (True, True)],
    ids=["three-records", "unread-csv-error", "unread-csv-and-crc-errors"],
)
def test_prefix_uses_real_writers_and_gate(
    runner, make_zip, monkeypatch, malformed_tail, bad_crc,
):
    """CSV 앞 두 레코드만 읽고 두 writer와 실제 SQL의 집계까지 실행한다."""
    args, member_bytes = make_zip(malformed_tail=malformed_tail, bad_crc=bad_crc)
    source_id = args["expected_sha256"]
    trace = []

    def watch(module, name):
        original = getattr(module, name)

        def forward(*positional, **keywords):
            trace.append(name)
            return original(*positional, **keywords)

        replace_api(monkeypatch, runner, module, name, forward)

    for module, name in (
        (raw_reader, "open_raw_container"),
        (raw_reader, "_check_content"),
        (archive, "open_zip_csv"),
        (records, "iter_csv_records"),
        (intermediate, "stage_records"),
        (pipeline, "_read_intermediate"),
        (bronze_output, "write_bronze_staging"),
    ):
        watch(module, name)

    # 실제 연결을 열어 게이트 연결에서 적용된 스레드 수와 SQL 호출을 확인한다.
    gate_threads = []
    gate_queries = []
    gate_configs = []

    def gate_started(connection, config, query):
        trace.append("gate_sql")
        gate_threads.append(connection.execute("SELECT current_setting('threads')").fetchone()[0])
        gate_queries.append(query)
        gate_configs.append(config)

    connect_traced = observe_gate_query(monkeypatch, gate_started)

    result = runner.run_prefix(**args)

    # 정상 ZIP에서도 생산 ZIP context의 기본 drain과 달리 멤버 EOF를 인증하지 않는다.
    assert trace == [
        "open_raw_container", "_check_content", "open_zip_csv", "iter_csv_records", "stage_records",
        "_check_content", "_read_intermediate", "write_bronze_staging", "gate_sql",
    ]
    assert gate_threads == [args["threads"]]
    assert split_gate.duckdb.connect is connect_traced
    assert len(gate_configs) == 1
    assert gate_configs[0]["memory_limit"] == f'{args["memory_limit_bytes"]}B'
    assert gate_configs[0]["max_temp_directory_size"] == f'{args["max_spill_bytes"]}B'
    assert len(gate_queries) == 1
    assert "source_record_no" in gate_queries[0] and "source_event_id" in gate_queries[0]
    stage = args["diagnostic_root"] / "data" / "_staging" / RUN_ID
    intermediate_dir = stage / "bronze_real" / f"source_file_id={source_id}"
    bronze_dir = stage / "bronze_real" / "event_date=2019-10-01"
    quarantine_dir = stage / "quarantine_bronze_split" / f"source_file_id={source_id}"
    intermediate_paths = sorted(intermediate_dir.glob("*.parquet"))
    bronze_paths = sorted(bronze_dir.glob("*.parquet"))
    quarantine_paths = sorted(quarantine_dir.glob("*.parquet"))
    assert tuple(map(len, (intermediate_paths, bronze_paths, quarantine_paths))) == (2, 1, 1)
    expected_ids = [
        dict(source_file_id=source_id, source_record_no=number,
             source_event_id=sha256(f"{source_id}:{number}".encode()).hexdigest())
        for number in (1, 2)
    ]
    assert read_ids(intermediate_paths) == expected_ids
    assert read_ids(bronze_paths) == expected_ids[:1]
    assert read_ids(quarantine_paths) == expected_ids[1:]
    assert not (stage / "bronze_real" / "event_date=2019-10-02").exists()
    assert not list(stage.glob("fixture-spill-*"))

    # 진단 결과는 합계·식별자·계측값만 담고 합성 레코드 필드를 내보내지 않는다.
    assert result["source_file_id"] == source_id
    assert result["code_version"] == CODE_VERSION
    assert result["prefix_rows"] == 2
    assert result["source_records"] == 2
    assert result["bronze_rows"] == result["quarantine_rows"] == 1
    assert result["raw_container_sha256_verified"] is True
    assert result["full_csv_validated"] is False
    assert result["full_member_crc_validated"] is False
    assert result["member_uncompressed_bytes"] == member_bytes
    assert result["intermediate_output_bytes"] == sum(p.stat().st_size for p in intermediate_paths)
    assert result["final_output_bytes"] == sum(p.stat().st_size for p in bronze_paths + quarantine_paths)
    assert (result["source_record_no_first"], result["source_record_no_last"]) == (1, 2)
    assert result["output_bytes"] == result["intermediate_output_bytes"] + result["final_output_bytes"]
    assert result["duckdb_threads"] == args["threads"]
    assert result["proc_peak_rss_bytes"] > 0
    assert result["proc_peak_rss_scope"] == "process_lifetime"
    assert result["elapsed_seconds"] > 0
    assert result["observed_spill_max_bytes"] == 0
    assert result["spill_samples"] >= 1
    assert result["spill_sample_interval_seconds"] > 0
    assert result["spill_absolute_peak_guaranteed"] is False
    encoded = json.dumps(result, ensure_ascii=False, allow_nan=False)
    for forbidden in ("raw_fields", FIXTURE_FIELD, "열이 부족한 합성 행", "2019-10-01 00:00:00 UTC"):
        assert forbidden not in encoded


@pytest.mark.parametrize("relationship", ["same", "parent", "child", "symlink"])
def test_rejects_source_and_diagnostic_overlap(runner, make_zip, tmp_path, relationship):
    """같은 루트, 상하위 루트, 심볼릭 링크 별칭을 raw 접근 전에 거부한다."""
    args, _ = make_zip()
    source = args["source_root"]
    if relationship == "symlink":
        alias = tmp_path / "source-alias"
        alias.symlink_to(source, target_is_directory=True)
        diagnostic_root = alias
    else:
        diagnostic_root = {"same": source, "parent": source.parent, "child": source / "diag"}[relationship]
    with pytest.raises(ERRORS):
        runner.run_prefix(**(args | {"diagnostic_root": diagnostic_root}))
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("prefix_rows", 0), ("prefix_rows", True), ("prefix_rows", 2.0),
        ("batch_rows", 0), ("batch_rows", "1"),
        ("memory_limit_bytes", 0), ("memory_limit_bytes", True),
        ("max_spill_bytes", -1), ("max_spill_bytes", False),
        ("max_output_bytes", 0), ("max_output_bytes", True),
        ("min_free_bytes", -1), ("min_free_bytes", False),
        ("threads", 0), ("threads", 5), ("threads", True),
        ("run_id", "../unsafe"), ("spill_dir_name", "../unsafe"),
    ],
)
def test_rejects_invalid_inputs_before_raw_open(runner, make_zip, monkeypatch, name, value):
    """명시한 타입과 한도만 허용하고 잘못된 인자에는 입력을 열지 않는다."""
    args, _ = make_zip()
    raw = Mock(side_effect=AssertionError("입력 검사 전에 raw 접근"))
    replace_api(monkeypatch, runner, raw_reader, "open_raw_container", raw)
    with pytest.raises(ERRORS):
        runner.run_prefix(**(args | {name: value}))
    raw.assert_not_called()
    assert not (args["diagnostic_root"] / "data" / "_staging").exists()


@pytest.mark.parametrize("failure", ["wrong-sha", "short-prefix", "bad-header", "output-cap", "disk-floor"])
def test_rejects_input_or_budget_failure_before_split(runner, make_zip, monkeypatch, failure):
    """입력 또는 중간 writer 한도 실패는 분할과 게이트 전에 전파한다."""
    args, _ = make_zip(bad_header=failure == "bad-header")
    if failure == "wrong-sha":
        args["expected_sha256"] = "0" * 64
    if failure == "short-prefix":
        args["prefix_rows"] = 4
    if failure == "output-cap":
        args["max_output_bytes"] = 1
    if failure == "disk-floor":
        args["min_free_bytes"] = 1
        monkeypatch.setattr(shutil, "disk_usage", lambda path: SimpleNamespace(free=0))
    split = Mock(side_effect=AssertionError("실패 뒤 분할 접근"))
    gate = Mock(side_effect=AssertionError("실패 뒤 게이트 접근"))
    replace_api(monkeypatch, runner, bronze_output, "write_bronze_staging", split)
    replace_api(monkeypatch, runner, split_gate, "validate_split_staging", gate)
    with pytest.raises(ERRORS) as caught:
        runner.run_prefix(**args)
    if failure == "short-prefix":
        assert any(word in str(caught.value).lower() for word in ("prefix", "레코드", "부족", "미만"))
    split.assert_not_called()
    gate.assert_not_called()


def test_output_cap_applies_to_combined_staging_before_gate(runner, make_zip, monkeypatch):
    """중간 쓰기는 허용하지만 중간과 최종 바이트의 합계가 한도를 넘으면 중단한다."""
    args, _ = make_zip()
    baseline = runner.run_prefix(**args)
    gate = Mock(side_effect=AssertionError("합산 출력량 한도 실패 뒤 게이트 접근"))
    replace_api(monkeypatch, runner, split_gate, "validate_split_staging", gate)
    with pytest.raises(ERRORS):
        runner.run_prefix(**(args | {
            "run_id": "prefix-combined-cap",
            "max_output_bytes": baseline["intermediate_output_bytes"],
        }))
    gate.assert_not_called()


def test_raw_eof_sha_failure_stops_before_split(runner, make_zip, monkeypatch):
    """raw 종료 시점의 SHA 검사 실패도 분할보다 먼저 전파한다."""
    args, _ = make_zip()
    check = raw_reader._check_content
    checks = []

    def fail_at_exit(source, digest):
        # 합성 파일을 건드리지 않고 정상 검사 뒤 두 번째 검사에만 오류를 주입한다.
        check(source, digest)
        checks.append(digest)
        if len(checks) == 2:
            raise raw_reader.RawIntegrityError("합성 종료 무결성 실패")

    split = Mock(side_effect=AssertionError("종료 해시 실패 뒤 분할 접근"))
    replace_api(monkeypatch, runner, raw_reader, "_check_content", fail_at_exit)
    replace_api(monkeypatch, runner, bronze_output, "write_bronze_staging", split)
    with pytest.raises(ERRORS):
        runner.run_prefix(**args)
    assert checks == [args["expected_sha256"]] * 2
    split.assert_not_called()


@pytest.mark.parametrize("scenario", ["observed", "over-cap", "scanner-failed"])
def test_spill_observer_is_limited_and_joined(runner, make_zip, monkeypatch, scenario):
    """게이트 연결 전용 spill만 표본으로 읽고 계측 실패를 반환 전에 전파한다."""
    args, _ = make_zip()
    args["max_spill_bytes"] = 16 if scenario == "over-cap" else 4096
    stage = args["diagnostic_root"] / "data" / "_staging" / RUN_ID
    spill_dirs = []
    sample_threads = set()
    spill_ready = Event()
    sampled = Event()
    scan = LocalBackend._scan_staging

    def scan_with_observation(path):
        if current_thread() is not main:
            sample_threads.add(current_thread())
            assert path.parent == stage and path.name.startswith("fixture-spill-")
            if spill_ready.is_set() and path in spill_dirs:
                sampled.set()
                if scenario == "scanner-failed":
                    raise OSError("합성 spill 열거 실패")
        return scan(path)

    def gate_started(connection, config, query):
        spill = Path(config["temp_directory"])
        # 다른 진단 파일과 구별할 수 있는 작은 파일을 전용 경로에만 쓴다.
        (spill / "synthetic-spill.bin").write_bytes(b"x" * 17)
        spill_dirs.append(spill)
        spill_ready.set()
        assert sampled.wait(timeout=2)

    main = current_thread()
    monkeypatch.setattr(LocalBackend, "_scan_staging", staticmethod(scan_with_observation))
    observe_gate_query(monkeypatch, gate_started)
    other = args["diagnostic_root"] / "other-diagnostic-spill.bin"
    other.write_bytes(b"y" * 8192)

    if scenario == "observed":
        result = runner.run_prefix(**args)
        assert result["observed_spill_max_bytes"] == 17
        assert result["spill_samples"] >= 2
    else:
        with pytest.raises(runner.SpillObservationError):
            runner.run_prefix(**args)
    assert len(spill_dirs) == len(sample_threads) == 1
    assert sampled.is_set()
    assert sample_threads.isdisjoint(live_threads())
    assert not spill_dirs[0].exists()
    assert other.read_bytes() == b"y" * 8192


@pytest.mark.parametrize("fail", [False, True], ids=["prefix", "redacted-error"])
def test_cli_runs_in_fresh_process(make_zip, fail):
    """별도 프로세스에서 성공 메타데이터 또는 원문 없는 구조화 오류만 출력한다."""
    args, _ = make_zip(malformed_tail=True)
    if fail:
        # 운영 값 대신 노출 여부만 확인할 수 있는 합성 비밀 표식을 넘긴다.
        args["raw_name"] = "token-synthetic-never-echo.zip"
    command = [sys.executable, "-m", "scripts.resource_calibration"]
    for name, value in args.items():
        command.extend((f"--{name.replace('_', '-')}", str(value)))
    completed = subprocess.run(command, capture_output=True, text=True, timeout=20)

    if fail:
        assert completed.returncode != 0
        assert completed.stdout == ""
        report = json.loads(completed.stderr)
        assert report["error_type"] == "FileNotFoundError"
        assert report["phase"] == "intermediate"
        assert report["reason"]
        assert report["observed"]["spill_bytes"] is None
        assert "token-synthetic-never-echo" not in completed.stderr
        assert str(args["source_root"]) not in completed.stderr
    else:
        assert completed.returncode == 0
        assert completed.stderr == ""
        metadata = json.loads(completed.stdout)
        assert metadata["source_records"] == args["prefix_rows"]
        assert metadata["source_file_id"] == args["expected_sha256"]
        assert metadata["raw_container_sha256_verified"] is True
        assert metadata["full_csv_validated"] is metadata["full_member_crc_validated"] is False
        assert FIXTURE_FIELD not in completed.stdout

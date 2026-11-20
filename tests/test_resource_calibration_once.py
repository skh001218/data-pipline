"""단일사용 controller를 실제 launcher 없이 검증하는 독립 합성 통합시험."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import importlib
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from threading import Barrier, Lock

import pytest


MODULE = "scripts.resource_calibration_once"
ROOT = Path(__file__).resolve().parents[1]
PRIVATE_MARKER = "synthetic-private-argv-value-never-print"
SOURCE_SHA = sha256(b"synthetic-controller-input").hexdigest()
OLD_CODE = "a" * 40
OLD_RUNNER_SHA = "a" * 64
DEPLOYED_CODE = "c6c7339404ddc55d179cd98d82b6d376b8937ad0"
RUNNER_COMMIT = "04d80357d8d8256450c54d0e40236b3bbaff1672"
OLD_RUN = "synthetic-cap-zero"
STOPPED_RUN = "synthetic-aborted-u"
NEW_RUN = "synthetic-authorized-attempt"
SPILL_U = 5668612855
OUTPUT_CAP = 4793305550
PREVIOUS_OUTPUT = 1065179011
PREVIOUS_OUTPUT_LIMIT = 1615894920
ROWS = 15000000
ALLOWANCE = "synthetic-Allowance-v1"


def write_metadata(path, value):
    """시험 소유 경로에만 합성 메타데이터를 기록한다."""
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
    return path


def read_metadata(path):
    """합성 메타데이터만 JSON 객체로 읽는다."""
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def evidence(tmp_path):
    """이전 성공·실패·중단을 합성하고 새 실행이 쓸 경로를 분리한다."""
    artifacts = tmp_path / "metadata"
    artifacts.mkdir()
    source = tmp_path / "synthetic-source"
    (source / "raw").mkdir(parents=True)
    # controller가 실제 ZIP을 읽지 않도록 내용은 합성 표식만 둔다.
    raw_name = "synthetic.zip"
    (source / "raw" / raw_name).write_bytes(b"synthetic-controller-input")
    diag_parent = tmp_path / "diagnostic"
    diag_parent.mkdir()
    historical = {
        "source_root": str(source),
        "raw_name": raw_name,
        "expected_sha256": SOURCE_SHA,
        "code_version": OLD_CODE,
        "batch_rows": 100000,
        "threads": 4,
        "spill_dir_name": "synthetic-spill",
        "prefix_rows": ROWS,
        "max_output_bytes": OUTPUT_CAP,
        "memory_limit_bytes": 1000000000,
        "min_free_bytes": 10000000000,
    }
    sampling = {
        "member_crc_or_full_csv_certified": False,
        "publication_requested": False,
    }
    previous = write_metadata(artifacts / "previous.json", {
        "status": "passed_diagnostic_sample",
        "runner_sha256": OLD_RUNNER_SHA,
        **sampling,
        "parameters": historical | {
            "prefix_rows": 5000000, "run_id": "synthetic-5m", "max_spill_bytes": 0,
            "max_output_bytes": PREVIOUS_OUTPUT_LIMIT,
            "diagnostic_root": str(diag_parent / "synthetic-5m"),
        },
        "measurement": {
            "source_file_id": SOURCE_SHA, "source_records": 5000000, "prefix_rows": 5000000,
            "run_id": "synthetic-5m", "code_version": OLD_CODE, "member_uncompressed_bytes": SPILL_U,
            "source_record_no_first": 1, "source_record_no_last": 5000000,
            "bronze_rows": 4999000, "quarantine_rows": 1000,
            "observed_spill_max_bytes": 0,
            "raw_container_sha256_verified": True,
            "full_csv_validated": False, "full_member_crc_validated": False,
            "intermediate_output_bytes": 600000000, "final_output_bytes": 465179011,
            "output_bytes": PREVIOUS_OUTPUT, "data_free_bytes": historical["min_free_bytes"] + 1,
            "duckdb_threads": 4, "spill_samples": 1, "elapsed_seconds": 1.25,
            "output_budget_scope": "completed_write_checkpoints", "memory_limit_scope": "duckdb_gate",
            "spill_sample_interval_seconds": 0.05, "spill_absolute_peak_guaranteed": False,
            "proc_peak_rss_scope": "process_lifetime", "proc_peak_rss_bytes": 1000000000,
            "limits": {
                "batch_rows": 100000, "threads": 4, "max_spill_bytes": 0,
                "max_output_bytes": PREVIOUS_OUTPUT_LIMIT, "min_free_bytes": historical["min_free_bytes"],
                "memory_limit_bytes": historical["memory_limit_bytes"],
            },
        },
    })
    failed = write_metadata(artifacts / "first-failure.json", {
        "status": "failed_no_retry", "runner_sha256": OLD_RUNNER_SHA, **sampling,
        "parameters": historical | {
            "run_id": OLD_RUN, "max_spill_bytes": 0, "diagnostic_root": str(diag_parent / OLD_RUN),
        },
        "error_type": "SpillObservationError",
    })
    stopped = write_metadata(artifacts / "operator-stop.json", {
        "status": "aborted_new_verification_precondition_received", **sampling,
        "runner_sha256": "b" * 64, "runner_v1_sha256": OLD_RUNNER_SHA,
        "parameters": historical | {
            "run_id": STOPPED_RUN, "max_spill_bytes": SPILL_U,
            "diagnostic_root": str(diag_parent / STOPPED_RUN),
        },
        "superseded_failed_result": str(failed),
        "previous_success_result": str(previous),
        "termination": {"exit_code": -15, "source": "process.kill"},
        "next_attempt_authorized": False, "automatic_retry": False,
    })
    old_marker = write_metadata(artifacts / "old-marker.json", {
        "run_id": STOPPED_RUN, "superseded_failed_result": str(failed),
    })
    authorization = write_metadata(artifacts / "alf.json", {
        "decision_owner": "Alf",
        "decision_source_completed_delivery": "c" * 64,
        "source_process_log": "proc_synthetic_authorization",
        "excluded_incomplete_run": STOPPED_RUN,
        "excluded_incomplete_run_status": "aborted_new_verification_precondition_received",
        "new_authorized_attempt_count": 1, "old_marker_preserved": True,
        "conditions": [
            "D1 and D2 explicitly passed by Veri before execution",
            "fresh MemAvailable; memory at half",
            "max_spill U; recomputed min_free",
            "new run_id, independent diagnostic root, separate one-use marker",
            "no publication, no automatic retry; stop after new failure",
        ],
        "status": "conditional authorization recorded; Veri gate pending, no new run started",
    })
    paths = {
        "previous": previous, "failed": failed, "stopped": stopped, "old_marker": old_marker,
        "authorization": authorization, "source": source,
        "diag": diag_parent / NEW_RUN, "new_marker": artifacts / "new-marker.json",
        "result": artifacts / "new-result.json",
    }
    initial = {path: path.read_bytes() for path in (previous, failed, stopped, old_marker, authorization)}
    yield paths
    assert old_marker.read_bytes() == initial[old_marker]


def assert_no_mutation(case, calls=()):
    """승인이나 실행 전 검사 실패에서 모든 새 쓰기와 기동이 없음을 확인한다."""
    assert not calls
    assert not case["new_marker"].exists()
    assert not case["result"].exists()
    assert not case["diag"].exists()


def approved_measurement(argv, *, rss=1000000000):
    """가짜 실행 인자에서 읽은 값으로 실제 결과 키와 합계의 형태만 재현한다."""
    options = dict(zip(argv[::2], argv[1::2], strict=True))
    numeric = lambda name: int(options["--" + name.replace("_", "-")])
    limits = {
        name: numeric(name)
        for name in ("batch_rows", "max_output_bytes", "min_free_bytes", "memory_limit_bytes", "max_spill_bytes", "threads")
    }
    return {
        "run_id": options["--run-id"], "code_version": options["--code-version"],
        "source_file_id": options["--expected-sha256"], "prefix_rows": numeric("prefix_rows"),
        "source_record_no_first": 1, "source_record_no_last": ROWS, "source_records": ROWS,
        "bronze_rows": ROWS - 100, "quarantine_rows": 100, "member_uncompressed_bytes": SPILL_U,
        "raw_container_sha256_verified": True, "full_csv_validated": False, "full_member_crc_validated": False,
        "csv_reader_read_ahead_possible": True,
        "intermediate_output_bytes": 200000, "final_output_bytes": 100000, "output_bytes": 300000,
        "data_free_bytes": limits["min_free_bytes"] + 1000, "output_budget_scope": "completed_write_checkpoints",
        "memory_limit_scope": "duckdb_gate", "spill_sample_interval_seconds": 0.05,
        "spill_absolute_peak_guaranteed": False, "limits": limits,
        "observed_spill_max_bytes": 0, "spill_samples": 1,
        "duckdb_threads": 4, "proc_peak_rss_bytes": rss, "proc_peak_rss_scope": "process_lifetime",
        "elapsed_seconds": 1.0,
        "phase_diagnostics": {
            name: {
                "proc_peak_rss_bytes": rss, "proc_peak_rss_error_type": None,
                "proc_current_rss_bytes": rss // 2, "proc_current_rss_error_type": None,
            }
            for name in ("after_intermediate", "after_split", "before_gate", "after_gate")
        },
    }


def test_synthetic_history_matches_the_already_decided_contract(evidence):
    """구 실행과 새 시도를 합성 JSON에서만 대조해 fixture 입력을 검산한다."""
    previous = read_metadata(evidence["previous"])
    failed = read_metadata(evidence["failed"])
    stopped = read_metadata(evidence["stopped"])
    old_marker = read_metadata(evidence["old_marker"])
    authorization = read_metadata(evidence["authorization"])

    assert previous["status"] == "passed_diagnostic_sample"
    assert previous["measurement"]["source_records"] == 5000000
    assert previous["measurement"]["member_uncompressed_bytes"] == SPILL_U
    assert previous["measurement"]["source_file_id"] == failed["parameters"]["expected_sha256"] == SOURCE_SHA
    assert failed["status"] == "failed_no_retry" and failed["parameters"]["max_spill_bytes"] == 0
    assert failed["parameters"]["max_output_bytes"] == OUTPUT_CAP
    assert stopped["status"] == "aborted_new_verification_precondition_received"
    assert stopped["termination"]["exit_code"] == -15
    assert stopped["parameters"]["run_id"] == old_marker["run_id"] == authorization["excluded_incomplete_run"]
    assert authorization["new_authorized_attempt_count"] == 1
    assert evidence["old_marker"] != evidence["new_marker"]
    assert_no_mutation(evidence)


@pytest.fixture
def controller():
    """수집과 무관하게 공개 controller 모듈을 시험 시점에 가져온다."""
    return importlib.import_module(MODULE)


def isolated_cli(tmp_path, arguments, *, flags=(), no_read=None, code_root=ROOT):
    """합성 자식 프로세스에서 하위 launcher와 합성 원본 열기를 감시한다."""
    launcher_log = tmp_path / "unexpected-launch"
    source_log = tmp_path / "unexpected-source-read"
    code = (
        "import builtins, importlib, os, subprocess, sys\n"
        "from pathlib import Path\n"
        "log, read_log = map(Path, sys.argv[1:3])\n"
        "protected = sys.argv[3]\n"
        "def forbid(*args, **kwargs):\n"
        "    log.touch()\n"
        "    raise RuntimeError('합성 시험 중 하위 프로세스 호출')\n"
        "def guard_open(real_open):\n"
        "    def checked(path, *args, **kwargs):\n"
        "        if protected and not isinstance(path, int) and os.fspath(path) == protected:\n"
        "            read_log.touch()\n"
        "            raise RuntimeError('합성 시험 중 원본 열기')\n"
        "        return real_open(path, *args, **kwargs)\n"
        "    return checked\n"
        "builtins.open = guard_open(builtins.open)\n"
        "Path.open = guard_open(Path.open)\n"
        "subprocess.Popen = forbid\n"
        f"controller = importlib.import_module({MODULE!r})\n"
        "os.uname = lambda: type('SyntheticUname', (), {'release': 'synthetic-microsoft-wsl'})()\n"
        "if hasattr(controller, 'observe_resources'):\n"
        "    controller.observe_resources = forbid\n"
        "if hasattr(controller, 'launch_startup'):\n"
        "    controller.launch_startup = forbid\n"
        "raise SystemExit(controller.main(sys.argv[4:]))\n"
    )
    environment = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(map(str, (code_root, code_root / "src"))),
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    completed = subprocess.run(
        [sys.executable, *flags, "-c", code, str(launcher_log), str(source_log),
         "" if no_read is None else str(no_read), *arguments],
        cwd=tmp_path, env=environment, capture_output=True, text=True, timeout=15,
    )
    assert not launcher_log.exists() and not source_log.exists()
    return completed


def safe_cli_error(completed):
    """실패 출력이 한 건의 안전 JSON이며 인자 원문이나 traceback을 담지 않는지 확인한다."""
    assert completed.returncode != 0
    assert completed.stdout == ""
    assert PRIVATE_MARKER not in completed.stderr
    assert "Traceback (most recent call last)" not in completed.stderr
    report = json.loads(completed.stderr)
    assert isinstance(report, dict)
    assert isinstance(report["error_type"], str)
    assert isinstance(report["phase"], str)
    assert isinstance(report["reason"], str)
    return report


def history_documents(evidence):
    """합성 이력 파일을 생산 데이터 접근 없이 검사 함수에 전달한다."""
    return tuple(read_metadata(evidence[key]) for key in (
        "previous", "failed", "stopped", "old_marker", "authorization",
    ))


@pytest.fixture
def configured(evidence):
    """공개 설정 초안 형태에 맞춰 합성 경로와 승인 바이트 사본을 연결한다."""
    root = evidence["source"].parent
    deployment = root / "deployment"
    names = ("scripts/resource_calibration.py", "scripts/resource_calibration_start.py")
    (deployment / "scripts").mkdir(parents=True)
    hashes = {}
    for name in names:
        data = (ROOT / name).read_bytes()
        (deployment / name).write_bytes(data)
        hashes[name] = sha256(data).hexdigest()
    shutil.copytree(
        ROOT / "src", deployment / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    manifest = write_metadata(root / "deployment.json", {
        "root": str(deployment), "python": str(Path(sys.executable).resolve()),
        "code_version": DEPLOYED_CODE, "runner_commit": RUNNER_COMMIT, "sha256": hashes,
    })
    config = {
        "deployment_manifest": str(manifest),
        "history": {
            "previous_success": str(evidence["previous"]),
            "initial_failure": str(evidence["failed"]),
            "interrupted": str(evidence["stopped"]),
            "old_marker": str(evidence["old_marker"]),
            "alf_authorization": str(evidence["authorization"]),
        },
        "run": {
            "run_id": NEW_RUN, "diagnostic_root": str(evidence["diag"]),
            "marker_path": str(evidence["new_marker"]), "result_path": str(evidence["result"]),
        },
        "veri_execution_evidence": None,
    }
    config_path = write_metadata(root / "config.json", config)
    return evidence | {"deployment": deployment, "manifest": manifest, "config": config_path}


def test_legacy_config_cannot_override_the_receipt_boundary(controller, configured, tmp_path):
    """예전 run/history/manifest 설정은 승인 입력으로 사용하지 않는다."""
    completed = isolated_cli(
        tmp_path, ["--config", str(configured["config"])],
        no_read=configured["source"] / "raw" / "synthetic.zip",
    )
    assert safe_cli_error(completed)["reason"] == "configuration_schema_mismatch"
    assert_no_mutation(configured)


@pytest.mark.parametrize("failure", [None, "status", "source", "cap", "aborted", "authorization"])
def test_history_validation_has_no_launch_or_file_side_effect(controller, evidence, failure):
    """검증된 합성 이력만 통과시키고 실패는 새 실행 자격을 부여하지 않는다."""
    (previous, failed, stopped, old_marker, authorization) = history_documents(evidence)
    if failure == "status":
        previous["status"] = "running"
    elif failure == "source":
        previous["measurement"]["source_file_id"] = "f" * 64
    elif failure == "cap":
        failed["parameters"]["max_output_bytes"] += 1
    elif failure == "aborted":
        stopped["termination"]["exit_code"] = 0
    elif failure == "authorization":
        authorization["excluded_incomplete_run"] = OLD_RUN
    documents = previous, failed, stopped, old_marker, authorization
    if failure is None:
        checked = controller.validate_history(*documents)
        assert checked.source_sha256 == SOURCE_SHA
        assert checked.previous_output_cap == OUTPUT_CAP
        assert checked.uncompressed_bytes == SPILL_U
        assert checked.failed_run_id == OLD_RUN and checked.stopped_run_id == STOPPED_RUN
    else:
        with pytest.raises(ValueError):
            controller.validate_history(*documents)
    assert_no_mutation(evidence)


def test_pure_measurement_checks_limits_without_assigning_rss_status(controller, evidence):
    """합계·자원 수치만 검증하고 60% 초과의 최종 운영 상태는 정하지 않는다."""
    limits = controller.calculate_limits(
        previous_output_cap=OUTPUT_CAP,
        uncompressed_bytes=SPILL_U,
        fs_total_bytes=100000000001,
        mem_available_bytes=12000000001,
    )
    assert limits["memory_limit_bytes"] == 6000000000
    assert limits["min_free_bytes"] == OUTPUT_CAP + SPILL_U + 5000000001
    parameters = {"run_id": NEW_RUN, "code_version": DEPLOYED_CODE, "expected_sha256": SOURCE_SHA,
                  "prefix_rows": ROWS, **limits}
    argv = [
        item for key, value in parameters.items()
        for item in ("--" + key.replace("_", "-"), str(value))
    ]
    measurement = approved_measurement(argv, rss=8000000000)
    controller.validate_measurement(measurement, parameters, uncompressed_bytes=SPILL_U)
    for key, bad in (("source_records", ROWS - 1), ("output_bytes", OUTPUT_CAP + 1),
                     ("data_free_bytes", None), ("observed_spill_max_bytes", SPILL_U + 1),
                     ("raw_container_sha256_verified", False), ("full_csv_validated", True)):
        modified = measurement | {key: bad}
        with pytest.raises(ValueError):
            controller.validate_measurement(modified, parameters, uncompressed_bytes=SPILL_U)
    assert_no_mutation(evidence)


def synthetic_sample(controller, available, peak):
    """합성 child의 수명 RSS와 검증된 한도로 결과 검산 입력을 만든다."""
    limits = controller.calculate_limits(
        previous_output_cap=OUTPUT_CAP, uncompressed_bytes=SPILL_U,
        fs_total_bytes=100000000001, mem_available_bytes=available,
    )
    parameters = {
        "run_id": NEW_RUN, "code_version": DEPLOYED_CODE, "expected_sha256": SOURCE_SHA,
        "prefix_rows": ROWS, **limits,
    }
    argv = [
        item for key, value in parameters.items()
        for item in ("--" + key.replace("_", "-"), str(value))
    ]
    return argv, approved_measurement(argv, rss=peak), parameters


@pytest.mark.parametrize(
    ("available", "peak", "limit", "ratio", "eligible"),
    [(10, 5, 6, "1/2", True), (10, 6, 6, "3/5", True), (10, 7, 6, "7/10", False),
     (11, 6, 6, "6/11", True), (11, 7, 6, "7/11", False),
     (1152921504606846977, 691752902764108187, 691752902764108186,
      "691752902764108187/1152921504606846977", False)],
    ids=["below", "exact", "above", "odd-floor-kept", "odd-floor-excluded", "no-float-rounding"],
)
def test_rss_candidate_does_not_turn_valid_sample_into_failure(
    controller, available, peak, limit, ratio, eligible,
):
    """60%의 정확한 정수 경계와 기약 비율을 운영 후보에만 적용한다."""
    _, measured, parameters = synthetic_sample(controller, available, peak)
    result = controller.sample_result(
        measured, parameters, uncompressed_bytes=SPILL_U, start_mem_available_bytes=available,
    )
    assert result["sample_status"] == "passed_diagnostic_sample"
    assert result["start_mem_available_bytes"] == available
    assert result["rss_candidate_limit_bytes"] == limit
    assert result["peak_rss_bytes"] == peak
    assert result["peak_rss_ratio"] == ratio
    assert result["operating_candidate"] is eligible
    assert result["candidate_exclusion_reasons"] == (
        [] if eligible else ["peak_rss_over_60pct_start_available"]
    )


def synthetic_child_failure():
    """승인 러너의 안전 오류 형태에 복사 금지 표식을 의도적으로 더한다."""
    return {
        "error_type": "SpillObservationError", "phase": "gate", "reason": "free_bytes_below_minimum",
        "limits": {"max_spill_bytes": SPILL_U}, "error_message": PRIVATE_MARKER,
        "error_chain": [
            {"error_type": "SpillObservationError", "relation": "root", "parent": None, "frames": []},
            {"error_type": "FileNotFoundError", "relation": "cause", "parent": 0,
             "frames": [{"file_basename": "fixture.py", "function": "scan", "line": 9,
                         "locals": {"row": PRIVATE_MARKER}}]},
            {"error_type": "ConversionException", "relation": "context", "parent": 0, "frames": []},
        ],
        "interrupt_attempted": True, "interrupt_status": "failed",
        "interrupt_error_type": "PermissionError", "observer_joined": True, "query_status": "raised",
        "observed": {
            "scope": "spill_guard_sample", "spill_bytes": 17, "free_bytes": 0,
            "failed_sample": {"attempted": True, "completed": True, "spill_completed": True, "free_completed": True},
            "failure_step": "free_floor_check", "last_successful_sample": {"spill_bytes": 4, "free_bytes": 100},
        },
        "observer_diagnostic": {
            "message_category": "free_bytes_below_minimum", "spill_path_exists_at_failure": True,
            "sample": {"spill_bytes": 17, "free_bytes": 0, "free_scope": "measured"},
        },
    }


def test_child_failure_snapshot_preserves_only_safe_fields(controller, evidence):
    """합성 자식 오류의 원인·문맥·취소 진단만 보존한다."""
    error = controller.preserve_child_error(json.dumps(synthetic_child_failure()))
    assert (error["error_type"], error["phase"], error["reason"]) == (
        "SpillObservationError", "gate", "free_bytes_below_minimum",
    )
    assert [(node["error_type"], node["relation"]) for node in error["error_chain"]] == [
        ("SpillObservationError", "root"), ("FileNotFoundError", "cause"),
        ("ConversionException", "context"),
    ]
    assert error["interrupt_error_type"] == "PermissionError" and error["observer_joined"] is True
    assert error["observer_diagnostic"]["sample"]["free_bytes"] == 0
    assert set(error["error_chain"][1]["frames"][0]) == {"file_basename", "function", "line"}
    assert PRIVATE_MARKER not in json.dumps(error)
    assert_no_mutation(evidence)


def test_synthetic_marker_acquisition_remains_exclusive(controller, evidence):
    """운영 허용과 별개로 합성 표식의 O_EXCL 경쟁을 검증한다."""
    barrier = Barrier(2, timeout=5)
    calls = []
    lock = Lock()

    def claim(index):
        """같은 합성 파일의 생성 승자만 가짜 호출 횟수를 올린다."""
        barrier.wait()
        try:
            controller.acquire_marker(evidence["new_marker"], {"run_id": NEW_RUN, "synthetic_only": True})
        except FileExistsError:
            return False
        with lock:
            calls.append(index)
        return True

    with ThreadPoolExecutor(max_workers=2) as workers:
        outcomes = list(workers.map(claim, range(2)))
    assert outcomes.count(True) == len(calls) == 1
    consumed = evidence["new_marker"].read_bytes()
    with pytest.raises(FileExistsError):
        controller.acquire_marker(evidence["new_marker"], {"run_id": "synthetic-retry"})
    assert evidence["new_marker"].read_bytes() == consumed
    assert not evidence["result"].exists() and not evidence["diag"].exists()


def test_public_main_hides_invalid_cli_value_before_side_effect(controller, tmp_path):
    """잘못된 인자를 받은 새 프로세스는 launcher나 파일 쓰기 전에 안전하게 끝난다."""
    assert callable(controller.main)
    completed = isolated_cli(tmp_path, ["--" + PRIVATE_MARKER])
    assert safe_cli_error(completed)["phase"] == "argument_validation"
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("flag", ["-O", "-OO"])
def test_public_main_rejects_optimized_mode_without_side_effect(controller, tmp_path, flag):
    """최적화 모드는 파일 쓰기와 launcher 호출 전에 거부한다."""
    assert callable(controller.main)
    completed = isolated_cli(tmp_path, [], flags=(flag,))
    report = safe_cli_error(completed)
    assert report["phase"] == "preflight"
    assert "optim" in report["reason"]
    assert not list(tmp_path.iterdir())


def file_reference(path):
    """합성 artifact의 현재 바이트를 가리키는 경로·SHA 구조를 만든다."""
    return {"path": str(path), "sha256": sha256(path.read_bytes()).hexdigest()}


@pytest.fixture
def receipt_format_fixture(configured):
    """합성 receipt·plan의 형식만 구성하고 운영 의미 검증은 주장하지 않는다."""
    fixture = configured["source"].parent
    deployment = configured["deployment"]
    for relative in (
        "scripts/resource_calibration_once.py", "scripts/resource_calibration_ledger.py",
        "scripts/resource_calibration_ledger_loader.py", "uv.lock", "pyproject.toml",
    ):
        shutil.copyfile(ROOT / relative, deployment / relative)
    files_sha256 = {
        path.relative_to(deployment).as_posix(): sha256(path.read_bytes()).hexdigest()
        for path in sorted(deployment.rglob("*"))
        if path.is_file()
    }
    ledger = fixture / "synthetic-persistent-ledger"
    ledger.mkdir()
    marker = ledger / ("allowance-" + sha256(ALLOWANCE.encode("utf-8")).hexdigest() + ".json")
    plan = write_metadata(fixture / "synthetic-format-plan.json", {
        "schema_version": "elp.s1_21.prefix15m_plan.v2",
        "operation": "prefix_15000000_unpublished_once",
        "allowance_id": ALLOWANCE, "run_id": NEW_RUN,
        "source": {"root": str(configured["source"]), "raw_name": "synthetic.zip", "sha256": SOURCE_SHA},
        "diagnostic_root": str(configured["diag"]), "output_fs_anchor": str(configured["diag"].parent),
        "result_path": str(configured["result"]),
        "parameters": {
            "prefix_rows": ROWS, "batch_rows": 100000, "threads": 4,
            "max_output_bytes": OUTPUT_CAP, "max_spill_bytes": SPILL_U, "spill_dir_name": "synthetic-spill",
        },
        "live_resource_policy": {
            "memory_limit": "floor_start_mem_available_div_2",
            "min_free": "max_output_plus_max_spill_plus_ceil_output_fs_total_div_20",
            "rss_candidate": "peak_le_floor_3_start_available_div_5_not_abort",
        },
        "history": {"previous_success": file_reference(configured["previous"])},
    })
    review = fixture / "synthetic-review-shape.md"
    review.write_text("합성 구조 참고 자료. 실제 판정 아님.\n", encoding="utf-8")
    authorization = fixture / "synthetic-alf-shape.md"
    authorization.write_text("합성 구조 참고 자료. 실제 허용 근거 아님.\n", encoding="utf-8")
    receipt = write_metadata(fixture / "synthetic-format-receipt.json", {
        "schema_version": "elp.s1_21.execution_approval.v1",
        "approval_id": "synthetic-format-only-receipt",
        "reviewer": "veri", "issued_at_utc": "2026-11-20T00:00:00Z",
        "verdict": "approved_for_single_unpublished_diagnostic_attempt",
        "review_evidence": file_reference(review),
        "deployment": {
            "code_root": str(deployment), "base_commit": DEPLOYED_CODE,
            "entrypoint": "scripts/resource_calibration_once.py", "files_sha256": files_sha256,
        },
        "execution_plan": file_reference(plan),
        "operating_authorization": {
            "issuer": "alf", "decision_id": "synthetic-alf-shape-only", "allowance_id": ALLOWANCE,
            "evidence": file_reference(authorization),
        },
        "single_use": {
            "marker_path": str(marker), "max_attempts": 1,
            "retained_attempts": [
                {"run_id": OLD_RUN, "result": file_reference(configured["failed"]),
                 "classification": "historical_failure", "markers": []},
                {"run_id": STOPPED_RUN, "result": file_reference(configured["stopped"]),
                 "classification": "excluded_interrupted_attempt", "markers": [file_reference(configured["old_marker"])]},
            ],
        },
    })
    # 합성 시험의 별도 pin을 명시한다. 이 값에 운영 승인 의미를 부여하지 않는다.
    receipt_config = write_metadata(fixture / "synthetic-format-config.json", {
        "receipt_path": str(receipt), "expected_receipt_sha256": file_reference(receipt)["sha256"],
    })
    return configured | {
        "receipt": receipt, "plan": plan, "review": review, "alf_evidence": authorization,
        "new_marker": marker, "receipt_config": receipt_config, "trusted_ledger": ledger,
    }


def install_synthetic_ledger(code, root, source):
    """발급 도구 없이 테스트 전용 v4 메타데이터와 배포 사본의 원본 바이트를 만든다."""
    code.chmod(0o700)
    root.chmod(0o700)
    parent = root.with_name("synthetic-v4-metadata")
    parent.mkdir(mode=0o700)
    config, activation, locator, decision = [
        parent / name for name in ("config.json", "activation.json", "locator.json", "decision.json")
    ]
    decision_id = "synthetic-v4-decision"

    def document(path, fields):
        """합성 JSON을 쓰고 고정 모드와 바이트 digest를 반환한다."""
        write_metadata(path, fields).chmod(0o600)
        return file_reference(path)["sha256"]

    record_sha = document(root / "bootstrap-record.json", {
        "schema": "elp-calibration-ledger-bootstrap/v1",
        "root": str(root), "config_path": str(config), "created_at_utc": "2026-11-20T00:00:00Z",
        "uid": os.getuid(), "path_decision_id": decision_id,
        "tool": {"path": "synthetic-tool.py", "sha256": "a" * 64, "git_commit": "b" * 40},
    })
    config_sha = document(config, {
        "schema": "elp-calibration-ledger-config/v1", "root": str(root),
        "bootstrap_record_sha256": record_sha, "path_decision_id": decision_id,
    })
    info = root.stat()
    activation_sha = document(activation, {
        "schema": "elp-calibration-ledger-activation/v1", "decision_id": "synthetic-activation",
        "path_decision_id": decision_id, "config_path": str(config),
        "config_sha256": config_sha, "record_sha256": record_sha, "root_path": str(root),
        "root_dev": info.st_dev, "root_ino": info.st_ino, "verified_at_utc": "2026-11-20T00:01:00Z",
    })
    document(locator, {
        "schema": "elp-calibration-ledger-locator/v1",
        "activation_path": str(activation), "activation_sha256": activation_sha,
    })
    decision_sha = document(decision, {
        "schema": "elp-calibration-ledger-path-decision/v1", "decision_id": decision_id,
        "decided_at_utc": "2026-11-20T00:00:00Z", "root_path": str(root), "config_path": str(config),
        "activation_path": str(activation), "locator_path": str(locator),
        "protected_checkout_roots": [str(code)], "protected_lake_roots": [str(source)],
        "hermes_cache_roots": [str(root.parent / "synthetic-cache")],
        "temp_roots": [str(root.parent / "synthetic-temp")],
        "lake_root_source": {"env_file": str(code / ".env"), "anchor_dir": str(code),
                             "raw_value": str(source)},
    })
    trust = code / "deploy/calibration-trust.json"
    trust.parent.mkdir(mode=0o700)
    return document(trust, {
        "schema": "elp-calibration-trust/v1", "path_decision_path": str(decision),
        "path_decision_sha256": decision_sha, "locator_path": str(locator),
    })


def bind_synthetic_ledger(case):
    """합성 receipt와 기존 설정 채널에 별도로 받은 기대값의 모형을 구성한다."""
    trust_sha = install_synthetic_ledger(case["deployment"], case["trusted_ledger"], case["source"])
    receipt = read_metadata(case["receipt"])
    receipt["deployment"]["files_sha256"]["deploy/calibration-trust.json"] = trust_sha
    write_metadata(case["receipt"], receipt)
    write_metadata(case["receipt_config"], {
        "receipt_path": str(case["receipt"]), "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
    })
    return case


@pytest.fixture
def bound_receipt_format_fixture(receipt_format_fixture):
    """기존 검산 시험에 A5 필수 배포 파일을 담은 합성 입력을 제공한다."""
    return bind_synthetic_ledger(receipt_format_fixture)


def test_receipt_format_fixture_carries_no_live_or_execution_evidence(bound_receipt_format_fixture):
    """시험 합성 문서의 결속 형태만 검산하고 실제 허용 증거를 만들지 않는다."""
    case = bound_receipt_format_fixture
    receipt = read_metadata(case["receipt"])
    plan = read_metadata(case["plan"])
    assert receipt["approval_id"].startswith("synthetic-")
    assert receipt["execution_plan"] == file_reference(case["plan"])
    assert plan["schema_version"] == "elp.s1_21.prefix15m_plan.v2"
    assert plan["history"] == {"previous_success": file_reference(case["previous"])}
    assert receipt["operating_authorization"]["allowance_id"] == plan["allowance_id"]
    assert receipt["single_use"]["marker_path"] == str(case["new_marker"])
    assert len(receipt["single_use"]["retained_attempts"]) == 2
    assert plan["parameters"] == {
        "prefix_rows": ROWS, "batch_rows": 100000, "threads": 4,
        "max_output_bytes": OUTPUT_CAP, "max_spill_bytes": SPILL_U, "spill_dir_name": "synthetic-spill",
    }
    assert "memory_limit_bytes" not in plan["parameters"] and "min_free_bytes" not in plan["parameters"]
    assert_no_mutation(case)


def run_receipt_check(case, tmp_path, *, no_read=None):
    """실제 검증 대상 controller의 코드 위치에서 합성 check-only만 호출한다."""
    return isolated_cli(
        tmp_path, ["--config", str(case["receipt_config"])], code_root=case["deployment"],
        no_read=no_read or (case["source"] / "raw" / "synthetic.zip"),
    )


def replace_plan_and_repins(case, plan):
    """합성 변형 plan의 pin을 다시 묶어 검증 단계의 앞선 해시 오류와 분리한다."""
    write_metadata(case["plan"], plan)
    receipt = read_metadata(case["receipt"])
    receipt["execution_plan"] = file_reference(case["plan"])
    write_metadata(case["receipt"], receipt)
    write_metadata(case["receipt_config"], {
        "receipt_path": str(case["receipt"]), "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
    })


def replace_previous_and_repins(case, previous):
    """합성 5M 문서를 plan과 receipt의 바이트 pin에 연결한다."""
    write_metadata(case["previous"], previous)
    plan = read_metadata(case["plan"])
    plan["history"]["previous_success"] = file_reference(case["previous"])
    replace_plan_and_repins(case, plan)


def test_pinned_plan_v2_checks_5m_without_following_previous_result(controller, bound_receipt_format_fixture, tmp_path):
    """정상 5M의 유한 타이밍을 보존하고 비결속 이전 문서를 따라가지 않는다."""
    case = bound_receipt_format_fixture
    unpinned = tmp_path / "never-follow.json"
    unpinned.write_text(PRIVATE_MARKER, encoding="utf-8")
    previous = read_metadata(case["previous"])
    previous["previous_result"] = str(unpinned)
    replace_previous_and_repins(case, previous)
    stored = case["previous"].read_bytes()
    completed = run_receipt_check(case, tmp_path, no_read=unpinned)
    assert completed.returncode == 0 and completed.stderr == ""
    preview = json.loads(completed.stdout)
    assert preview["status"] == "check_only"
    assert preview["receipt_and_plan_shape_verified"] is True
    assert preview["approval_semantics_verified"] is False
    assert preview["execution_permitted"] is False
    assert preview["prefix_rows"] == ROWS and preview["publication_requested"] is False
    assert read_metadata(case["previous"])["measurement"]["elapsed_seconds"] == 1.25
    assert read_metadata(case["previous"])["parameters"]["max_spill_bytes"] == 0
    assert case["previous"].read_bytes() == stored
    assert_no_mutation(case)


@pytest.mark.parametrize("fault", ["v1", "missing-history", "missing-sha", "extra-history"])
def test_missing_or_old_plan_lineage_cannot_reach_claim(
    controller, bound_receipt_format_fixture, tmp_path, fault,
):
    """파일 해시가 맞아도 v1·누락·추가 5M 참조는 허용하지 않는다."""
    case = bound_receipt_format_fixture
    plan = read_metadata(case["plan"])
    if fault == "v1":
        plan["schema_version"] = "elp.s1_21.prefix15m_plan.v1"
        del plan["history"]
    elif fault == "missing-history":
        del plan["history"]
    elif fault == "missing-sha":
        del plan["history"]["previous_success"]["sha256"]
    else:
        plan["history"]["override"] = file_reference(case["previous"])
    replace_plan_and_repins(case, plan)
    completed = run_receipt_check(case, tmp_path)
    error = safe_cli_error(completed)
    assert (error["phase"], error["reason"]) == ("preflight", "plan_schema_mismatch")
    assert_no_mutation(case)


def test_5m_file_hash_is_checked_without_repinning(controller, bound_receipt_format_fixture, tmp_path):
    """plan과 receipt가 그대로면 5M 원문 바이트 변경을 발견한다."""
    case = bound_receipt_format_fixture
    with case["previous"].open("a", encoding="utf-8") as output:
        output.write("\n")
    completed = run_receipt_check(case, tmp_path)
    assert safe_cli_error(completed)["reason"] == "previous_success_hash_mismatch"
    assert_no_mutation(case)


def test_pinned_5m_file_must_exist(controller, bound_receipt_format_fixture, tmp_path):
    """검증 대상의 합성 5M 파일이 사라져도 현재 값이나 다른 기록으로 대체하지 않는다."""
    case = bound_receipt_format_fixture
    case["previous"].unlink()
    completed = run_receipt_check(case, tmp_path)
    assert safe_cli_error(completed)["reason"] == "referenced_file_unavailable"
    assert_no_mutation(case)


@pytest.mark.parametrize(("kind", "reason"), [
    ("symlink", "noncanonical_path"), ("source", "evidence_overlaps_source"),
])
def test_5m_reference_refuses_unsafe_paths_before_open(controller, bound_receipt_format_fixture, tmp_path, kind, reason):
    """5M 참조의 경로 별칭과 원본 디렉터리 내부 입력을 열기 전에 거부한다."""
    case = bound_receipt_format_fixture
    plan = read_metadata(case["plan"])
    if kind == "symlink":
        unacceptable = tmp_path / "synthetic-5m-alias.json"
        unacceptable.symlink_to(case["previous"])
        reference = {"path": str(unacceptable), "sha256": file_reference(case["previous"])["sha256"]}
    else:
        unacceptable = case["source"] / "raw" / "synthetic.zip"
        reference = {"path": str(unacceptable), "sha256": SOURCE_SHA}
    plan["history"]["previous_success"] = reference
    replace_plan_and_repins(case, plan)
    completed = run_receipt_check(case, tmp_path, no_read=unacceptable)
    assert safe_cli_error(completed)["reason"] == reason
    assert_no_mutation(case)


@pytest.mark.parametrize(("fault", "reason"), [
    ("status", "historical_status_mismatch"),
    ("prefix", "historical_measurement_count_mismatch"),
    ("record-range", "historical_measurement_count_mismatch"),
    ("source", "historical_measurement_identity_mismatch"),
    ("source-root", "previous_success_source_mismatch"),
    ("run-id", "historical_measurement_identity_mismatch"),
    ("u", "historical_measurement_count_mismatch"),
    ("output-derived", "previous_success_projection_mismatch"),
    ("historical-spill", "previous_success_limits_mismatch"),
    ("gate-total", "historical_measurement_count_mismatch"),
    ("output-limit", "previous_success_resource_mismatch"),
    ("raw-sha", "historical_measurement_scope_mismatch"),
    ("full-crc", "historical_measurement_scope_mismatch"),
])
def test_5m_metadata_faults_cannot_reach_claim_even_with_correct_hashes(
    controller, bound_receipt_format_fixture, tmp_path, fault, reason,
):
    """파일 pin이 모두 맞아도 5M 식별·실측·샘플 경계가 잘못되면 거부한다."""
    case = bound_receipt_format_fixture
    previous = read_metadata(case["previous"])
    measured = previous["measurement"]
    if fault == "status":
        previous["status"] = "running"
    elif fault == "prefix":
        measured["prefix_rows"] = 5000000.0
    elif fault == "record-range":
        measured["source_record_no_first"] = 2
    elif fault == "source":
        measured["source_file_id"] = "f" * 64
    elif fault == "source-root":
        previous["parameters"]["source_root"] = str(tmp_path / "synthetic-other-source")
    elif fault == "run-id":
        measured["run_id"] = "synthetic-unrelated-5m"
    elif fault == "u":
        measured["member_uncompressed_bytes"] -= 1
    elif fault == "output-derived":
        measured["output_bytes"] -= 1
        measured["final_output_bytes"] -= 1
    elif fault == "historical-spill":
        measured["limits"]["max_spill_bytes"] = SPILL_U
    elif fault == "gate-total":
        measured["bronze_rows"] -= 1
    elif fault == "output-limit":
        previous["parameters"]["max_output_bytes"] = measured["output_bytes"] - 1
        measured["limits"]["max_output_bytes"] = measured["output_bytes"] - 1
    elif fault == "raw-sha":
        measured["raw_container_sha256_verified"] = False
    else:
        measured["full_member_crc_validated"] = True
    replace_previous_and_repins(case, previous)

    completed = run_receipt_check(case, tmp_path)
    error = safe_cli_error(completed)
    assert (error["phase"], error["reason"]) == ("preflight", reason)
    assert_no_mutation(case)


def test_exact_output_projection_rounds_up_then_caps_at_u(controller):
    """5M 실측의 정수 ceil과 U 상한을 각각 검증한다."""
    assert controller.project_output_cap(PREVIOUS_OUTPUT, SPILL_U) == OUTPUT_CAP
    assert controller.project_output_cap(3, 100) == 14
    assert controller.project_output_cap(3, 13) == 13


@pytest.mark.parametrize("source_of_input", ["format-schema", "operator-boolean"])
def test_format_material_and_self_approval_are_not_bootstrap_inputs(
    controller, bound_receipt_format_fixture, tmp_path, source_of_input,
):
    """형식 문서나 운영자가 주장한 bool로 합성 실행 자격을 대체할 수 없다."""
    case = bound_receipt_format_fixture
    if source_of_input == "format-schema":
        config = ROOT / "diagnostics/operator-approval-format-v1/operator-execution-approval-v1.schema.json"
    else:
        config = write_metadata(tmp_path / "synthetic-operator-claim.json", {
            "approved": True, "receipt_path": str(case["receipt"]),
        })
    completed = isolated_cli(
        tmp_path, ["--config", str(config)],
        no_read=case["source"] / "raw" / "synthetic.zip",
    )
    safe_cli_error(completed)
    assert_no_mutation(case)


@pytest.mark.parametrize("override", ["--run-id", "--max-spill-bytes", "--source-root", "--trusted-ledger-root"])
def test_external_cli_has_no_plan_override(
    controller, bound_receipt_format_fixture, tmp_path, override,
):
    """외부 CLI로 심사된 run·한도·원본 경로를 덮어쓸 수 없다."""
    case = bound_receipt_format_fixture
    completed = isolated_cli(
        tmp_path, ["--config", str(case["receipt_config"]), override, PRIVATE_MARKER],
        no_read=case["source"] / "raw" / "synthetic.zip",
    )
    assert safe_cli_error(completed)["phase"] == "argument_validation"
    assert_no_mutation(case)


def test_receipt_byte_pin_precedes_json_parse(controller, bound_receipt_format_fixture, tmp_path):
    """잘못된 바이트 pin은 JSON 원문을 파싱하기 전에 거부한다."""
    case = bound_receipt_format_fixture
    case["receipt"].write_text('{"' + PRIVATE_MARKER + '"', encoding="utf-8")
    completed = isolated_cli(tmp_path, ["--config", str(case["receipt_config"])])
    reason = safe_cli_error(completed)["reason"]
    assert "hash" in reason or "digest" in reason
    assert_no_mutation(case)


def test_receipt_duplicate_keys_rejected_even_with_matching_byte_pin(controller, bound_receipt_format_fixture, tmp_path):
    """바이트 pin이 맞아도 중복 reviewer로 앞의 값을 덮어쓰지 못한다."""
    case = bound_receipt_format_fixture
    original = case["receipt"].read_text(encoding="utf-8")
    case["receipt"].write_text('{"reviewer": "' + PRIVATE_MARKER + '", ' + original[1:], encoding="utf-8")
    config = read_metadata(case["receipt_config"])
    config["expected_receipt_sha256"] = file_reference(case["receipt"])["sha256"]
    write_metadata(case["receipt_config"], config)
    completed = isolated_cli(tmp_path, ["--config", str(case["receipt_config"])])
    assert safe_cli_error(completed)["reason"] == "duplicate_json_key"
    assert_no_mutation(case)


@pytest.mark.parametrize("artifact", ["review", "alf_evidence", "plan"])
def test_receipt_binds_each_referenced_artifact_without_writes(
    controller, bound_receipt_format_fixture, tmp_path, artifact,
):
    """receipt가 유효한 바이트여도 판정문·Alf 근거·plan의 변조를 별도로 거부한다."""
    case = bound_receipt_format_fixture
    with case[artifact].open("a", encoding="utf-8") as target:
        target.write(PRIVATE_MARKER)
    completed = isolated_cli(tmp_path, ["--config", str(case["receipt_config"])])
    reason = safe_cli_error(completed)["reason"]
    assert "hash" in reason or "digest" in reason
    assert_no_mutation(case)


@pytest.mark.parametrize("bad", [True, 1.0, None], ids=["bool", "float", "null"])
def test_receipt_max_attempts_requires_actual_integer_one(controller, bound_receipt_format_fixture, bad):
    """형식 검증에서 bool, float, 미정값을 허용 횟수 1로 해석하지 않는다."""
    case = bound_receipt_format_fixture
    receipt = read_metadata(case["receipt"])
    receipt["single_use"]["max_attempts"] = bad
    with pytest.raises(ValueError):
        controller.validate_receipt_shape(receipt)
    assert_no_mutation(case)


def test_approval_shape_does_not_add_live_values_to_plan(controller, bound_receipt_format_fixture):
    """형식은 원래 정적 plan만 허용하며 시작 자원 값의 덮어쓰기를 거부한다."""
    case = bound_receipt_format_fixture
    receipt = read_metadata(case["receipt"])
    plan = read_metadata(case["plan"])
    controller.validate_receipt_shape(receipt)
    controller.validate_plan_shape(plan)
    plan["parameters"]["memory_limit_bytes"] = 100
    with pytest.raises(ValueError):
        controller.validate_plan_shape(plan)
    assert_no_mutation(case)


@pytest.fixture
def unconfigured_execution_runtime(receipt_format_fixture, monkeypatch):
    """검토한 controller 사본을 로드하고 실제 하위 프로세스를 차단한다."""
    case = receipt_format_fixture
    path = case["deployment"] / "scripts/resource_calibration_once.py"
    spec = spec_from_file_location("synthetic_once_execution_fixture", path)
    assert spec is not None and spec.loader is not None
    instance = module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, instance)
    spec.loader.exec_module(instance)
    monkeypatch.setattr(instance.os, "uname", lambda: type("SyntheticUname", (), {
        "release": "synthetic-microsoft-wsl",
    })())

    def forbidden_subprocess(*args, **kwargs):
        """주입 경계 밖의 실제 subprocess는 절대 호출하지 않는다."""
        pytest.fail("합성 fixture에서 실제 subprocess를 호출했습니다")

    monkeypatch.setattr(subprocess, "Popen", forbidden_subprocess)
    return instance, case


@pytest.fixture
def execution_runtime(unconfigured_execution_runtime):
    """공개 실행의 권위 사슬을 합성 원본 바이트와 pin으로 구성한다."""
    instance, case = unconfigured_execution_runtime
    return instance, bind_synthetic_ledger(case)


def call_synthetic_execute(runtime, case):
    """반드시 합성 경로의 설정으로만 공개 실행 분기를 호출한다."""
    assert "synthetic-format-config" in case["receipt_config"].name
    assert case["receipt_config"].parent == case["source"].parent
    assert case["deployment"].is_relative_to(case["source"].parent)
    return runtime.main(["--config", str(case["receipt_config"]), "--execute"])


def synthetic_reissue(case, token, *, marker=None):
    """같은 합성 allowance로 별도 receipt·plan·출력 경로를 묶는다."""
    parent = case["source"].parent
    receipt_data = read_metadata(case["receipt"])
    plan_data = read_metadata(case["plan"])
    plan_data.update(
        run_id=f"synthetic-{token}-run",
        diagnostic_root=str(case["diag"].with_name(f"synthetic-{token}-diagnostic")),
        result_path=str(case["result"].with_name(f"synthetic-{token}-result.json")),
    )
    new_plan = write_metadata(parent / f"synthetic-{token}-plan.json", plan_data)
    receipt_data.update(approval_id=f"synthetic-{token}-approval", execution_plan=file_reference(new_plan))
    if marker is not None:
        receipt_data["single_use"]["marker_path"] = str(marker)
    new_receipt = write_metadata(parent / f"synthetic-{token}-receipt.json", receipt_data)
    config = write_metadata(parent / f"synthetic-format-config-{token}.json", {
        "receipt_path": str(new_receipt), "expected_receipt_sha256": file_reference(new_receipt)["sha256"],
    })
    return case | {
        "plan": new_plan, "receipt": new_receipt, "receipt_config": config,
        "diag": Path(plan_data["diagnostic_root"]), "result": Path(plan_data["result_path"]),
        "new_marker": Path(receipt_data["single_use"]["marker_path"]),
    }


@pytest.mark.parametrize("mode", ["rss-only", "malformed-trace", "error-with-zero", "malformed-stderr"])
def test_child_result_interpretation_independent_of_execution_receipt(controller, evidence, mode):
    """실제 승인과 무관한 자식 결과 판별만 합성 완료 객체로 검증한다."""
    start_available = 10000000001
    argv, measured, parameters = synthetic_sample(controller, start_available, 6000000001)
    stderr = ""
    if mode == "malformed-trace":
        measured["phase_diagnostics"]["after_gate"]["proc_peak_rss_bytes"] = PRIVATE_MARKER
    elif mode == "error-with-zero":
        stderr = json.dumps(synthetic_child_failure())
    elif mode == "malformed-stderr":
        stderr = PRIVATE_MARKER
    result = controller.completed_child_result(
        subprocess.CompletedProcess(argv, 0, stdout=json.dumps(measured), stderr=stderr),
        parameters, uncompressed_bytes=SPILL_U, start_mem_available_bytes=start_available,
    )
    assert result["exit_code"] == 0 and result["process_state"] == "exited"
    if mode == "rss-only":
        assert result["sample_status"] == "passed_diagnostic_sample"
        assert result["operating_candidate"] is False
    else:
        assert result["sample_status"] is None and "measurement" not in result
        assert result["failure"]["phase"] == ("gate" if mode == "error-with-zero" else "output_validation")
    assert PRIVATE_MARKER not in json.dumps(result)
    assert_no_mutation(evidence)


def test_public_execute_dispatches_mock_once_after_durable_marker(
    execution_runtime, monkeypatch, capsys,
):
    """표식·FS 관측·기동 순서와 RSS 후보 탈락 상태를 공개 main에서 검증한다."""
    runtime, case = execution_runtime
    events = []
    commands = []
    real_fsync = os.fsync

    def record_fsync(descriptor):
        """합성 표식 파일과 부모의 fsync 호출 완료만 기록한다."""
        name = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        real_fsync(descriptor)
        if name == case["new_marker"]:
            events.append("marker_fsync")
        elif name == case["new_marker"].parent:
            events.append("ledger_fsync")

    def observe(parent):
        """합성 자원 시작값은 배타 표식을 확보한 뒤 한 번만 읽어야 한다."""
        assert case["new_marker"].is_file() and not case["diag"].exists()
        assert Path(parent) == case["diag"].parent
        events.append("live_resources")
        return 10000000001, 100000000001, 20000000000

    def fake_launch(argv, *, env, cwd):
        """가짜 child의 수명 RSS만 갖는 성공 메타데이터를 생성한다."""
        events.append("launch")
        commands.append((argv, env, cwd))
        assert events == ["marker_fsync", "ledger_fsync", "live_resources", "launch"]
        assert not case["diag"].exists()
        arguments = argv[argv.index("--expected-runner-root"):]
        measurement = approved_measurement(arguments, rss=6000000001)
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(measurement), stderr="")

    monkeypatch.setattr(runtime.os, "fsync", record_fsync)
    monkeypatch.setattr(runtime, "observe_resources", observe)
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)

    assert call_synthetic_execute(runtime, case) == 0
    assert PRIVATE_MARKER not in "".join(capsys.readouterr())
    assert len(commands) == 1
    argv, env, cwd = commands[0]
    assert str(case["deployment"] / "scripts/resource_calibration_start.py") in argv
    assert Path(cwd) == case["deployment"]
    assert "PYTHONOPTIMIZE" not in env
    persisted = read_metadata(case["result"])
    assert persisted["sample_status"] == "passed_diagnostic_sample"
    assert persisted["operating_candidate"] is False
    assert persisted["peak_rss_ratio"] == "6000000001/10000000001"
    assert persisted["rss_candidate_limit_bytes"] == 6000000000
    assert persisted["start_mem_available_bytes"] == 10000000001
    assert persisted["allowed_attempt_consumed"] is True and persisted["automatic_retry"] is False
    assert not case["diag"].exists()
    marker = case["new_marker"].read_bytes()
    assert call_synthetic_execute(runtime, case) == 1
    assert len(commands) == 1
    assert case["new_marker"].read_bytes() == marker


_RSS_PHASE_ORDER = ("after_intermediate", "after_split", "before_gate", "after_gate")
_RSS_OVER_LIMIT = "peak_rss_over_60pct_start_available"
_RSS_INCONSISTENT = "rss_observations_inconsistent"


@pytest.mark.parametrize("peaks, final, selected, ratio, reasons", [
    ((8000000000,) * 4, 1, 8000000000, "2/3", {_RSS_OVER_LIMIT, _RSS_INCONSISTENT}),
    ((1000000000, 3000000000, 5000000000, 6000000000), 5500000000,
     6000000000, "1/2", {_RSS_INCONSISTENT}),
    ((6000000000, 5000000000, 6500000000, 6500000000), 6500000000,
     6500000000, "13/24", {_RSS_INCONSISTENT}),
    ((1000000000, 2000000000, 3000000000, 4000000000), 4000000000, 4000000000, "1/3", set()),
    ((1000000000, 4000000000, 5000000000, 6000000000), 7200000000, 7200000000, "3/5", set()),
    ((3000000000, 5000000000, 7500000000, 8000000000), 8000000000,
     8000000000, "2/3", {_RSS_OVER_LIMIT}),
    ((1000000000, None, 3000000000, 4000000000), 4000000000, 4000000000, "1/3", set()),
    ((6000000000, None, 5000000000, 6500000000), 6500000000,
     6500000000, "13/24", {_RSS_INCONSISTENT}),
], ids=["highest-phase", "final-drop-below-limit", "mid-phase-drop", "below", "exact", "above",
        "unavailable-phase", "drop-across-unavailable-phase"])
def test_public_execute_uses_ordered_lifetime_rss_for_candidate_only(
    execution_runtime, monkeypatch, capsys, peaks, final, selected, ratio, reasons,
):
    """키 순서와 순간 RSS를 배제하고 수명 관측 원값 및 샘플 성공을 유지한다."""
    runtime, case = execution_runtime
    measurements = []

    def fake_launch(argv, *, env, cwd):
        """단계 키를 역순으로 보내고 순간 RSS는 후보 한도보다 크게 기록한다."""
        measured = approved_measurement(argv[argv.index("--expected-runner-root"):], rss=final)
        phases = measured["phase_diagnostics"]
        for phase, peak in zip(_RSS_PHASE_ORDER, peaks, strict=True):
            phases[phase].update(
                proc_peak_rss_bytes=peak,
                proc_peak_rss_error_type="SyntheticReadError" if peak is None else None,
                proc_current_rss_bytes=9000000000,
            )
        measured["phase_diagnostics"] = {phase: phases[phase] for phase in reversed(_RSS_PHASE_ORDER)}
        measurements.append(measured)
        return subprocess.CompletedProcess(argv, 0, json.dumps(measured), "")

    monkeypatch.setattr(runtime, "observe_resources", lambda _: (12000000000, 100000000001, 20000000000))
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert call_synthetic_execute(runtime, case) == 0
    result = read_metadata(case["result"])
    assert json.loads(capsys.readouterr().out) == result
    assert result["sample_status"] == "passed_diagnostic_sample" and "failure" not in result
    expected_measurement = {key: value for key, value in measurements[0].items()
                            if key != "csv_reader_read_ahead_possible"}
    assert result["measurement"] == expected_measurement
    assert result["start_mem_available_bytes"] == 12000000000
    assert result["rss_candidate_limit_bytes"] == 7200000000
    assert result["peak_rss_bytes"] == selected and result["peak_rss_ratio"] == ratio
    assert result["operating_candidate"] is (not reasons)
    assert set(result["candidate_exclusion_reasons"]) == reasons
    assert len(result["candidate_exclusion_reasons"]) == len(reasons)
    assert result["allowed_attempt_consumed"] is True and result["automatic_retry"] is False
    assert not case["diag"].exists()
    marker = case["new_marker"].read_bytes()
    saved = case["result"].read_bytes()
    assert call_synthetic_execute(runtime, case) == 1 and len(measurements) == 1
    assert case["new_marker"].read_bytes() == marker and case["result"].read_bytes() == saved


@pytest.mark.parametrize("fault", ["missing-final", "all-unavailable", "boolean-final", "float-phase"])
def test_public_execute_rejects_invalid_lifetime_rss_without_fabricating_zero(
    execution_runtime, monkeypatch, capsys, fault,
):
    """필수 최종값과 타입 오류에는 후보 제외만으로 성공을 부여하지 않는다."""
    runtime, case = execution_runtime
    launches = []

    def fake_launch(argv, *, env, cwd):
        """다른 게이트 입력을 유지하며 RSS 메타데이터에만 지정 오류를 만든다."""
        launches.append(True)
        measured = approved_measurement(argv[argv.index("--expected-runner-root"):])
        if fault == "missing-final":
            del measured["proc_peak_rss_bytes"]
        elif fault == "all-unavailable":
            measured["proc_peak_rss_bytes"] = None
            for sample in measured["phase_diagnostics"].values():
                sample.update(proc_peak_rss_bytes=None, proc_peak_rss_error_type="SyntheticReadError")
        elif fault == "boolean-final":
            measured["proc_peak_rss_bytes"] = True
        else:
            measured["phase_diagnostics"]["after_split"]["proc_peak_rss_bytes"] = 1000000000.0
        return subprocess.CompletedProcess(argv, 0, json.dumps(measured), "")

    monkeypatch.setattr(runtime, "observe_resources", lambda _: (12000000000, 100000000001, 20000000000))
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert call_synthetic_execute(runtime, case) == 1
    result = read_metadata(case["result"])
    assert json.loads(capsys.readouterr().err) == result
    assert result["sample_status"] is None and result["failure"]["phase"] == "output_validation"
    assert result.get("operating_candidate") is not True and result.get("peak_rss_bytes") is None
    assert result["allowed_attempt_consumed"] is True and result["automatic_retry"] is False
    assert launches == [True] and case["new_marker"].is_file() and not case["diag"].exists()


@pytest.mark.parametrize("mode", [
    "structured-child-error", "unparseable-stderr", "unparseable-stdout", "mismatched-count",
    "malformed-trace", "stderr-with-zero", "child-terminated", "launcher-raises",
    "result-write-conflict",
])
def test_public_execute_preserves_failure_and_consumes_marker(
    execution_runtime, monkeypatch, capsys, mode,
):
    """공개 분기는 가짜 기동·출력·결과 저장의 실패를 샘플 성공으로 바꾸지 않는다."""
    runtime, case = execution_runtime
    calls = []
    conflict = {"synthetic_conflict": True}

    def observe(parent):
        """승인 소비 이후의 시작 관측값을 합성한다."""
        assert case["new_marker"].exists()
        return 12000000000, 100000000001, 20000000000

    def fake_launch(argv, *, env, cwd):
        """운영 작업을 시작하지 않고 실패 조건 하나만 돌려준다."""
        calls.append(tuple(argv))
        if mode == "launcher-raises":
            raise PermissionError(PRIVATE_MARKER)
        if mode == "child-terminated":
            return subprocess.CompletedProcess(argv, -15, stdout="", stderr="")
        if mode == "unparseable-stdout":
            return subprocess.CompletedProcess(argv, 0, stdout=PRIVATE_MARKER, stderr="")
        if mode in {"mismatched-count", "malformed-trace", "stderr-with-zero"}:
            measured = approved_measurement(argv[argv.index("--expected-runner-root"):])
            if mode == "mismatched-count":
                measured["source_records"] -= 1
            if mode == "malformed-trace":
                measured["phase_diagnostics"]["after_gate"]["proc_peak_rss_bytes"] = PRIVATE_MARKER
            stderr = json.dumps(synthetic_child_failure()) if mode == "stderr-with-zero" else ""
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(measured), stderr=stderr)
        if mode == "unparseable-stderr":
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr=PRIVATE_MARKER)
        if mode == "result-write-conflict":
            write_metadata(case["result"], conflict)
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr=json.dumps(synthetic_child_failure()))

    monkeypatch.setattr(runtime, "observe_resources", observe)
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert call_synthetic_execute(runtime, case) == 1
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert PRIVATE_MARKER not in output
    assert len(calls) == 1 and not case["diag"].exists()
    marker_before = case["new_marker"].read_bytes()
    if mode == "result-write-conflict":
        assert read_metadata(case["result"]) == conflict
        assert "SpillObservationError" in output and "FileExistsError" in output
    else:
        result = read_metadata(case["result"])
        assert result["sample_status"] != "passed_diagnostic_sample"
        assert result["allowed_attempt_consumed"] is True and result["automatic_retry"] is False
        assert PRIVATE_MARKER not in json.dumps(result)
        if mode in {"structured-child-error", "stderr-with-zero"}:
            failure = result["failure"]
            assert failure["reason"] == "free_bytes_below_minimum"
            assert failure["phase"] == "gate"
            assert failure["limits"]["max_spill_bytes"] == SPILL_U
            assert failure["observed"]["failed_sample"]["attempted"] is True
            assert failure["observed"]["last_successful_sample"]["free_bytes"] == 100
            assert failure["observer_diagnostic"]["sample"]["free_bytes"] == 0
            assert [item["relation"] for item in failure["error_chain"]] == ["root", "cause", "context"]
            assert failure["interrupt_error_type"] == "PermissionError"
            assert failure["query_status"] == "raised" and failure["observer_joined"] is True
        elif mode == "child-terminated":
            assert result["exit_code"] == -15 and result["process_state"] == "terminated"
    assert call_synthetic_execute(runtime, case) == 1
    assert len(calls) == 1 and case["new_marker"].read_bytes() == marker_before


@pytest.mark.parametrize("stage", ["marker-file", "ledger-parent", "live-observation", "live-low-free"])
def test_public_execute_never_launches_after_marker_or_observation_error(
    execution_runtime, monkeypatch, capsys, stage,
):
    """소진 표식에 필요한 내구성 확인이나 live 관측이 실패하면 기동하지 않는다."""
    runtime, case = execution_runtime
    real_fsync = os.fsync
    launches = []
    observed = []

    def failing_fsync(fd):
        """합성 표식 또는 그 부모에서만 내구성 오류를 주입한다."""
        pathname = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if (stage == "marker-file" and pathname == case["new_marker"]
                or stage == "ledger-parent" and pathname == case["new_marker"].parent):
            raise OSError(PRIVATE_MARKER)
        return real_fsync(fd)

    def observe(parent):
        """표식 fsync 실패에서는 관측값을 만들지 않는다."""
        observed.append(parent)
        if stage == "live-low-free":
            return 12000000000, 100000000001, 1
        raise OSError(PRIVATE_MARKER)

    def forbid_launch(argv, *, env, cwd):
        """장애 뒤 잘못 기동한 경우 시험을 실패시킨다."""
        launches.append(argv)
        pytest.fail("합성 사전 오류 이후 기동했습니다")

    monkeypatch.setattr(runtime.os, "fsync", failing_fsync)
    monkeypatch.setattr(runtime, "observe_resources", observe)
    monkeypatch.setattr(runtime, "launch_startup", forbid_launch)
    assert call_synthetic_execute(runtime, case) == 1
    assert PRIVATE_MARKER not in "".join(capsys.readouterr())
    assert case["new_marker"].is_file() and not case["diag"].exists()
    assert len(observed) == (1 if stage.startswith("live-") else 0)
    assert not launches
    marker = case["new_marker"].read_bytes()
    assert call_synthetic_execute(runtime, case) == 1
    assert not launches and case["new_marker"].read_bytes() == marker


@pytest.mark.parametrize("mode, primary", [
    ("close-only", "SyntheticCloseError"),
    ("sync-and-close", "SyntheticSyncError"),
    ("result-sync-and-close", "SyntheticSyncError"),
])
def test_public_execute_preserves_record_creation_and_primary_failure(
    execution_runtime, monkeypatch, capsys, mode, primary,
):
    """표식 및 결과 기록에서 정리 오류가 생성 사실이나 먼저 발생한 오류를 덮지 않는다."""
    runtime, case = execution_runtime
    writing_result = mode.startswith("result-")
    record = case["result"] if writing_result else case["new_marker"]
    real_fsync, real_close = os.fsync, os.close
    writes = []
    observations = []
    launches = []
    invalid_closes = []

    class SyntheticSyncError(OSError):
        """합성 파일 동기화 실패를 구별한다."""

    class SyntheticCloseError(OSError):
        """합성 부모 디렉터리 정리 실패를 구별한다."""

    def fsync(fd):
        """테스트 대상 파일에서만 동기화 오류를 주입한다."""
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if path == record:
            writes.append("file-fsync")
            if mode != "close-only":
                raise SyntheticSyncError(PRIVATE_MARKER)
        return real_fsync(fd)

    def close(fd):
        """부모 fd를 실제로 닫고 오류를 주입해 같은 fd의 이중 close도 검출한다."""
        try:
            path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        except FileNotFoundError:
            invalid_closes.append(fd)
            raise
        real_close(fd)
        if path == record.parent and writes == ["file-fsync"]:
            writes.append("parent-close")
            raise SyntheticCloseError(PRIVATE_MARKER)

    def observe(_):
        """표식 기록 실패는 live 관측에 도달하면 안 된다."""
        observations.append(True)
        assert writing_result
        return 12000000000, 100000000001, 20000000000

    def fake_launch(argv, *, env, cwd):
        """결과 기록 시험에서만 구조화된 합성 작업 오류를 반환한다."""
        launches.append(tuple(argv))
        assert writing_result
        return subprocess.CompletedProcess(argv, 1, "", json.dumps(synthetic_child_failure()))

    monkeypatch.setattr(runtime.os, "fsync", fsync)
    monkeypatch.setattr(runtime.os, "close", close)
    monkeypatch.setattr(runtime, "observe_resources", observe)
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert call_synthetic_execute(runtime, case) == 1
    output = capsys.readouterr()
    assert PRIVATE_MARKER not in output.err
    assert writes == ["file-fsync", "parent-close"]
    assert not invalid_closes
    assert case["new_marker"].is_file()
    assert case["result"].exists() is writing_result and not case["diag"].exists()
    assert len(observations) == len(launches) == int(writing_result)
    report = json.loads(output.err)
    assert report["allowed_attempt_consumed"] is True
    assert report["marker_state"] != "unclaimed"
    if writing_result:
        assert report["failure"]["error_type"] == "SpillObservationError"
        assert report["result_write_error_type"] == primary
        persistence_failure = report["result_write_failure"]
    else:
        assert report["failure"]["error_type"] == primary
        persistence_failure = report["failure"]
    assert persistence_failure["close_error_types"] == {"parent": "SyntheticCloseError"}


def test_public_execute_does_not_repair_corrupt_marker(execution_runtime, monkeypatch, capsys):
    """이미 소비 가능한 이름의 손상 표식을 제거하거나 다시 사용하지 않는다."""
    runtime, case = execution_runtime
    case["new_marker"].write_text("synthetic-corrupt-marker", encoding="utf-8")
    launches = []

    def forbid(argv, *, env, cwd):
        """손상 표식을 발견하면 실행으로 넘어가지 않는다."""
        launches.append(argv)
        pytest.fail("손상된 합성 표식인데 기동했습니다")

    monkeypatch.setattr(runtime, "launch_startup", forbid)
    assert call_synthetic_execute(runtime, case) == 1
    assert "synthetic-corrupt-marker" not in "".join(capsys.readouterr())
    assert not launches
    assert case["new_marker"].read_text(encoding="utf-8") == "synthetic-corrupt-marker"
    assert not case["result"].exists() and not case["diag"].exists()


def test_public_execute_claim_race_calls_fake_launcher_at_most_once(execution_runtime, monkeypatch):
    """서로 다른 receipt·run이 같은 allowance 슬롯에서 경쟁한다."""
    runtime, case = execution_runtime
    reissued = synthetic_reissue(case, "concurrent")
    synchronize_claim = Barrier(2, timeout=10)
    lock = Lock()
    original_acquire = runtime.acquire_marker
    calls = []

    def acquire(path, payload, *, parent_fd):
        """두 preflight가 같은 미소진 표식을 확인한 뒤 동시에 경쟁시킨다."""
        if Path(path) == case["new_marker"]:
            synchronize_claim.wait()
        return original_acquire(path, payload, parent_fd=parent_fd)

    def fake_launch(argv, *, env, cwd):
        """승자만 합성 child 실패를 반환하도록 기록한다."""
        with lock:
            calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr="")

    monkeypatch.setattr(runtime, "observe_resources", lambda parent: (12000000000, 100000000001, 20000000000))
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    monkeypatch.setattr(runtime, "acquire_marker", acquire)
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = [workers.submit(call_synthetic_execute, runtime, contender) for contender in (case, reissued)]
        assert [result.result(timeout=15) for result in results] == [1, 1]
    assert len(calls) == 1
    assert read_metadata(case["new_marker"])["allowance_id"] == ALLOWANCE
    results_written = [item["result"] for item in (case, reissued) if item["result"].exists()]
    assert len(results_written) == 1
    assert read_metadata(results_written[0])["allowed_attempt_consumed"] is True
    assert not case["diag"].exists() and not reissued["diag"].exists()


def test_public_execute_does_not_consume_same_allowance_after_reissue(
    execution_runtime, monkeypatch, capsys,
):
    """새 receipt ID와 새 run ID를 제시해도 이미 소비한 고정 표식을 재사용할 수 없다."""
    runtime, case = execution_runtime
    calls = []

    def fake_launch(argv, *, env, cwd):
        """합성 기동 횟수만 기록한다."""
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr="")

    monkeypatch.setattr(runtime, "observe_resources", lambda parent: (12000000000, 100000000001, 20000000000))
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert call_synthetic_execute(runtime, case) == 1
    capsys.readouterr()
    assert len(calls) == 1 and case["new_marker"].is_file()
    original_marker = case["new_marker"].read_bytes()

    reissued = synthetic_reissue(case, "reissued")
    assert call_synthetic_execute(runtime, reissued) == 1
    captured = capsys.readouterr()
    assert json.loads(captured.err)["reason"] == "run_path_already_used"
    assert len(calls) == 1 and case["new_marker"].read_bytes() == original_marker
    assert not reissued["result"].exists() and not reissued["diag"].exists()


@pytest.mark.parametrize("kind", ["wrong-name", "other-ledger", "casefold-name"])
def test_public_execute_refuses_reissued_alternate_marker_before_claim(
    execution_runtime, monkeypatch, capsys, kind,
):
    """receipt 재발급이 독립 신뢰 ledger나 allowance의 결정 슬롯을 변경하지 못한다."""
    runtime, case = execution_runtime
    if kind == "other-ledger":
        other_root = case["trusted_ledger"].with_name("synthetic-untrusted-ledger")
        other_root.mkdir()
        marker = other_root / case["new_marker"].name
    elif kind == "casefold-name":
        folded = sha256(ALLOWANCE.casefold().encode("utf-8")).hexdigest()
        marker = case["trusted_ledger"] / f"allowance-{folded}.json"
    else:
        marker = case["trusted_ledger"] / "synthetic-another-name.json"
    reissued = synthetic_reissue(case, "alternate", marker=marker)

    def forbid(*args, **kwargs):
        """표식 경로 거부 전에 live 관측이나 기동이 있으면 실패시킨다."""
        pytest.fail("대체 표식으로 관측 또는 기동했습니다")

    monkeypatch.setattr(runtime, "observe_resources", forbid)
    monkeypatch.setattr(runtime, "launch_startup", forbid)
    assert call_synthetic_execute(runtime, reissued) == 1
    failure = json.loads(capsys.readouterr().err)
    assert failure["phase"] == "preflight"
    assert failure["reason"] == "allowance_marker_path_mismatch"
    assert_no_mutation(case)
    assert_no_mutation(reissued)


def test_public_execute_refuses_bad_prior_file_before_claim(execution_runtime, monkeypatch, capsys):
    """--execute도 5M 바이트 검증을 건너뛰거나 미관측 자원으로 기동하지 못한다."""
    runtime, case = execution_runtime
    calls = []

    def forbid(*args, **kwargs):
        """preflight 거부에서 live 관측이나 기동이 있으면 실패한다."""
        calls.append(True)
        pytest.fail("5M pin 실패 뒤 관측 또는 기동을 요청했습니다")

    monkeypatch.setattr(runtime, "observe_resources", forbid)
    monkeypatch.setattr(runtime, "launch_startup", forbid)
    with case["previous"].open("a", encoding="utf-8") as stream:
        stream.write("\n")
    assert call_synthetic_execute(runtime, case) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err)["reason"] == "previous_success_hash_mismatch"
    assert_no_mutation(case, calls)


@pytest.mark.parametrize(("fault", "reason"), [
    ("review", "review_hash_mismatch"), ("alf_evidence", "alf_hash_mismatch"),
    ("startup", "deployment_hash_mismatch"), ("entrypoint", "deployment_coverage_mismatch"),
    ("plan-allowance", "allowance_id_mismatch"),
])
def test_public_execute_requires_bound_artifacts_before_claim(execution_runtime, monkeypatch, capsys, fault, reason):
    """신뢰 ledger가 있어도 증거·진입점·배포·allowance pin을 생략할 수 없다."""
    runtime, case = execution_runtime
    if fault in {"review", "alf_evidence"}:
        with case[fault].open("a", encoding="utf-8") as evidence_file:
            evidence_file.write(PRIVATE_MARKER)
    elif fault == "startup":
        path = case["deployment"] / "scripts/resource_calibration_start.py"
        path.write_bytes(path.read_bytes() + b"\n# synthetic byte change\n")
    elif fault == "entrypoint":
        receipt = read_metadata(case["receipt"])
        receipt["deployment"]["entrypoint"] = "scripts/resource_calibration_start.py"
        write_metadata(case["receipt"], receipt)
        write_metadata(case["receipt_config"], {
            "receipt_path": str(case["receipt"]), "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
        })
    else:
        plan = read_metadata(case["plan"])
        plan["allowance_id"] = "synthetic-other-allowance"
        replace_plan_and_repins(case, plan)

    def forbidden(*args, **kwargs):
        """검증 오류 뒤 관측이나 런처가 실행되면 실패한다."""
        pytest.fail("합성 승인 검증 오류 뒤 관측 또는 기동했습니다")

    monkeypatch.setattr(runtime, "observe_resources", forbidden)
    monkeypatch.setattr(runtime, "launch_startup", forbidden)
    assert call_synthetic_execute(runtime, case) == 1
    captured = capsys.readouterr()
    assert captured.out == "" and PRIVATE_MARKER not in captured.err
    result = json.loads(captured.err)
    assert (result["phase"], result["reason"]) == ("preflight", reason)
    assert_no_mutation(case)


def test_public_execute_requires_bootstrap_external_to_the_receipt(
    unconfigured_execution_runtime, monkeypatch, capsys,
):
    """receipt의 marker가 정확해 보여도 배포의 신뢰 ledger가 없으면 실행하지 않는다."""
    runtime, case = unconfigured_execution_runtime
    calls = []

    def forbidden(*args, **kwargs):
        """신뢰 기준이 없는 상태에서는 관측·기동을 요청할 수 없다."""
        calls.append(True)
        pytest.fail("신뢰 root 없이 기동을 요청했습니다")

    monkeypatch.setattr(runtime, "observe_resources", forbidden)
    monkeypatch.setattr(runtime, "launch_startup", forbidden)
    # receipt와 일치해 보여도 환경 변수는 설치 부트스트랩을 대체할 수 없다.
    monkeypatch.setenv("TRUSTED_LEDGER_ROOT", str(case["trusted_ledger"]))
    home = case["source"].parent / "synthetic-home"
    state = case["source"].parent / "synthetic-state"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(state))
    assert call_synthetic_execute(runtime, case) == 1
    failure = json.loads(capsys.readouterr().err)
    assert (failure["phase"], failure["reason"]) == ("preflight", "deployment_coverage_mismatch")
    assert_no_mutation(case, calls)
    assert not home.exists() and not state.exists()


@pytest.mark.parametrize(("kind", "error_type"), [
    ("missing", "FileNotFoundError"), ("file", "NotADirectoryError"),
    ("symlink", "NotADirectoryError"), ("clone", "ValueError"), ("cleanup", "ValueError"),
])
def test_public_execute_refuses_invalid_installed_root(execution_runtime, monkeypatch, capsys, kind, error_type):
    """핀을 통과해도 실제 v4 root가 소실·별칭·배포 내부·정리 대상이면 거부한다."""
    runtime, case = execution_runtime
    ledger = case["trusted_ledger"]
    if kind in ("missing", "file", "symlink"):
        saved = ledger.with_name("synthetic-saved-ledger")
        prepare = runtime.prepare_run

        def prepare_then_change_root(config_path):
            """실제 preflight 뒤 합성 root를 바꿔 v4 읽기 경계에서 거부를 검산한다."""
            checked = prepare(config_path)
            ledger.rename(saved)
            if kind == "file":
                ledger.write_bytes(b"synthetic non-directory ledger")
            elif kind == "symlink":
                ledger.symlink_to(saved, target_is_directory=True)
            return checked

        monkeypatch.setattr(runtime, "prepare_run", prepare_then_change_root)
    else:
        trust_path = case["deployment"] / "deploy/calibration-trust.json"
        trust = read_metadata(trust_path)
        decision_path = Path(trust["path_decision_path"])
        decision = read_metadata(decision_path)
        if kind == "clone":
            clone_root = case["deployment"] / "synthetic-clone-ledger"
            clone_root.mkdir(mode=0o700)
            decision["root_path"] = str(clone_root)
        else:
            decision["temp_roots"] = [str(ledger)]
        trust["path_decision_sha256"] = file_reference(write_metadata(decision_path, decision))["sha256"]
        receipt = read_metadata(case["receipt"])
        receipt["deployment"]["files_sha256"]["deploy/calibration-trust.json"] = file_reference(
            write_metadata(trust_path, trust)
        )["sha256"]
        write_metadata(case["receipt"], receipt)
        write_metadata(case["receipt_config"], {
            "receipt_path": str(case["receipt"]), "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
        })

    def forbidden(*args, **kwargs):
        """잘못된 신뢰 root를 자동 복구하거나 기동에 사용하지 않는다."""
        pytest.fail("안전하지 않은 신뢰 root에서 관측 또는 기동했습니다")

    monkeypatch.setattr(runtime, "observe_resources", forbidden)
    monkeypatch.setattr(runtime, "launch_startup", forbidden)
    assert call_synthetic_execute(runtime, case) == 1
    failure = json.loads(capsys.readouterr().err)
    assert (failure["phase"], failure["reason"], failure["error_type"]) == (
        "preflight", "controller_preflight_failed", error_type,
    )
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    if kind == "missing":
        assert not ledger.exists() and (saved / "bootstrap-record.json").exists()
    elif kind == "file":
        assert ledger.read_bytes() == b"synthetic non-directory ledger"
    elif kind == "symlink":
        assert ledger.is_symlink()
    elif kind == "clone":
        assert not list(clone_root.iterdir())
    if kind != "file":
        assert_no_mutation(case)
    else:
        assert not case["result"].exists() and not case["diag"].exists()


def test_config_cannot_override_installed_ledger(controller, bound_receipt_format_fixture, tmp_path):
    """정상 두 pin에 root override를 추가해도 그 값을 신뢰 공급점으로 쓰지 않는다."""
    case = bound_receipt_format_fixture
    config = read_metadata(case["receipt_config"])
    config["trusted_ledger_root"] = str(case["trusted_ledger"])
    write_metadata(case["receipt_config"], config)
    completed = run_receipt_check(case, tmp_path)
    assert safe_cli_error(completed)["reason"] == "configuration_schema_mismatch"
    assert_no_mutation(case)


@pytest.mark.parametrize("mode", ["sample", "result-write-conflict", "deployment-recheck", "launcher-raises"])
def test_private_attempt_preserves_order_and_result_after_synthetic_claim(execution_runtime, monkeypatch, mode):
    """승인 의미 경계를 제외하고, claim 이후 처리와 기록만 검증한다."""
    runtime, case = execution_runtime
    checked = runtime.prepare_run(case["receipt_config"])
    real_fsync = os.fsync
    events = []
    conflict = {"synthetic_existing_result": True}

    def fsync(fd):
        """표식 파일과 기존 ledger의 fsync 순서를 추적한다."""
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        real_fsync(fd)
        if path == case["new_marker"]:
            events.append("marker-file")
        elif path == case["new_marker"].parent:
            events.append("ledger-parent")
            if mode == "deployment-recheck":
                startup = case["deployment"] / "scripts/resource_calibration_start.py"
                startup.write_bytes(startup.read_bytes() + b"\n# synthetic change after claim\n")

    def observe(anchor):
        """내구성 이후에만 합성 시작 메모리와 출력 FS를 관측한다."""
        assert events == ["marker-file", "ledger-parent"]
        assert Path(anchor) == case["diag"].parent
        events.append("live-resources")
        return 10000000001, 100000000001, 20000000000

    def fake_launch(argv, *, env, cwd):
        """실제 child를 생성하지 않고 승인 경로의 인자와 결과 쓰기 충돌만 시험한다."""
        assert events == ["marker-file", "ledger-parent", "live-resources"]
        assert Path(cwd) == case["deployment"] and "PYTHONOPTIMIZE" not in env
        events.append("fake-launch")
        if mode == "result-write-conflict":
            write_metadata(case["result"], conflict)
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr=json.dumps(synthetic_child_failure()))
        if mode == "launcher-raises":
            raise PermissionError(PRIVATE_MARKER)
        measured = approved_measurement(argv[argv.index("--expected-runner-root"):], rss=6000000001)
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(measured), stderr="")

    monkeypatch.setattr(runtime.os, "fsync", fsync)
    monkeypatch.setattr(runtime, "observe_resources", observe)
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    result = runtime._consume_authorized_attempt(checked)
    assert result["allowed_attempt_consumed"] is True and result["automatic_retry"] is False
    assert not case["diag"].exists()
    assert PRIVATE_MARKER not in json.dumps(result)
    if mode == "sample":
        assert result["sample_status"] == "passed_diagnostic_sample"
        assert result["operating_candidate"] is False
        assert result["peak_rss_ratio"] == "6000000001/10000000001"
        assert read_metadata(case["result"]) == result
    elif mode == "result-write-conflict":
        assert result["failure"]["error_type"] == "SpillObservationError"
        assert result["failure"]["observer_diagnostic"]["sample"]["free_bytes"] == 0
        assert result["result_write_error_type"] == "FileExistsError"
        assert read_metadata(case["result"]) == conflict
    elif mode == "deployment-recheck":
        assert events == ["marker-file", "ledger-parent"]
        assert result["failure"]["phase"] == "deployment_recheck"
        assert result["failure"]["reason"] == "deployment_hash_mismatch"
        assert read_metadata(case["result"]) == result
    else:
        assert result["sample_status"] is None and result["process_state"] == "launch_unknown"
        assert result["failure"] == {
            "error_type": "PermissionError", "phase": "launch", "reason": "controller_attempt_failed",
        }
        assert read_metadata(case["result"]) == result

    marker_bytes = case["new_marker"].read_bytes()
    with pytest.raises(ValueError) as repeated:
        runtime._consume_authorized_attempt(checked)
    assert repeated.value.reason == (
        "deployment_hash_mismatch" if mode == "deployment-recheck" else "run_path_already_used"
    )
    assert case["new_marker"].read_bytes() == marker_bytes
    assert events.count("fake-launch") == (0 if mode == "deployment-recheck" else 1)


@pytest.mark.parametrize(
    "stage", ["marker-file", "ledger-parent", "ledger-missing", "live-unmeasured", "live-low-free"],
)
def test_private_attempt_fails_closed_without_repairing_marker_or_ledger(execution_runtime, monkeypatch, stage):
    """내구성 장애·ledger 소실·미관측 자원이 기동이나 자동 복구로 이어지지 않게 한다."""
    runtime, case = execution_runtime
    checked = runtime.prepare_run(case["receipt_config"])
    real_fsync = os.fsync
    launches = []
    reads = []
    if stage == "ledger-missing":
        case["trusted_ledger"].rename(case["trusted_ledger"].with_name("synthetic-saved-ledger"))

    def fsync(fd):
        """시험 전용 표식 또는 부모에서 하나의 OSError만 발생시킨다."""
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if (stage == "marker-file" and path == case["new_marker"]
                or stage == "ledger-parent" and path == case["new_marker"].parent):
            raise OSError(PRIVATE_MARKER)
        return real_fsync(fd)

    def observe(anchor):
        """표식 처리에 성공했을 때만 미관측 가용량을 나타낸다."""
        reads.append(anchor)
        return 12000000000, 100000000001, 1 if stage == "live-low-free" else None

    def forbid_launch(argv, *, env, cwd):
        """사전 조건 실패가 기동에 닿으면 합성 시험을 중단한다."""
        launches.append(argv)
        pytest.fail("합성 내구성 또는 관측 실패 뒤 기동했습니다")

    monkeypatch.setattr(runtime.os, "fsync", fsync)
    monkeypatch.setattr(runtime, "observe_resources", observe)
    monkeypatch.setattr(runtime, "launch_startup", forbid_launch)
    if stage == "ledger-missing":
        with pytest.raises(FileNotFoundError):
            runtime._consume_authorized_attempt(checked)
        assert not case["trusted_ledger"].exists()
        assert not launches and not reads
        assert_no_mutation(case)
        return

    result = runtime._consume_authorized_attempt(checked)
    assert launches == [] and result["process_state"] == "not_started"
    assert result["sample_status"] is None and result["automatic_retry"] is False
    assert PRIVATE_MARKER not in json.dumps(result)
    assert not case["diag"].exists()
    assert result["allowed_attempt_consumed"] is True and case["new_marker"].is_file()
    assert len(reads) == (1 if stage.startswith("live-") else 0)
    assert result["failure"]["phase"] == ("live_resources" if stage.startswith("live-") else "claim")
    if stage == "live-low-free":
        assert result["failure"]["reason"] == "data_free_below_minimum"
        assert result["output_fs_free_bytes_before_launch"] == 1
    else:
        assert "output_fs_free_bytes_before_launch" not in result


def test_private_attempt_contention_has_one_synthetic_launcher(execution_runtime, monkeypatch):
    """같은 검증 객체로 경쟁해도 private O_EXCL 승자만 가짜 런처를 호출한다."""
    runtime, case = execution_runtime
    checked = runtime.prepare_run(case["receipt_config"])
    synchronized = Barrier(2, timeout=5)
    calls = []
    acquire_marker = runtime.acquire_marker

    def acquire(path, payload, *, parent_fd):
        """두 합성 요청을 검증 FD의 실제 O_EXCL 호출 직전에 맞춘다."""
        synchronized.wait()
        return acquire_marker(path, payload, parent_fd=parent_fd)

    def run_once():
        """같은 검증 스냅샷으로 합성 시도를 시작한다."""
        return runtime._consume_authorized_attempt(checked)

    monkeypatch.setattr(runtime, "acquire_marker", acquire)

    def fake_launch(argv, *, env, cwd):
        """실제 프로세스 없이 승자의 자식 종료만 기록한다."""
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr="")

    monkeypatch.setattr(runtime, "observe_resources", lambda anchor: (12000000000, 100000000001, 20000000000))
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    with ThreadPoolExecutor(max_workers=2) as workers:
        pending = [workers.submit(run_once) for _ in range(2)]
        outcomes = [future.result(timeout=10) for future in pending]
    assert len(calls) == 1
    assert sorted(result["allowed_attempt_consumed"] for result in outcomes) == [False, True]
    assert {result["failure"]["reason"] for result in outcomes} == {
        "allowance_marker_already_used", "child_failed_without_report",
    }
    assert read_metadata(case["new_marker"])["allowance_id"] == ALLOWANCE
    assert not case["diag"].exists()


@pytest.mark.parametrize("relative", [
    "scripts/resource_calibration_ledger.py",
    "scripts/resource_calibration_ledger_loader.py",
])
def test_a5_deployment_requires_ledger_source_coverage(bound_receipt_format_fixture, tmp_path, relative):
    """실제 모듈 파일이 있어도 배포 영수증의 필수 집합에서 빠지면 거부한다."""
    case = bound_receipt_format_fixture
    receipt = read_metadata(case["receipt"])
    del receipt["deployment"]["files_sha256"][relative]
    assert (case["deployment"] / relative).is_file()
    write_metadata(case["receipt"], receipt)
    write_metadata(case["receipt_config"], {
        "receipt_path": str(case["receipt"]), "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
    })
    completed = run_receipt_check(case, tmp_path)
    assert safe_cli_error(completed)["reason"] == "deployment_coverage_mismatch"
    assert_no_mutation(case)


def test_a5_claim_preserves_duplicate_failure_if_verified_root_close_also_fails(execution_runtime, monkeypatch, capsys):
    """claim 전 root FD 복제 실패를 이후 v4 FD 정리 오류가 덮지 못한다."""
    runtime, case = execution_runtime
    root_info = case["trusted_ledger"].stat()
    real_dup, real_close = os.dup, os.close
    original_fd = None
    closed = []

    def dup(fd):
        """검증한 ledger의 duplicate만 생성 전 실패시킨다."""
        nonlocal original_fd
        info = os.fstat(fd)
        if (info.st_dev, info.st_ino) == (root_info.st_dev, root_info.st_ino):
            original_fd = fd
            raise InterruptedError(PRIVATE_MARKER)
        return real_dup(fd)

    def close(fd):
        """원래 검증 FD는 실제로 한 번 닫고 후속 실패를 보고한다."""
        real_close(fd)
        if fd == original_fd:
            closed.append(fd)
            raise PermissionError(PRIVATE_MARKER)

    monkeypatch.setattr(os, "dup", dup)
    monkeypatch.setattr(os, "close", close)
    assert call_synthetic_execute(runtime, case) == 1
    output = capsys.readouterr()
    assert not output.out and PRIVATE_MARKER not in output.err
    report = json.loads(output.err)
    assert report["failure"]["error_type"] == "InterruptedError"
    assert report["failure"]["ledger_cleanup_error_type"] == "PermissionError"
    assert report["allowed_attempt_consumed"] is False and report["marker_state"] == "unclaimed"
    assert closed == [original_fd]
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert_no_mutation(case)


def test_a5_declared_checkout_with_symlink_ancestor_is_rejected(execution_runtime, capsys):
    """같은 배포 inode로 해석되는 별칭이어도 선언 경로는 성분별로 거부한다."""
    runtime, case = execution_runtime
    code = case["deployment"]
    alias = code.with_name("synthetic-ancestor-alias")
    alias.symlink_to(code.parent, target_is_directory=True)
    declared = alias / code.name
    assert declared.resolve() == code
    receipt = read_metadata(case["receipt"])
    receipt["deployment"]["code_root"] = str(declared)
    write_metadata(case["receipt"], receipt)
    write_metadata(case["receipt_config"], {
        "receipt_path": str(case["receipt"]), "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
    })
    assert call_synthetic_execute(runtime, case) == 1
    assert json.loads(capsys.readouterr().err)["reason"] == "deployment_origin_mismatch"
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert_no_mutation(case)


@pytest.mark.parametrize("name", ["resource_calibration_ledger", "resource_calibration_ledger_loader"])
def test_a5_changed_ledger_source_is_refused_before_import(execution_runtime, capsys, name):
    """receipt가 고정한 코드에 어긋나는 common·loader 원본은 로드하지 않는다."""
    runtime, case = execution_runtime
    path = case["deployment"] / "scripts" / f"{name}.py"
    path.write_bytes(path.read_bytes() + b"\nraise AssertionError('synthetic stale ledger code')\n")
    assert call_synthetic_execute(runtime, case) == 1
    assert json.loads(capsys.readouterr().err)["reason"] == "deployment_hash_mismatch"
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert_no_mutation(case)


def test_a5_public_claim_uses_verified_fd(execution_runtime, monkeypatch, capsys):
    """실제 배포 바이트를 사용하고 검증한 inode에만 claim한다."""
    runtime, case = execution_runtime
    observed = []
    real_verify, real_open = runtime.verify_allowance_slot, os.open

    def verify(checked, trusted):
        """실제 슬롯 검증 때 열려 있는 검증 FD와 inode를 기록한다."""
        result = real_verify(checked, trusted)
        info = os.fstat(trusted.root_fd)
        observed.append((trusted.root_fd, info.st_dev, info.st_ino))
        return result

    def open_file(path, flags, *args, **kwargs):
        """claim의 실제 FD가 v4 검증에서 잡은 inode를 가리키는지 대조한다."""
        if path == case["new_marker"].name and flags & os.O_EXCL:
            fd, dev, ino = observed[0]
            original, claim = os.fstat(fd), os.fstat(kwargs["dir_fd"])
            assert (original.st_dev, original.st_ino) == (claim.st_dev, claim.st_ino) == (dev, ino)
            observed.append("claim")
        return real_open(path, flags, *args, **kwargs)

    def fake_launch(argv, *, env, cwd):
        """실제 claim 이후 합성 workload의 종료만 반환한다."""
        assert observed[1:] == ["claim"]
        assert read_metadata(case["new_marker"])["status"] == "claimed"
        return subprocess.CompletedProcess(argv, 1, "", "")

    monkeypatch.setattr(runtime, "verify_allowance_slot", verify)
    monkeypatch.setattr(os, "open", open_file)
    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert call_synthetic_execute(runtime, case) == 1
    report = json.loads(capsys.readouterr().err)
    assert report["failure"]["reason"] == "child_failed_without_report"
    assert report["marker_state"] == "durable" and read_metadata(case["result"]) == report
    assert runtime._PROJECT_TRUSTED_CONTEXT is None


def test_a5_public_claim_rejects_observed_root_replacement_after_slot_validation(
    execution_runtime, monkeypatch, capsys,
):
    """검증한 root 이름이 바뀌면 원래 inode와 대체 inode 모두에 claim하지 않는다."""
    runtime, case = execution_runtime
    root = case["trusted_ledger"]
    saved = root.with_name("synthetic-held-ledger")
    real_verify = runtime.verify_allowance_slot

    def verify(checked, trusted):
        """실제 검증의 결과는 보존하고 claim 이전에 합성 이름 교체만 주입한다."""
        result = real_verify(checked, trusted)
        root.rename(saved)
        root.mkdir(mode=0o700)
        assert os.fstat(trusted.root_fd).st_ino == saved.stat().st_ino
        return result

    monkeypatch.setattr(runtime, "verify_allowance_slot", verify)
    assert call_synthetic_execute(runtime, case) == 1
    assert json.loads(capsys.readouterr().err)["reason"] == "ledger_root_identity_mismatch"
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert {path.name for path in saved.iterdir()} == {"bootstrap-record.json"}
    assert not list(root.iterdir())
    assert_no_mutation(case)

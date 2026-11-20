"""A5r3 공개 실행과 M1 배포 helper pin·로드 identity의 독립 합성 계약 시험."""

import builtins
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import CodeType, ModuleType, SimpleNamespace

import pytest

from test_resource_calibration_once import (
    approved_measurement,
    assert_no_mutation,
    call_synthetic_execute,
    configured,
    evidence,
    file_reference,
    read_metadata,
    receipt_format_fixture,
    synthetic_reissue,
    unconfigured_execution_runtime,
    write_metadata,
)


BASE = Path(__file__).resolve().parents[1]
TRUST_FILE = "deploy/calibration-trust.json"
COMMON_FILE = "scripts/resource_calibration_ledger.py"
LOADER_FILE = "scripts/resource_calibration_ledger_loader.py"
RUNTIME_HELPERS = (COMMON_FILE, LOADER_FILE)


def _test_module(path, raw, oracle_common=None):
    """BASE oracle 또는 고장 주입 모듈을 정식 import cache 밖에서 실행한다."""
    instance = ModuleType(f"scripts.{path.stem}")
    instance.__file__ = str(path)

    def import_oracle(name, globals=None, locals=None, fromlist=(), level=0):
        """oracle 로더가 BASE common만 참조하도록 시험 내부에서 연결한다."""
        if name == "scripts" and fromlist == ("resource_calibration_ledger",) and level == 0:
            assert oracle_common is not None
            return SimpleNamespace(resource_calibration_ledger=oracle_common)
        return builtins.__import__(name, globals, locals, fromlist, level)

    instance.__dict__["__builtins__"] = {**vars(builtins), "__import__": import_oracle}
    exec(compile(raw, str(path), "exec", dont_inherit=True, optimize=0), vars(instance))
    return instance


common = _test_module(BASE / COMMON_FILE, (BASE / COMMON_FILE).read_bytes())
oracle_loader = _test_module(BASE / LOADER_FILE, (BASE / LOADER_FILE).read_bytes(), common)


def _write_ledger_document(path, document):
    """생산 발급 API 없이 합성 파일의 원본 JSON과 SHA를 만든다."""
    raw = (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    path.write_bytes(raw)
    path.chmod(0o600)
    return sha256(raw).hexdigest()


def _write_v4_files(decision, *, mismatched=None):
    """독립 path-decision과 대조할 v4 사슬을 합성하고 각 바이트 pin을 다시 계산한다."""
    root = Path(decision["root_path"])
    config = Path(decision["config_path"])
    activation = Path(decision["activation_path"])
    locator = Path(decision["locator_path"])
    decision_id = decision["decision_id"]

    def peer_id(kind):
        """지정한 메타데이터 ID 하나만 다르게 하고 다른 결속 값은 그대로 둔다."""
        return "synthetic-other-decision" if mismatched == kind else decision_id

    record_hash = _write_ledger_document(root / "bootstrap-record.json", {
        "schema": "elp-calibration-ledger-bootstrap/v1",
        "root": str(root), "config_path": str(config), "uid": os.getuid(),
        "created_at_utc": "2026-11-20T00:00:00Z", "path_decision_id": peer_id("record"),
        "tool": {"path": "synthetic-tool.py", "sha256": "a" * 64, "git_commit": "b" * 40},
    })
    config_hash = _write_ledger_document(config, {
        "schema": "elp-calibration-ledger-config/v1", "root": str(root),
        "bootstrap_record_sha256": record_hash, "path_decision_id": peer_id("config"),
    })
    info = root.stat()
    activation_hash = _write_ledger_document(activation, {
        "schema": "elp-calibration-ledger-activation/v1", "decision_id": "synthetic-activation",
        "path_decision_id": peer_id("activation"), "config_path": str(config),
        "config_sha256": config_hash, "record_sha256": record_hash, "root_path": str(root),
        "root_dev": info.st_dev, "root_ino": info.st_ino, "verified_at_utc": "2026-11-20T00:01:00Z",
    })
    _write_ledger_document(locator, {
        "schema": "elp-calibration-ledger-locator/v1",
        "activation_path": str(activation), "activation_sha256": activation_hash,
    })


def _pin_synthetic_receipt(case, receipt):
    """합성 발급 자료를 기록한 뒤 별도 config에 기대 receipt SHA를 고정한다."""
    write_metadata(case["receipt"], receipt)
    write_metadata(case["receipt_config"], {
        "receipt_path": str(case["receipt"]),
        "expected_receipt_sha256": file_reference(case["receipt"])["sha256"],
    })


@pytest.fixture
def entry_packet(unconfigured_execution_runtime):
    """승인 receipt fixture에 권위 주입 없이 합성 배포 사본과 v4 사슬을 붙인다."""
    runtime, case = unconfigured_execution_runtime
    code = case["deployment"]
    code.chmod(0o700)
    root = case["trusted_ledger"]
    root.chmod(0o700)
    ledger_files = root.with_name("synthetic-ledger-metadata")
    ledger_files.mkdir(mode=0o700)
    decision_path = ledger_files / "path-decision.json"
    decision = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": "synthetic-entry-decision", "decided_at_utc": "2026-11-20T00:00:00Z",
        "root_path": str(root), "config_path": str(ledger_files / "config.json"),
        "locator_path": str(ledger_files / "locator.json"),
        "activation_path": str(ledger_files / "activation.json"),
        "protected_checkout_roots": [str(code)], "protected_lake_roots": [str(case["source"])],
        "hermes_cache_roots": [str(root.parent / "synthetic-cache")],
        "temp_roots": [str(root.parent / "synthetic-temp")],
        "lake_root_source": {"env_file": str(code / ".env"), "anchor_dir": str(code),
                             "raw_value": str(case["source"])},
    }
    decision_digest = _write_ledger_document(decision_path, decision)
    _write_v4_files(decision)
    trust_path = code / TRUST_FILE
    trust_path.parent.mkdir(mode=0o700)
    basis = {"path_decision_path": str(decision_path), "path_decision_sha256": decision_digest,
             "locator_path": decision["locator_path"]}
    trust_digest = _write_ledger_document(trust_path, {"schema": "elp-calibration-trust/v1", **basis})
    trust_path.chmod(0o644)
    receipt = read_metadata(case["receipt"])
    files = receipt["deployment"]["files_sha256"]
    files[TRUST_FILE] = trust_digest
    for relative in RUNTIME_HELPERS:
        original = (BASE / relative).read_bytes()
        target = code / relative
        if not target.exists():
            target.write_bytes(original)
        assert target.read_bytes() == original
        expected_sha = sha256(original).hexdigest()
        assert files.get(relative, expected_sha) == expected_sha
        files[relative] = expected_sha
    _pin_synthetic_receipt(case, receipt)
    return runtime, case, decision, basis


def _v4_context(case, decision):
    """PR27의 독립 읽기 전용 v4 검증에 필요한 결정값만 전달한다."""
    return {
        "locator_path": decision["locator_path"], "config_path": decision["config_path"],
        "path_decision_id": decision["decision_id"], "code_root": str(case["deployment"]),
        "protected_sets": {
            name: decision[name] for name in ("protected_checkout_roots", "protected_lake_roots",
                                              "hermes_cache_roots", "temp_roots")
        },
    }


def _assert_observed_origin(runtime, case):
    """실행 Python과 실제 로드된 controller와 독립 BASE oracle의 출처를 확인한다."""
    origin = case["deployment"] / "scripts/resource_calibration_once.py"
    assert Path(sys.executable) == BASE / ".venv/bin/python"
    assert Path(sys.prefix) == BASE / ".venv"
    assert Path(runtime.__spec__.origin) == Path(runtime.__file__) == origin
    assert Path(runtime.prepare_run.__code__.co_filename) == origin
    for module in (common, oracle_loader):
        assert Path(module.__file__).parent == BASE / "scripts"
    print("python", sys.executable)
    print("controller origin", runtime.__spec__.origin)
    print("BASE common oracle origin", common.__file__)
    print("BASE loader oracle origin", oracle_loader.__file__)


def test_pr27_preflight_accepts_the_complete_synthetic_packet(entry_packet):
    """공개 실행을 시험하기 전에 코드·receipt·v4 fixture의 정상성을 확인한다."""
    runtime, case, decision, basis = entry_packet
    _assert_observed_origin(runtime, case)
    checked = runtime.prepare_run(str(case["receipt_config"]))
    assert checked.receipt_sha256 == read_metadata(case["receipt_config"])["expected_receipt_sha256"]
    assert checked.receipt_sha256 == file_reference(case["receipt"])["sha256"]
    assert checked.code_root == case["deployment"]
    assert checked.receipt["deployment"]["files_sha256"][TRUST_FILE] == file_reference(
        case["deployment"] / TRUST_FILE
    )["sha256"]
    assert checked.marker_path == case["new_marker"]
    for relative in RUNTIME_HELPERS:
        assert checked.receipt["deployment"]["files_sha256"][relative] == file_reference(
            checked.code_root / relative
        )["sha256"]
    assert oracle_loader.load_execution_context(str(checked.code_root), checked.receipt["deployment"], basis)[
        "path_decision"
    ] == decision
    with common.verify_activated_ledger(_v4_context(case, decision)) as verified:
        info = os.fstat(verified["root_fd"])
        assert (info.st_dev, info.st_ino) == (case["trusted_ledger"].stat().st_dev, case["trusted_ledger"].stat().st_ino)
        assert verified["path_decision_id"] == decision["decision_id"]
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert_no_mutation(case)


def _refused_execute(runtime, case, capsys):
    """공개 실행 실패가 안전 JSON만 반환하고 합성 출력을 쓰지 않는지 확인한다."""
    assert call_synthetic_execute(runtime, case) == 1
    captured = capsys.readouterr()
    assert not captured.out
    assert "Traceback" not in captured.err
    report = json.loads(captured.err)
    assert_no_mutation(case)
    return report


@pytest.mark.parametrize(("fault", "reason"), [
    ("receipt_pin", "receipt_hash_mismatch"),
    ("trust_bytes", "deployment_hash_mismatch"),
    ("loaded_code", "controller_loaded_code_mismatch"),
    ("origin", "deployment_origin_mismatch"),
])
def test_pr27_execute_rejects_invalid_pinned_bytes_or_code_origin(entry_packet, capsys, fault, reason):
    """기존 공개 경계의 receipt pin, 사본 바이트, 로드 코드와 출처 검사를 확인한다."""
    runtime, case, _, _ = entry_packet
    receipt = read_metadata(case["receipt"])
    config_before = case["receipt_config"].read_bytes()
    if fault == "receipt_pin":
        case["receipt"].write_bytes(case["receipt"].read_bytes() + b" ")
    elif fault == "trust_bytes":
        path = case["deployment"] / TRUST_FILE
        path.write_bytes(path.read_bytes() + b" ")
    elif fault == "loaded_code":
        relative = "scripts/resource_calibration_once.py"
        path = case["deployment"] / relative
        path.write_bytes(path.read_bytes() + b"\nSYNTHETIC_OTHER_LOADED_CODE = True\n")
        receipt["deployment"]["files_sha256"][relative] = file_reference(path)["sha256"]
        _pin_synthetic_receipt(case, receipt)
    else:
        alternate = case["deployment"].with_name("synthetic-other-checkout")
        shutil.copytree(case["deployment"], alternate)
        receipt["deployment"]["code_root"] = str(alternate)
        _pin_synthetic_receipt(case, receipt)

    if fault in {"receipt_pin", "trust_bytes"}:
        assert case["receipt_config"].read_bytes() == config_before
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    report = _refused_execute(runtime, case, capsys)
    assert report["reason"] == reason
    assert runtime._PROJECT_TRUSTED_CONTEXT is None


def test_pr27_controller_refuses_the_approved_operator_only_basis_options(entry_packet, capsys):
    """운영자 도구에 승인된 두 옵션이 controller에 전달되면 인자 검사에서 거부한다."""
    runtime, case, _, _ = entry_packet
    path = case["receipt"].with_name("synthetic-private-basis.json")
    argv = ["--config", str(case["receipt_config"]), "--execute",
            "--basis-attestation", str(path), "--basis-attestation-sha256", "a" * 64]
    assert runtime.main(argv) == 1
    captured = capsys.readouterr()
    assert not captured.out
    assert str(path) not in captured.err
    assert json.loads(captured.err)["reason"] == "invalid_arguments"
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert_no_mutation(case)


@contextmanager
def _observe_public_execute(runtime, deployment=None):
    """함수를 대체하지 않고 실제 검증 진입 시의 context와 메타데이터 읽기를 관측한다."""
    observed = {"deployment_contexts": [], "verified_deployments": [], "slot_contexts": [], "v4_reads": []}
    previous_profile = sys.getprofile()
    helper_paths = {str(deployment / path): path for path in RUNTIME_HELPERS} if deployment else {}
    if helper_paths:
        observed["helper_modules"] = {}
        observed["helper_entries"] = {}
    checkpoints = {
        runtime.verify_deployment.__code__: "deployment_contexts",
        runtime.verify_allowance_slot.__code__: "slot_contexts",
    }

    def observe(frame, event, arg):
        """기존 함수를 통과하는 호출과 그 호출 전역의 실제 context만 기록한다."""
        if previous_profile is not None:
            previous_profile(frame, event, arg)
        if event == "return" and frame.f_code is runtime.verify_deployment.__code__ and arg is not None:
            observed["verified_deployments"].append(arg)
        if event != "call":
            return
        helper = helper_paths.get(frame.f_code.co_filename)
        if helper is not None:
            if frame.f_code.co_name == "<module>":
                observed["helper_modules"][helper] = (frame.f_code, frame.f_globals)
            elif frame.f_code.co_name in {"load_execution_context", "verify_activated_ledger"}:
                observed["helper_entries"][helper] = (frame.f_code, frame.f_globals)
        checkpoint = checkpoints.get(frame.f_code)
        if checkpoint is not None:
            observed[checkpoint].append(runtime._PROJECT_TRUSTED_CONTEXT)
        elif (frame.f_code.co_name == "_read_document_at"
              and Path(frame.f_code.co_filename).name == "resource_calibration_ledger.py"):
            observed["v4_reads"].append(frame.f_locals["kind"])

    sys.setprofile(observe)
    try:
        yield observed
    finally:
        sys.setprofile(previous_profile)


def _assert_executed_helper_identity(case, observed):
    """실제 실행된 모듈 본문과 진입 코드가 배포 파일의 receipt pin에 결속되는지 확인한다."""
    deployment = case["deployment"]
    files = read_metadata(case["receipt"])["deployment"]["files_sha256"]
    entry_names = {COMMON_FILE: "verify_activated_ledger", LOADER_FILE: "load_execution_context"}
    assert observed["helper_modules"].keys() == observed["helper_entries"].keys() == set(RUNTIME_HELPERS)
    for relative in RUNTIME_HELPERS:
        path = deployment / relative
        raw = path.read_bytes()
        assert sha256(raw).hexdigest() == files[relative]
        expected = compile(raw, str(path), "exec", dont_inherit=True, optimize=0)
        top_code, module_globals = observed["helper_modules"][relative]
        entry_code, entry_globals = observed["helper_entries"][relative]
        expected_entry = next(code for code in expected.co_consts
                              if isinstance(code, CodeType) and code.co_name == entry_names[relative])
        assert top_code == expected and top_code.co_filename == str(path)
        assert entry_code == expected_entry and entry_code.co_filename == str(path)
        assert entry_globals is module_globals and module_globals["__file__"] == str(path)
    common_globals = observed["helper_modules"][COMMON_FILE][1]
    loader_globals = observed["helper_modules"][LOADER_FILE][1]
    assert loader_globals["common"].__dict__ is common_globals
    assert common_globals is not vars(common) and loader_globals is not vars(oracle_loader)
    return [(relative, observed["helper_modules"][relative][0].co_filename, files[relative])
            for relative in RUNTIME_HELPERS]


def _execute_with_synthetic_launcher(runtime, case, monkeypatch, capsys):
    """실제 검증·claim을 거쳐 마지막 workload 실행 접점에만 합성 결과를 공급한다."""
    launches = []

    def fake_launch(argv, *, env, cwd):
        """합성 child의 stdout만 반환하고 이미 기록된 실제 합성 claim을 확인한다."""
        assert cwd == case["deployment"]
        assert read_metadata(case["new_marker"])["status"] == "claimed"
        launches.append(argv)
        options = argv[argv.index("--expected-runner-root"):]
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(approved_measurement(options)), stderr="")

    monkeypatch.setattr(runtime, "launch_startup", fake_launch)
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    with _observe_public_execute(runtime, case["deployment"]) as observed:
        status = call_synthetic_execute(runtime, case)
    captured = capsys.readouterr()
    assert status == 0, captured.err or captured.out
    assert not captured.err
    assert observed["deployment_contexts"] and observed["deployment_contexts"][0] is None
    assert observed["v4_reads"][:4] == ["locator", "activation", "config", "record"]
    assert len(observed["slot_contexts"]) == 1
    assert observed["slot_contexts"][0].trusted_ledger_root == case["trusted_ledger"]
    assert len(launches) == 1
    helpers = _assert_executed_helper_identity(case, observed)
    result = read_metadata(case["result"])
    assert result["marker_state"] == "durable" and result["allowed_attempt_consumed"] is True
    assert read_metadata(case["new_marker"])["receipt_sha256"] == read_metadata(
        case["receipt_config"]
    )["expected_receipt_sha256"]
    return helpers


def test_a5r3_execute_installs_verified_context_before_allowance_claim(entry_packet, monkeypatch, capsys):
    """통합 RED 계약으로 정상 공개 실행의 설치·v4 검증·실제 합성 claim을 요구한다."""
    runtime, case, _, _ = entry_packet
    for relative, origin, digest in _execute_with_synthetic_launcher(runtime, case, monkeypatch, capsys):
        print("runtime helper", relative, origin, digest)


def test_a5r3_execute_requires_trust_file_in_the_receipt_coverage(entry_packet, capsys):
    """통합 RED 계약으로 사본이 디스크에 있어도 receipt 배열에 빠지면 거부한다."""
    runtime, case, _, _ = entry_packet
    receipt = read_metadata(case["receipt"])
    del receipt["deployment"]["files_sha256"][TRUST_FILE]
    _pin_synthetic_receipt(case, receipt)
    assert (case["deployment"] / TRUST_FILE).is_file()
    with _observe_public_execute(runtime) as observed:
        report = _refused_execute(runtime, case, capsys)
    assert not observed["verified_deployments"], report
    assert all(context is None for context in observed["deployment_contexts"])
    assert not observed["v4_reads"] and not observed["slot_contexts"]
    assert runtime._PROJECT_TRUSTED_CONTEXT is None


@pytest.mark.parametrize(("peer", "reason"), [
    ("activation", "ledger_activation_binding_mismatch"),
    ("config", "ledger_config_binding_mismatch"),
    ("record", "ledger_record_binding_mismatch"),
])
def test_a5r3_execute_checks_v4_metadata_decision_id(entry_packet, capsys, peer, reason):
    """통합 RED 계약으로 새 해시가 모두 일치해도 메타데이터의 ID 불일치를 거부한다."""
    runtime, case, decision, _ = entry_packet
    _write_v4_files(decision, mismatched=peer)
    # 공개 진입점의 실패가 앞선 receipt·배포 오류로 바뀌지 않았음을 검산한다.
    assert runtime.prepare_run(str(case["receipt_config"])).code_root == case["deployment"]
    with pytest.raises(ValueError, match=reason):
        with common.verify_activated_ledger(_v4_context(case, decision)):
            pytest.fail("합성 메타데이터 ID 불일치를 수락했습니다")

    with _observe_public_execute(runtime) as observed:
        report = _refused_execute(runtime, case, capsys)
    assert observed["v4_reads"][:1] == ["locator"] and peer in observed["v4_reads"], report
    assert not observed["slot_contexts"]
    assert runtime._PROJECT_TRUSTED_CONTEXT is None


def test_a5r3_rejected_reentry_cannot_reuse_the_installed_context(entry_packet, monkeypatch, capsys):
    """정상 실행 직후 다른 receipt의 pin을 깨고 동일 모듈의 신규 실행을 관측한다."""
    runtime, case, _, _ = entry_packet
    next_allowance = "synthetic-entry-second-allowance"
    second_marker = case["trusted_ledger"] / f"allowance-{sha256(next_allowance.encode()).hexdigest()}.json"
    second = synthetic_reissue(case, "entry-second", marker=second_marker)
    plan = read_metadata(second["plan"])
    plan["allowance_id"] = next_allowance
    write_metadata(second["plan"], plan)
    receipt = read_metadata(second["receipt"])
    receipt["operating_authorization"]["allowance_id"] = next_allowance
    receipt["execution_plan"] = file_reference(second["plan"])
    _pin_synthetic_receipt(second, receipt)
    second_checked = runtime.prepare_run(str(second["receipt_config"]))
    assert second_checked.marker_path == second_marker
    assert second_checked.receipt_sha256 != file_reference(case["receipt"])["sha256"]
    assert_no_mutation(second)

    _execute_with_synthetic_launcher(runtime, case, monkeypatch, capsys)
    original_paths = (case["new_marker"], case["result"])
    preserved = [path.read_bytes() for path in original_paths]
    second["receipt"].write_bytes(second["receipt"].read_bytes() + b" ")

    with _observe_public_execute(runtime) as observed:
        report = _refused_execute(runtime, second, capsys)
    assert report["reason"] == "receipt_hash_mismatch"
    assert not any(observed.values()) and runtime._PROJECT_TRUSTED_CONTEXT is None
    assert [path.read_bytes() for path in original_paths] == preserved


@pytest.mark.parametrize("relative", RUNTIME_HELPERS)
@pytest.mark.parametrize("fault", ["missing_pin", "modified", "modified_repinned", "source_alias", "cached_other", "cached_stale"])
def test_a5r3_rejects_unbound_or_stale_runtime_helper(entry_packet, tmp_path, monkeypatch, capsys, relative, fault):
    """핀 누락·변조·출처 위반·오래된 적재 코드마다 권위 설치와 claim/launch를 거부한다."""
    runtime, case, _, _ = entry_packet
    receipt = read_metadata(case["receipt"])
    files = receipt["deployment"]["files_sha256"]
    helper = case["deployment"] / relative
    original = helper.read_bytes()
    altered = original + b"\nSYNTHETIC_STALE_HELPER = True\n"
    module_name = f"scripts.{helper.stem}"
    cached = None
    if fault == "missing_pin":
        del files[relative]
    elif fault in {"modified", "modified_repinned"}:
        helper.write_bytes(altered)
        if fault == "modified_repinned":
            files[relative] = sha256(altered).hexdigest()
    elif fault == "source_alias":
        target = tmp_path / ("synthetic-alias-" + helper.name)
        helper.rename(target)
        helper.symlink_to(target)
        assert file_reference(helper)["sha256"] == files[relative]
    else:
        if fault == "cached_other":
            alternate = tmp_path / ("synthetic-other-checkout-" + helper.stem) / relative
            alternate.parent.mkdir(parents=True)
            alternate.write_bytes(original)
            cached = _test_module(alternate, original, common)
        else:
            helper.write_bytes(altered)
            cached = _test_module(helper, helper.read_bytes(), common)
            helper.write_bytes(original)
            assert cached.SYNTHETIC_STALE_HELPER is True
        assert sha256(helper.read_bytes()).hexdigest() == files[relative]
        assert module_name not in sys.modules
        monkeypatch.setitem(sys.modules, module_name, cached)
    _pin_synthetic_receipt(case, receipt)

    def forbid_launch(*_args, **_kwargs):
        """누락되거나 검증 불가능한 도움 모듈이면 합성 실행도 금지한다."""
        pytest.fail("검증되지 않은 helper로 workload를 호출했습니다")

    monkeypatch.setattr(runtime, "launch_startup", forbid_launch)
    with _observe_public_execute(runtime, case["deployment"]) as observed:
        report = _refused_execute(runtime, case, capsys)
    reasons = {
        "missing_pin": "deployment_coverage_mismatch",
        "modified": "deployment_hash_mismatch",
        "modified_repinned": "deployment_hash_mismatch",
        "source_alias": "deployment_origin_mismatch",
        "cached_other": "ledger_helper_cached_module",
        "cached_stale": "ledger_helper_cached_module",
    }
    assert (report["phase"], report["reason"]) == ("preflight", reasons[fault])
    assert not observed["slot_contexts"] and not observed["v4_reads"]
    assert not observed["helper_modules"] and not observed["helper_entries"]
    assert all(context is None for context in observed["deployment_contexts"])
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    if cached is not None:
        assert sys.modules[module_name] is cached


def test_a5r3_preflight_reads_each_bound_helper_and_trust_from_its_verified_fd(entry_packet, monkeypatch):
    """필수 helper와 trust의 실제 배포 바이트는 메타데이터를 관측한 같은 FD에서 읽는다."""
    runtime, case, _, _ = entry_packet
    targets = {Path(name).name: name for name in (*RUNTIME_HELPERS, TRUST_FILE)}
    opened, checked_fds, payloads = {}, set(), {}
    real_open, real_close, real_fstat, real_read = os.open, os.close, os.fstat, os.read

    def open_fd(path, flags, *args, **kwargs):
        """실제 상대 leaf 열기를 유지하면서 no-follow와 부모 FD를 확인한다."""
        fd = real_open(path, flags, *args, **kwargs)
        if path in targets:
            assert kwargs.get("dir_fd") is not None and flags & os.O_NOFOLLOW
            opened[fd] = targets[path]
        return fd

    def fstat_fd(fd):
        """같은 leaf FD에 대한 실제 메타데이터 관측을 기록한다."""
        if fd in opened:
            checked_fds.add(fd)
        return real_fstat(fd)

    def read_fd(fd, count):
        """FD를 실제 읽되 사전에 관측한 메타데이터와 결속되어야 한다."""
        block = real_read(fd, count)
        if fd in opened:
            assert fd in checked_fds
            payloads.setdefault(opened[fd], bytearray()).extend(block)
        return block

    def close_fd(fd):
        """동일 숫자로 FD가 재사용되어도 새 파일의 메타데이터를 다시 요구한다."""
        opened.pop(fd, None)
        checked_fds.discard(fd)
        return real_close(fd)

    monkeypatch.setattr(os, "open", open_fd)
    monkeypatch.setattr(os, "fstat", fstat_fd)
    monkeypatch.setattr(os, "read", read_fd)
    monkeypatch.setattr(os, "close", close_fd)
    checked = runtime.prepare_run(str(case["receipt_config"]))
    assert set(payloads) == {*RUNTIME_HELPERS, TRUST_FILE}
    assert not opened
    for name, raw in payloads.items():
        assert sha256(raw).hexdigest() == checked.receipt["deployment"]["files_sha256"][name]
    assert runtime._PROJECT_TRUSTED_CONTEXT is None
    assert_no_mutation(case)

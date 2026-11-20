"""운영자 adapter가 실제 합성 입력과 fd 설치 경계를 보존하는지 검증한다."""

from datetime import datetime, timezone
import errno
from hashlib import sha256
import importlib
import json
import os
import stat
from types import SimpleNamespace

import pytest


def _api(name):
    """미구현 단계에서는 필요한 adapter 진입점의 누락을 assertion으로 표시한다."""
    module_name = "scripts.resource_calibration_ledger_cli"
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as error:
        if error.name != module_name:
            raise
        module = None
    function = getattr(module, name, None)
    assert callable(function), f"A6 adapter API 누락: {name}"
    return function


def _pin(path, document):
    """시험 준비자가 쓴 독립 JSON 바이트와 그 기대 SHA를 만든다."""
    raw = (json.dumps(document, ensure_ascii=False) + "\n").encode()
    path.write_bytes(raw)
    path.chmod(0o600)
    return sha256(raw).hexdigest()


@pytest.fixture
def inputs(tmp_path):
    """합성 checkout, 결정, 사본, 증명 및 대상 namespace를 분리한다."""
    code = tmp_path / "checkout"
    deploy = code / "deploy"
    output = tmp_path / "output"
    independent = tmp_path / "independent"
    for directory in (code, deploy, output, independent):
        directory.mkdir(mode=0o700)
    decision = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": "합성-경로",
        "decided_at_utc": "2026-11-20T00:00:00Z",
        "root_path": str(output / "root"),
        "config_path": str(output / "config.json"),
        "activation_path": str(output / "activation.json"),
        "locator_path": str(output / "locator.json"),
        "protected_checkout_roots": [str(code)],
        "protected_lake_roots": [str(tmp_path / "lake")],
        "hermes_cache_roots": [str(tmp_path / "cache")],
        "temp_roots": [str(tmp_path / "temp")],
        "lake_root_source": {
            "env_file": str(code / ".env"), "anchor_dir": str(code), "raw_value": str(tmp_path / "lake"),
        },
    }
    decision_path = independent / "decision.json"
    project_binding = {
        "path_decision_path": str(decision_path),
        "path_decision_sha256": _pin(decision_path, decision),
        "locator_path": decision["locator_path"],
    }
    trust_path = deploy / "calibration-trust.json"
    basis = {
        "schema": "elp-calibration-project-basis/v1",
        "decision_id": decision["decision_id"],
        "expected_trust_copy_sha256": _pin(trust_path, {"schema": "elp-calibration-trust/v1", **project_binding}),
        **project_binding,
    }
    basis_path = independent / "basis.json"
    return SimpleNamespace(
        code=code, output=output, basis_path=basis_path, decision_path=decision_path, trust_path=trust_path,
        basis_sha=_pin(basis_path, basis), decision=decision,
        tool={"path": "scripts/resource_calibration_ledger_bootstrap_cli.py",
              "sha256": "a" * 64, "git_commit": "b" * 40},
    )


def _bootstrap(inputs, **overrides):
    """launcher 경계에서 전달되는 합성 provenance와 독립 증명으로 진입한다."""
    args = {
        "code_root": str(inputs.code), "basis_path": str(inputs.basis_path),
        "basis_sha256": inputs.basis_sha, "tool": inputs.tool,
    }
    return _api("bootstrap_command")(**(args | overrides))


def test_bootstrap_installs_from_bound_decision_and_system_utc(inputs):
    """B5 설치 결과, 실제 모드와 내용, 시스템 시각 범위를 검증한다."""
    earliest = datetime.now(timezone.utc)
    result = _bootstrap(inputs)
    latest = datetime.now(timezone.utc)
    assert result["status"] == "installed_unverified"
    root = inputs.output / "root"
    record = root / "bootstrap-record.json"
    config = inputs.output / "config.json"
    root_info = root.stat()
    assert (result["root_dev"], result["root_ino"]) == (root_info.st_dev, root_info.st_ino)
    for path, mode in ((root, 0o700), (record, 0o600), (config, 0o600)):
        assert path.stat().st_uid == os.getuid()
        assert stat.S_IMODE(path.stat().st_mode) == mode
    assert result["root_path"] == str(root)
    assert result["config_path"] == str(config)
    assert result["record_path"] == str(record)
    record_raw, config_raw = record.read_bytes(), config.read_bytes()
    assert result["record_sha256"] == sha256(record_raw).hexdigest()
    assert result["config_sha256"] == sha256(config_raw).hexdigest()
    assert result["path_decision_id"] == inputs.decision["decision_id"]
    document = json.loads(record_raw)
    timestamp = document.pop("created_at_utc")
    assert timestamp.endswith("Z")
    assert earliest <= datetime.fromisoformat(timestamp) <= latest
    assert document == {
        "schema": "elp-calibration-ledger-bootstrap/v1",
        "root": str(root), "config_path": str(config), "uid": os.getuid(),
        "path_decision_id": inputs.decision["decision_id"], "tool": inputs.tool,
    }
    assert json.loads(config_raw) == {
        "schema": "elp-calibration-ledger-config/v1", "root": str(root),
        "path_decision_id": inputs.decision["decision_id"], "bootstrap_record_sha256": result["record_sha256"],
    }
    assert set(inputs.output.iterdir()) == {root, config}
    assert set(root.iterdir()) == {record}


@pytest.mark.parametrize("pin", [None, "c" * 64, "A" * 64])
def test_bootstrap_needs_external_basis_sha(inputs, pin):
    """외부 SHA 없는 입력과 일치하지 않는 증명을 설치 전에 거부한다."""
    with pytest.raises(ValueError, match="sha256"):
        _bootstrap(inputs, basis_sha256=pin)
    assert list(inputs.output.iterdir()) == []


@pytest.mark.parametrize("source", ["trust_path", "decision_path"])
def test_bootstrap_requires_pins_across_the_a5_chain(inputs, source):
    """파싱 같은 의미의 바이트 변경도 증명에서 고정한 SHA 검사를 통과하지 못한다."""
    path = getattr(inputs, source)
    path.write_bytes(b" " + path.read_bytes())
    with pytest.raises(ValueError, match="sha256_mismatch"):
        _bootstrap(inputs)
    assert list(inputs.output.iterdir()) == []


def test_bootstrap_checks_current_config_parent_fd_for_temp(inputs, monkeypatch):
    """실제 열린 config 부모 fd에서 매칭 이름을 거부하고 기존 파일을 보존한다."""
    temp = inputs.output / ".ledger-synthetic.tmp"
    temp.write_bytes(b"synthetic")
    real_listdir = os.listdir
    expected = inputs.output.stat()
    observations = []

    def observe(directory):
        """목록 호출을 실제로 수행하며 부모 fd identity를 기록한다."""
        info = os.fstat(directory)
        observations.append((info.st_dev, info.st_ino))
        return real_listdir(directory)

    with monkeypatch.context() as patch:
        patch.setattr(os, "listdir", observe)
        result = _bootstrap(inputs)
    assert observations == [(expected.st_dev, expected.st_ino)]
    assert (result["status"], result["phase"], result["error_type"]) == (
        "precheck_failed", "scan_config_parent", "ValueError",
    )
    assert result["states"]["root"] == result["states"]["config"] == {"state": "absent"}
    assert set(inputs.output.iterdir()) == {temp}
    assert temp.read_bytes() == b"synthetic"


def test_bootstrap_preserves_b5_partial_failure_classification(inputs, monkeypatch):
    """config link의 합성 EIO에서 B5 반환과 실제 잔존 상태를 대조한다."""
    real_link = os.link

    def fail_config(source, target, **kwargs):
        """config 설치 경계에만 오류를 주입하고 record link는 실제 수행한다."""
        if target == "config.json":
            raise OSError(errno.EIO, "synthetic")
        return real_link(source, target, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "link", fail_config)
        result = _bootstrap(inputs)
    assert (result["status"], result["phase"], result["error_type"]) == (
        "install_attempted_unknown", "config.link_target", "OSError",
    )
    assert result["states"]["record"]["state"] == "present"
    assert result["states"]["config"] == {"state": "absent"}
    assert result["states"]["config_tmp"]["state"] == "present"
    assert (inputs.output / "root" / "bootstrap-record.json").is_file()
    assert not (inputs.output / "config.json").exists()


@pytest.fixture
def activation_input(inputs):
    """준비 단계가 현재 설치와 별개로 읽는 독립 요약을 작성한다."""
    path = inputs.basis_path.with_name("verified-install.json")
    verified = {
        "schema": "elp-calibration-ledger-verified-install/v1",
        "activation_decision_id": "VERI-LEDGER-ACT-20261120-003",
        "path_decision_id": inputs.decision["decision_id"],
        "root_path": inputs.decision["root_path"],
        "root_dev": 14,
        "root_ino": 21,
        "config_path": inputs.decision["config_path"],
        "config_sha256": "c" * 64,
        "record_sha256": "d" * 64,
        "tool_sha256": "e" * 64,
        "tool_git_commit": "f" * 40,
        "temp_absent_checked": True,
    }
    return SimpleNamespace(path=path, document=verified, digest=_pin(path, verified))


def _prepare(inputs, activation_input, **overrides):
    """외부의 두 pin과 활성화 결정 ID로 읽기 전용 준비에 진입한다."""
    args = {
        "code_root": str(inputs.code), "basis_path": str(inputs.basis_path),
        "basis_sha256": inputs.basis_sha, "verified_install_path": str(activation_input.path),
        "verified_install_sha256": activation_input.digest,
        "activation_decision_id": activation_input.document["activation_decision_id"],
    }
    return _api("_prepare_activation_inputs")(**(args | overrides))


def test_activation_prepares_only_independent_input_mappings(inputs, activation_input):
    """요약의 설치 기대값과 결정의 발급 경로를 읽기 전용으로 매핑한다."""
    summary, request, protected_sets = _prepare(inputs, activation_input)
    assert summary == {
        "status": "installed_unverified", "path_decision_id": "합성-경로",
        "root_path": str(inputs.output / "root"), "root_dev": 14, "root_ino": 21,
        "config_path": str(inputs.output / "config.json"), "config_sha256": "c" * 64,
        "record_sha256": "d" * 64, "tool_sha256": "e" * 64, "tool_git_commit": "f" * 40,
    }
    assert request == {
        "decision_id": "VERI-LEDGER-ACT-20261120-003",
        "activation_path": str(inputs.output / "activation.json"),
        "locator_path": str(inputs.output / "locator.json"),
    }
    assert protected_sets == {
        name: inputs.decision[name] for name in (
            "protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots",
        )
    }
    assert list(inputs.output.iterdir()) == []


@pytest.mark.parametrize(("field", "value", "message"), [
    ("verified_install_path", None, "invalid_ledger_string"),
    ("verified_install_path", "relative.json", "invalid_ledger_absolute_path"),
    ("verified_install_sha256", None, "invalid_ledger_sha256"),
    ("verified_install_sha256", "A" * 64, "invalid_ledger_sha256"),
    ("verified_install_sha256", "a" * 64, "ledger_verified_document_sha256_mismatch"),
    ("activation_decision_id", "VERI-LEDGER-ACT-20261120-003 ", "invalid_ledger_activation_decision_id"),
    ("activation_decision_id", "VERI-LEDGER-ACT-20261120-004", "ledger_verified_install_decision_id_mismatch"),
])
def test_activation_rejects_invalid_or_unbound_cli_values(inputs, activation_input, field, value, message):
    """입력 정규화나 추정 없이 경로와 SHA, ID 결속을 검사한다."""
    with pytest.raises(ValueError, match=f"^{message}$"):
        _prepare(inputs, activation_input, **{field: value})
    assert list(inputs.output.iterdir()) == []


@pytest.mark.parametrize("field", ["path_decision_id", "root_path", "config_path"])
def test_activation_rejects_each_path_decision_mismatch(inputs, activation_input, field):
    """유효한 외부 SHA를 받아도 세 결정 결속 중 하나가 다르면 거부한다."""
    altered = dict(activation_input.document, **{field: activation_input.document[field] + "-different"})
    pin = _pin(activation_input.path, altered)
    with pytest.raises(ValueError, match="^ledger_verified_install_path_decision_mismatch$"):
        _prepare(inputs, activation_input, verified_install_sha256=pin)
    assert list(inputs.output.iterdir()) == []


def test_activation_checks_basis_before_summary(inputs, activation_input):
    """깨진 증명이 있으면 존재하지 않는 요약 위치까지 진행하지 않는다."""
    activation_input.path.unlink()
    with pytest.raises(ValueError, match="^ledger_verified_document_sha256_mismatch$"):
        _prepare(inputs, activation_input, basis_sha256="0" * 64)


def test_activation_rejects_false_temp_attestation(inputs, activation_input):
    """정상 pin으로 고정된 파일이라도 독립 temp 확인은 true여야 한다."""
    pin = _pin(activation_input.path, dict(activation_input.document, temp_absent_checked=False))
    with pytest.raises(ValueError, match="^invalid_ledger_temp_absent_checked$"):
        _prepare(inputs, activation_input, verified_install_sha256=pin)


def test_activation_rejects_actual_bootstrap_output_as_input(inputs, activation_input):
    """B5 bootstrap 반환을 파일과 pin으로 넘겨도 독립 요약 스키마에서 거부한다."""
    result = _bootstrap(inputs)
    assert result["status"] == "installed_unverified"
    pin = _pin(activation_input.path, result)
    with pytest.raises(ValueError, match="^invalid_ledger_document_keys$"):
        _prepare(inputs, activation_input, verified_install_sha256=pin)
    assert set(path.name for path in inputs.output.iterdir()) == {"root", "config.json"}


@pytest.mark.parametrize("fault", ["mode", "parent_mode", "file_symlink", "parent_symlink"])
def test_activation_enforces_a4_summary_file_and_parent_policy(inputs, activation_input, fault):
    """실제 모드와 no-follow 경계에서 합성 요약과 부모를 검사한다."""
    path = activation_input.path
    if fault == "mode":
        path.chmod(0o640)
    elif fault == "parent_mode":
        parent = inputs.output.parent / "invalid-parent"
        parent.mkdir(mode=0o700)
        path = activation_input.path.rename(parent / path.name)
        parent.chmod(0o770)
    elif fault == "file_symlink":
        path = path.with_name("summary-link")
        path.symlink_to(activation_input.path)
    else:
        parent = inputs.output.parent / "summary-parent-link"
        parent.symlink_to(path.parent, target_is_directory=True)
        path = parent / path.name
    expected = PermissionError if fault in {"mode", "parent_mode"} else OSError
    with pytest.raises(expected):
        _prepare(inputs, activation_input, verified_install_path=str(path))
    assert list(inputs.output.iterdir()) == []


def test_activation_uses_same_current_fd_for_summary_pin_and_parse(inputs, activation_input, monkeypatch):
    """요약은 실제 부모 fd에서 한 번 열고 같은 fd에서 읽은 바이트로 준비한다."""
    raw = activation_input.path.read_bytes()
    expected_parent = activation_input.path.parent.stat()
    opened, read = os.open, os.read
    fds, chunks = [], []

    def observe_open(name, flags, *args, **kwargs):
        """실제 open을 유지하며 요약 부모 fd의 identity를 검사한다."""
        fd = opened(name, flags, *args, **kwargs)
        if name == activation_input.path.name:
            assert flags & os.O_NOFOLLOW
            assert os.path.samestat(os.fstat(kwargs["dir_fd"]), expected_parent)
            fds.append(fd)
        return fd

    def observe_read(fd, size):
        """기대 SHA의 원본 바이트를 실제 열린 fd에서 관찰한다."""
        chunk = read(fd, size)
        if fd in fds:
            chunks.append(chunk)
        return chunk

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe_open)
        patch.setattr(os, "read", observe_read)
        summary, _, _ = _prepare(inputs, activation_input)
    assert len(fds) == 1
    assert b"".join(chunks) == raw
    assert summary["tool_sha256"] == activation_input.document["tool_sha256"]
    with pytest.raises(OSError) as caught:
        os.fstat(fds[0])
    assert caught.value.errno == errno.EBADF


def _issue_legacy_api(inputs, activation_input, summary):
    """기존 B5 공개 함수의 고정 인자로 합성 발급 경계에 진입한다."""
    from scripts import resource_calibration_ledger_activation as issuer

    fields = ("protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots")
    request = {
        "activation_path": inputs.decision["activation_path"], "locator_path": inputs.decision["locator_path"],
        "decision_id": activation_input.document["activation_decision_id"],
        "verified_at_utc": "2026-11-20T01:02:03Z",
    }
    return issuer.issue_activation(
        summary, request, protected_sets={field: inputs.decision[field] for field in fields},
        code_root=str(inputs.code),
    )


def test_legacy_issuer_keeps_no_tool_call_compatible(inputs, activation_input):
    """기존 B5 호출은 tool 필드를 모두 생략해도 실제 발급 순서를 유지한다."""
    summary = _bootstrap(inputs)
    result = _issue_legacy_api(inputs, activation_input, summary)
    assert result["status"] == "issued"
    assert result["receipt_eligible"] is True
    assert (inputs.output / "activation.json").is_file()
    assert (inputs.output / "locator.json").is_file()


@pytest.mark.parametrize("field", ["tool_sha256", "tool_git_commit"])
@pytest.mark.parametrize("pair", ["partial", "mismatch"])
def test_issuer_rejects_incomplete_or_mismatching_tool_pair_before_writes(
    inputs, activation_input, monkeypatch, field, pair,
):
    """한 값만 제공하거나 한 값이 달라도 첫 파일 생성 전에 거부한다."""
    summary = _bootstrap(inputs)
    tool = {"tool_sha256": inputs.tool["sha256"], "tool_git_commit": inputs.tool["git_commit"]}
    if pair == "partial":
        summary[field] = tool[field]
    else:
        summary.update(tool)
        summary[field] = "f" * len(tool[field])
    opened = os.open
    creation_attempts = []

    def observe(name, flags, *args, **kwargs):
        """실제 open 호출을 보존하며 쓰기용 임시 파일 생성 시도를 기록한다."""
        if flags & os.O_CREAT:
            creation_attempts.append(name)
        return opened(name, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe)
        result = _issue_legacy_api(inputs, activation_input, summary)
    assert (result["status"], result["receipt_eligible"]) == ("activation_issue_unknown", False)
    assert result["phase"] == ("validate_request" if pair == "partial" else "verify_installed_bootstrap")
    assert result["error_type"] == "ValueError"
    assert creation_attempts == []
    assert set(path.name for path in inputs.output.iterdir()) == {"root", "config.json"}


@pytest.fixture
def installed_summary(inputs, activation_input):
    """별도 시험 준비자가 합성 설치 파일을 직접 확인한 요약을 기록한다."""
    assert _bootstrap(inputs)["status"] == "installed_unverified"
    root = inputs.output / "root"
    config = inputs.output / "config.json"
    record = root / "bootstrap-record.json"
    info, raw = root.stat(), record.read_bytes()
    tool = json.loads(raw)["tool"]
    activation_input.document.update(
        root_dev=info.st_dev, root_ino=info.st_ino,
        config_sha256=sha256(config.read_bytes()).hexdigest(), record_sha256=sha256(raw).hexdigest(),
        tool_sha256=tool["sha256"], tool_git_commit=tool["git_commit"],
    )
    activation_input.digest = _pin(activation_input.path, activation_input.document)
    return activation_input


def _activation_dispatch(inputs, verified, *, omitted=None):
    """실제 launcher 인자 해석과 dispatch를 거쳐 B5 발급까지 실행한다."""
    from scripts import resource_calibration_ledger_activation_cli as launcher
    from scripts import resource_calibration_ledger_cli as adapter

    values = {
        "--basis-attestation": str(inputs.basis_path),
        "--basis-attestation-sha256": inputs.basis_sha,
        "--approved-code-commit": "9" * 40,
        "--verified-install": str(verified.path),
        "--verified-install-sha256": verified.digest,
        "--activation-decision-id": verified.document["activation_decision_id"],
    }
    args = [item for key, value in values.items() if key != omitted for item in (key, value)]
    return launcher._dispatch(adapter, str(inputs.code), launcher._parse_arguments(args))


def test_activation_dispatch_issues_from_the_single_record_fd(inputs, installed_summary, monkeypatch):
    """독립 요약으로 발급하고 단일 record 읽기, 쓰기 순서, UTC와 스키마를 대조한다."""
    record = inputs.output / "root" / "bootstrap-record.json"
    before = record.read_bytes()
    opened, read, link = os.open, os.read, os.link
    record_fds, chunks, targets = [], [], []

    def observe_open(name, flags, *args, **kwargs):
        """record의 단일 root 상대 open과 no-follow 플래그를 검사한다."""
        fd = opened(name, flags, *args, **kwargs)
        if name == record.name:
            assert flags & os.O_NOFOLLOW
            assert os.path.samestat(os.fstat(kwargs["dir_fd"]), record.parent.stat())
            record_fds.append(fd)
        return fd

    def observe_read(fd, size):
        """실제 record에서 읽은 바이트를 기록한다."""
        chunk = read(fd, size)
        if fd in record_fds:
            chunks.append(chunk)
        return chunk

    def observe_link(source, target, **kwargs):
        """record 검증 뒤의 실제 이름 설치 순서를 기록한다."""
        assert len(record_fds) == 1 and b"".join(chunks) == before
        targets.append(target)
        return link(source, target, **kwargs)

    earliest = datetime.now(timezone.utc)
    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe_open)
        patch.setattr(os, "read", observe_read)
        patch.setattr(os, "link", observe_link)
        result = _activation_dispatch(inputs, installed_summary)
    latest = datetime.now(timezone.utc)
    assert (result["status"], result["receipt_eligible"]) == ("issued", True)
    assert targets == ["activation.json", "locator.json"]
    expected = installed_summary.document
    for kind in ("activation", "locator"):
        path = inputs.output / f"{kind}.json"
        raw = path.read_bytes()
        assert (result[f"{kind}_path"], result[f"{kind}_sha256"]) == (str(path), sha256(raw).hexdigest())
        assert stat.S_IMODE(path.stat().st_mode) == 0o600 and path.stat().st_uid == os.getuid()
    activation = json.loads((inputs.output / "activation.json").read_bytes())
    timestamp = activation.pop("verified_at_utc")
    assert timestamp.endswith("Z") and earliest <= datetime.fromisoformat(timestamp) <= latest
    assert activation == {
        "schema": "elp-calibration-ledger-activation/v1", "decision_id": expected["activation_decision_id"],
        **{field: expected[field] for field in (
            "path_decision_id", "root_path", "root_dev", "root_ino",
            "config_path", "config_sha256", "record_sha256",
        )},
    }
    assert json.loads((inputs.output / "locator.json").read_bytes()) == {
        "schema": "elp-calibration-ledger-locator/v1", "activation_path": result["activation_path"],
        "activation_sha256": result["activation_sha256"],
    }
    assert record.read_bytes() == before


@pytest.mark.parametrize("field", ["tool_sha256", "tool_git_commit", "both"])
def test_activation_dispatch_cannot_issue_with_omitted_tool_expectations(inputs, installed_summary, field):
    """외부 pin이 맞아도 tool 키가 빠진 요약은 구형 호환 경로에 도달하지 않는다."""
    for key in ("tool_sha256", "tool_git_commit") if field == "both" else (field,):
        del installed_summary.document[key]
    installed_summary.digest = _pin(installed_summary.path, installed_summary.document)
    with pytest.raises(ValueError, match="^invalid_ledger_document_keys$"):
        _activation_dispatch(inputs, installed_summary)
    assert set(path.name for path in inputs.output.iterdir()) == {"root", "config.json"}


@pytest.mark.parametrize("option", ["--verified-install", "--verified-install-sha256"])
def test_activation_dispatch_requires_both_summary_flags(inputs, installed_summary, option):
    """실제 CLI 인자 파서가 요약 경로와 외부 SHA를 모두 요구한다."""
    with pytest.raises(ValueError):
        _activation_dispatch(inputs, installed_summary, omitted=option)
    assert set(path.name for path in inputs.output.iterdir()) == {"root", "config.json"}


@pytest.mark.parametrize("exact_match", [True, False])
def test_activation_binds_commit_hex_with_its_original_case(inputs, activation_input, exact_match):
    """launcher가 허용한 hex40을 보존하며 대소문자만 다른 요약도 불일치로 처리한다."""
    from scripts import resource_calibration_ledger_bootstrap_cli as launcher
    from scripts import resource_calibration_ledger_cli as adapter

    commit = "B" * 40
    options = launcher._parse_arguments([
        "--basis-attestation", str(inputs.basis_path), "--basis-attestation-sha256", inputs.basis_sha,
        "--approved-code-commit", commit,
    ])
    result = launcher._dispatch(adapter, str(inputs.code), options, b"synthetic launcher bytes")
    assert result["status"] == "installed_unverified"
    root, config = inputs.output / "root", inputs.output / "config.json"
    raw = (root / "bootstrap-record.json").read_bytes()
    tool = json.loads(raw)["tool"]
    assert tool["git_commit"] == commit
    info = root.stat()
    activation_input.document.update(
        root_dev=info.st_dev, root_ino=info.st_ino,
        config_sha256=sha256(config.read_bytes()).hexdigest(), record_sha256=sha256(raw).hexdigest(),
        tool_sha256=tool["sha256"], tool_git_commit=commit if exact_match else commit.lower(),
    )
    activation_input.digest = _pin(activation_input.path, activation_input.document)
    result = _activation_dispatch(inputs, activation_input)
    assert result["receipt_eligible"] is exact_match
    if not exact_match:
        assert (result["status"], result["phase"]) == ("activation_issue_unknown", "verify_installed_bootstrap")
        assert set(path.name for path in inputs.output.iterdir()) == {"root", "config.json"}


@pytest.mark.parametrize("fault", [
    "tool_sha256", "tool_git_commit", "root_dev", "root_ino", "config_sha256", "record_sha256",
    "current_root_temp", "current_config_temp",
])
def test_activation_dispatch_checks_current_install_and_both_tool_fields_before_writes(
    inputs, installed_summary, monkeypatch, fault,
):
    """현재 상태와 기대값 중 하나라도 어긋나면 임시 파일 생성 전에 거부한다."""
    document = installed_summary.document
    temp = None
    if fault.startswith("current_"):
        parent = inputs.output / "root" if fault == "current_root_temp" else inputs.output
        temp = parent / ".ledger-after-independent-check.tmp"
        temp.write_bytes(b"synthetic")
        assert document["temp_absent_checked"] is True
    else:
        document[fault] = document[fault] + 1 if type(document[fault]) is int else "0" * len(document[fault])
        installed_summary.digest = _pin(installed_summary.path, document)
    opened = os.open
    attempts = []

    def observe(name, flags, *args, **kwargs):
        """실제 open을 수행하며 첫 쓰기 시도 여부를 기록한다."""
        if flags & os.O_CREAT:
            attempts.append(name)
        return opened(name, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe)
        result = _activation_dispatch(inputs, installed_summary)
    assert (result["status"], result["receipt_eligible"], result["phase"], result["error_type"]) == (
        "activation_issue_unknown", False, "verify_installed_bootstrap", "ValueError",
    )
    assert attempts == []
    assert not any((inputs.output / name).exists() for name in ("activation.json", "locator.json"))
    if temp is not None:
        assert temp.read_bytes() == b"synthetic"


@pytest.mark.parametrize("mismatch", [False, True])
def test_activation_dispatch_retains_primary_error_and_close_uncertainty(
    inputs, installed_summary, monkeypatch, mismatch,
):
    """record close 오류가 최초 불일치와 실제 발급 잔존 상태를 덮지 않도록 확인한다."""
    if mismatch:
        installed_summary.document["tool_sha256"] = "0" * 64
        installed_summary.digest = _pin(installed_summary.path, installed_summary.document)
    opened, closed = os.open, os.close
    record_fds, closed_fds = set(), []

    def observe_open(name, flags, *args, **kwargs):
        """실제 record fd만 지정한다."""
        fd = opened(name, flags, *args, **kwargs)
        if name == "bootstrap-record.json":
            record_fds.add(fd)
        return fd

    def fail_record_close(fd):
        """실제 fd를 한 번 닫고 그 경계만 합성 EIO를 보고한다."""
        closed(fd)
        if fd in record_fds:
            record_fds.remove(fd)
            closed_fds.append(fd)
            raise OSError(errno.EIO, "synthetic")

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe_open)
        patch.setattr(os, "close", fail_record_close)
        result = _activation_dispatch(inputs, installed_summary)
    assert len(closed_fds) == 1 and not record_fds
    assert (result["status"], result["receipt_eligible"]) == ("activation_issue_unknown", False)
    assert result["cleanup_error_types"] == ["OSError"]
    assert result["phase"] == ("verify_installed_bootstrap" if mismatch else "close_bootstrap_verification")
    assert result["error_type"] == ("ValueError" if mismatch else "OSError")
    for name in ("activation", "locator"):
        assert result["states"][name]["state"] == ("absent" if mismatch else "present")
        assert (inputs.output / f"{name}.json").exists() is not mismatch

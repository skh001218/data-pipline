"""A6 r3 운영자 adapter의 공개 API를 독립 합성 문서와 실제 파일 I/O로 검사한다."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sys

import pytest

from scripts import resource_calibration_ledger as common
from scripts import resource_calibration_ledger_activation as issuer
from scripts import resource_calibration_ledger_cli as cli


PATH_ID = "SYNTHETIC-A6-PATH-001"
ACT_ID = "VERI-LEDGER-ACT-20261120-001"
OTHER_ACT_ID = "VERI-LEDGER-ACT-20261120-002"
TOOL = {
    "path": "scripts/resource_calibration_ledger_bootstrap_cli.py",
    "sha256": sha256(b"synthetic A6 bootstrap launcher provenance").hexdigest(),
    "git_commit": "1234567890abcdef" * 2 + "12345678",
}
PROTECTION_KEYS = (
    "protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots",
)


def json_bytes(document):
    """생산 encoder와 독립적으로 작성된 합성 문서의 UTF-8 바이트를 만든다."""
    return (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode()


def write_input(path, raw):
    """명시한 바이트만 합성 파일에 쓰고 별도 인자로 넘길 SHA를 계산한다."""
    path.write_bytes(raw)
    path.chmod(0o600)
    return sha256(raw).hexdigest()


def check_utc(value):
    """기록된 시각의 문자열 형식과 UTC offset만 확인한다."""
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z", value)
    assert datetime.fromisoformat(value).utcoffset().total_seconds() == 0


@dataclass
class Layout:
    """실제 운영 경로와 분리한 한 시험의 합성 입력·출력 위치를 보관한다."""

    sandbox: Path
    code: Path
    basis: Path
    decision: Path
    trust: Path
    root: Path
    record: Path
    config: Path
    activation: Path
    locator: Path
    summary: Path
    basis_sha: str
    basis_document: dict
    decision_document: dict


@pytest.fixture
def layout(tmp_path):
    """승인 스키마를 직접 적고 결정→trust→basis 순으로 별도 기대 SHA를 고정한다."""
    code = tmp_path / "code"
    root = tmp_path / "ledger-parent" / "ledger"
    config = tmp_path / "config-parent" / "ledger.json"
    activation = tmp_path / "activation-parent" / "activation.json"
    locator = tmp_path / "locator-parent" / "locator.json"
    inputs = tmp_path / "inputs"
    for parent in (code, code / "deploy", root.parent, config.parent, activation.parent,
                   locator.parent, inputs):
        parent.mkdir(mode=0o700)
    decision = inputs / "path-decision.json"
    decision_document = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": PATH_ID,
        "decided_at_utc": "2026-11-20T12:34:56Z",
        "root_path": str(root),
        "config_path": str(config),
        "activation_path": str(activation),
        "locator_path": str(locator),
        "protected_checkout_roots": [str(code)],
        "protected_lake_roots": [str(tmp_path / "synthetic-lake")],
        "hermes_cache_roots": [str(tmp_path / "synthetic-cache")],
        "temp_roots": [str(tmp_path / "synthetic-temp")],
        # 스키마상 필요한 출처 문자열이다. 환경 파일을 만들거나 읽지 않는다.
        "lake_root_source": {
            "env_file": str(code / ".env"),
            "anchor_dir": str(code),
            "raw_value": str(tmp_path / "synthetic-lake"),
        },
    }
    binding = {
        "path_decision_path": str(decision),
        "path_decision_sha256": write_input(decision, json_bytes(decision_document)),
        "locator_path": str(locator),
    }
    trust = code / "deploy/calibration-trust.json"
    trust_sha = write_input(trust, json_bytes({"schema": "elp-calibration-trust/v1", **binding}))
    basis = inputs / "basis.json"
    basis_document = {
        "schema": "elp-calibration-project-basis/v1",
        "decision_id": PATH_ID,
        **binding,
        "expected_trust_copy_sha256": trust_sha,
    }
    return Layout(
        tmp_path, code, basis, decision, trust, root, root / "bootstrap-record.json",
        config, activation, locator, inputs / "verified-install.json",
        write_input(basis, json_bytes(basis_document)), basis_document, decision_document,
    )


def bootstrap(layout, basis_sha=None):
    """실제 공개 bootstrap 명령에 합성 provenance와 기준 증명 핀을 전달한다."""
    return cli.bootstrap_command(str(layout.code), str(layout.basis),
                                 layout.basis_sha if basis_sha is None else basis_sha, TOOL.copy())


def activate(layout, summary_sha, *, basis_sha=None, decision_id=ACT_ID):
    """실제 공개 발급 명령에 독립 파일 핀과 활성화 ID를 전달한다."""
    return cli.activation_command(
        str(layout.code), str(layout.basis), layout.basis_sha if basis_sha is None else basis_sha,
        str(layout.summary), summary_sha, decision_id,
    )


@pytest.fixture
def installed(layout):
    """bootstrap 출력을 기대값으로 재사용하지 않고 디스크에서 설치를 별도로 관찰한다."""
    result = bootstrap(layout)
    assert result["status"] == "installed_unverified"
    root = layout.root.stat()
    record_raw = layout.record.read_bytes()
    config_raw = layout.config.read_bytes()
    assert stat.S_IMODE(root.st_mode) == 0o700
    assert root.st_uid == os.getuid()
    for path in (layout.record, layout.config):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert path.stat().st_uid == os.getuid()
    record = json.loads(record_raw)
    check_utc(record["created_at_utc"])
    assert record == {
        "schema": "elp-calibration-ledger-bootstrap/v1",
        "root": str(layout.root),
        "config_path": str(layout.config),
        "created_at_utc": record["created_at_utc"],
        "uid": os.getuid(),
        "path_decision_id": PATH_ID,
        "tool": TOOL,
    }
    record_sha = sha256(record_raw).hexdigest()
    config_sha = sha256(config_raw).hexdigest()
    assert json.loads(config_raw) == {
        "schema": "elp-calibration-ledger-config/v1",
        "root": str(layout.root),
        "bootstrap_record_sha256": record_sha,
        "path_decision_id": PATH_ID,
    }
    assert result == {
        "status": "installed_unverified", "root_path": str(layout.root), "config_path": str(layout.config),
        "record_path": str(layout.record), "record_sha256": record_sha, "config_sha256": config_sha,
        "root_dev": root.st_dev, "root_ino": root.st_ino, "path_decision_id": PATH_ID,
    }
    for parent in (layout.root, layout.config.parent):
        assert not list(parent.glob(".ledger-*.tmp"))
    return {
        "schema": "elp-calibration-ledger-verified-install/v1",
        "activation_decision_id": ACT_ID,
        "path_decision_id": PATH_ID,
        "root_path": str(layout.root),
        "root_dev": root.st_dev,
        "root_ino": root.st_ino,
        "config_path": str(layout.config),
        "config_sha256": config_sha,
        "record_sha256": record_sha,
        "tool_sha256": TOOL["sha256"],
        "tool_git_commit": TOOL["git_commit"],
        "temp_absent_checked": True,
    }


@dataclass
class Observation:
    """발급 검증과 설치에 실제로 전달된 객체와 순서를 보관한다."""

    events: list = field(default_factory=list)
    writes: list = field(default_factory=list)
    reads: list = field(default_factory=list)
    raw_reads: dict = field(default_factory=dict)
    parsed_bytes: dict = field(default_factory=dict)
    parsed_records: list = field(default_factory=list)
    verified_records: list = field(default_factory=list)
    issuer_summaries: list = field(default_factory=list)
    first_write_tool: object = None
    verification_errors: list = field(default_factory=list)


@pytest.fixture
def observed(monkeypatch, layout):
    """원래 반환·예외·파일 쓰기를 보존하는 위임 관측기만 설치한다."""
    observation = Observation()
    read_document = common._read_document_at
    read_bytes = common._read_document_bytes
    parse = common.parse_document
    verify = common.verify_installed_bootstrap
    install = common.install_verified_bytes
    issue = issuer.issue_activation

    def observe_read(kind, *args, **kwargs):
        observation.reads.append(kind)
        result = read_document(kind, *args, **kwargs)
        if kind == "record":
            observation.events.append("record-read")
            observation.parsed_records.append(result[0])
        return result

    def observe_bytes(fd, initial):
        raw = read_bytes(fd, initial)
        key = (initial.st_dev, initial.st_ino)
        observation.raw_reads.setdefault(key, []).append(raw)
        return raw

    def observe_parse(kind, raw):
        observation.parsed_bytes.setdefault(kind, []).append(raw)
        return parse(kind, raw)

    @contextmanager
    def observe_verification(*args, **kwargs):
        try:
            with verify(*args, **kwargs) as checked:
                observation.events.append("verified-install")
                observation.verified_records.append(checked["record"])
                yield checked
        except ValueError as error:
            observation.verification_errors.append(str(error))
            raise

    def observe_install(fd, name, payload):
        observation.writes.append(name)
        observation.events.append(name)
        if name == layout.activation.name:
            # 첫 쓰기의 issuer frame을 관찰한다. local 객체는 변경하지 않는다.
            frame = sys._getframe(1)
            while frame is not None and frame.f_code is not issue.__code__:
                frame = frame.f_back
            if frame is not None:
                observation.first_write_tool = frame.f_locals.get("tool")
        return install(fd, name, payload)

    def observe_issue(summary, *args, **kwargs):
        observation.issuer_summaries.append(summary.copy())
        return issue(summary, *args, **kwargs)

    monkeypatch.setattr(common, "_read_document_at", observe_read)
    monkeypatch.setattr(common, "_read_document_bytes", observe_bytes)
    monkeypatch.setattr(common, "parse_document", observe_parse)
    monkeypatch.setattr(common, "verify_installed_bootstrap", observe_verification)
    monkeypatch.setattr(common, "install_verified_bytes", observe_install)
    monkeypatch.setattr(issuer, "issue_activation", observe_issue)
    return observation


def filesystem_snapshot(sandbox):
    """실패 전후 합성 트리의 이름, inode, 모드, 시각과 실제 바이트를 대조한다."""
    rows = {}
    for path in [sandbox, *sorted(sandbox.rglob("*"))]:
        info = path.lstat()
        payload = path.read_bytes() if stat.S_ISREG(info.st_mode) else (
            os.readlink(path) if stat.S_ISLNK(info.st_mode) else None
        )
        rows[path.relative_to(sandbox)] = (
            info.st_dev, info.st_ino, info.st_uid, info.st_mode, info.st_mtime_ns, info.st_ctime_ns, payload,
        )
    return rows


def assert_unwritten(layout, observed, before):
    """거부 후 실제 설치 호출 0 및 합성 파일·디렉터리 보존을 함께 검증한다."""
    assert observed.writes == []
    assert filesystem_snapshot(layout.sandbox) == before


def assert_activation_failure(result, phase):
    """B5 공개 결과에 실패와 receipt 불가가 함께 명시되는지 확인한다."""
    assert result["status"] == "activation_issue_unknown"
    assert result["receipt_eligible"] is False
    assert result["phase"] == phase


def assert_issued(layout, result, expected):
    """발급 JSON 두 개를 직접 읽어 모든 결속 필드와 독립 SHA를 검증한다."""
    activation_raw = layout.activation.read_bytes()
    locator_raw = layout.locator.read_bytes()
    activation = json.loads(activation_raw)
    check_utc(activation["verified_at_utc"])
    assert activation == {
        "schema": "elp-calibration-ledger-activation/v1",
        "decision_id": ACT_ID,
        "path_decision_id": PATH_ID,
        "config_path": str(layout.config),
        "config_sha256": expected["config_sha256"],
        "record_sha256": expected["record_sha256"],
        "root_path": str(layout.root),
        "root_dev": expected["root_dev"],
        "root_ino": expected["root_ino"],
        "verified_at_utc": activation["verified_at_utc"],
    }
    activation_sha = sha256(activation_raw).hexdigest()
    assert json.loads(locator_raw) == {
        "schema": "elp-calibration-ledger-locator/v1",
        "activation_path": str(layout.activation),
        "activation_sha256": activation_sha,
    }
    assert result == {
        "status": "issued", "receipt_eligible": True, "activation_path": str(layout.activation),
        "activation_sha256": activation_sha, "locator_path": str(layout.locator),
        "locator_sha256": sha256(locator_raw).hexdigest(), "decision_id": ACT_ID,
        "path_decision_id": PATH_ID,
    }
    for path in (layout.activation, layout.locator):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert path.stat().st_uid == os.getuid()


def test_public_bootstrap_activation_and_single_record_before_first_write(layout, installed, observed):
    pin = write_input(layout.summary, json_bytes(installed))
    original_installation = (layout.config.read_bytes(), layout.record.read_bytes(), layout.root.stat().st_ino)
    result = activate(layout, pin)

    assert_issued(layout, result, installed)
    assert (layout.config.read_bytes(), layout.record.read_bytes(), layout.root.stat().st_ino) == original_installation
    assert observed.issuer_summaries == [{
        key: value for key, value in installed.items()
        if key not in ("schema", "activation_decision_id", "temp_absent_checked")
    } | {"status": "installed_unverified"}]
    assert observed.reads.count("record") == 1
    for kind, path in (("verified_install", layout.summary), ("record", layout.record)):
        info = path.stat()
        [raw] = observed.raw_reads[(info.st_dev, info.st_ino)]
        [parsed_raw] = observed.parsed_bytes[kind]
        assert parsed_raw is raw
    [record] = observed.parsed_records
    assert observed.verified_records[0] is record
    assert observed.first_write_tool is record["tool"]
    assert observed.events == ["record-read", "verified-install", layout.activation.name, layout.locator.name]


@pytest.mark.parametrize("entry", ["bootstrap", "activation"])
@pytest.mark.parametrize(("case", "reason"), [
    ("basis-pin", "ledger_verified_document_sha256_mismatch"),
    ("trust-bytes", "ledger_loader_sha256_mismatch"),
    ("decision-bytes", "ledger_loader_sha256_mismatch"),
    ("basis-tuple", "ledger_project_binding_mismatch"),
    ("basis-decision-id", "ledger_operator_decision_id_mismatch"),
])
def test_public_commands_reject_broken_basis_chain(layout, observed, entry, case, reason):
    # 발급 분기는 손대기 전에 실제 bootstrap을 완료하고 별도 요약은 아직 만들지 않는다.
    if entry == "activation":
        assert bootstrap(layout)["status"] == "installed_unverified"
        observed.writes.clear()
    pin = layout.basis_sha
    if case == "basis-pin":
        layout.basis.write_bytes(layout.basis.read_bytes() + b" ")
    elif case == "trust-bytes":
        layout.trust.write_bytes(layout.trust.read_bytes() + b" ")
    elif case == "decision-bytes":
        layout.decision.write_bytes(layout.decision.read_bytes() + b" ")
    else:
        field = "locator_path" if case == "basis-tuple" else "decision_id"
        value = str(layout.locator.with_name("other.json")) if field == "locator_path" else "OTHER-PATH-ID"
        pin = write_input(layout.basis, json_bytes({**layout.basis_document, field: value}))
    before = filesystem_snapshot(layout.sandbox)
    with pytest.raises(ValueError, match=f"^{reason}$"):
        if entry == "bootstrap":
            bootstrap(layout, pin)
        else:
            activate(layout, "c" * 64, basis_sha=pin)
    assert_unwritten(layout, observed, before)
    assert observed.issuer_summaries == []
    assert "verified_install" not in observed.reads


@pytest.mark.parametrize(("case", "type_", "reason"), [
    ("digest-mismatch", ValueError, "ledger_verified_document_sha256_mismatch"),
    ("wrong-schema", ValueError, "unsupported_ledger_document_schema"),
    ("extra-key", ValueError, "invalid_ledger_document_keys"),
    ("missing-tool-sha", ValueError, "invalid_ledger_document_keys"),
    ("missing-tool-commit", ValueError, "invalid_ledger_document_keys"),
    ("no-tool-pair", ValueError, "invalid_ledger_document_keys"),
    ("duplicate-key", ValueError, "duplicate_ledger_document_key"),
    ("bad-utf8", ValueError, "invalid_ledger_document_json"),
    ("bom", ValueError, "invalid_ledger_document_bytes"),
    ("false-temp-claim", ValueError, "invalid_ledger_temp_absent_checked"),
    ("integer-temp-claim", ValueError, "invalid_ledger_temp_absent_checked"),
    ("bool-root-dev", ValueError, "invalid_ledger_integer"),
    ("short-tool-sha", ValueError, "invalid_ledger_sha256"),
    ("bad-tool-commit", ValueError, "invalid_ledger_git_commit"),
    ("bad-activation-id", ValueError, "invalid_ledger_activation_decision_id"),
    ("mode", PermissionError, "ledger_verified_entry_type_owner_or_mode_mismatch"),
    ("symlink", OSError, None),
])
def test_public_activation_rejects_non_strict_summary(layout, installed, observed, case, type_, reason):
    edits = {
        "wrong-schema": {"schema": "elp-calibration-ledger-verified-install/v2"},
        "extra-key": {"unapproved": True},
        "false-temp-claim": {"temp_absent_checked": False},
        "integer-temp-claim": {"temp_absent_checked": 1},
        "bool-root-dev": {"root_dev": True},
        "short-tool-sha": {"tool_sha256": "aa"},
        "bad-tool-commit": {"tool_git_commit": "z" * 40},
        "bad-activation-id": {"activation_decision_id": PATH_ID},
    }
    missing = {
        "missing-tool-sha": ("tool_sha256",),
        "missing-tool-commit": ("tool_git_commit",),
        "no-tool-pair": ("tool_sha256", "tool_git_commit"),
    }
    document = {**installed, **edits.get(case, {})}
    for key in missing.get(case, ()):
        del document[key]
    raw = json_bytes(document)
    if case == "duplicate-key":
        raw = raw.replace(b"{", b'{"temp_absent_checked": true,', 1)
    elif case == "bad-utf8":
        raw += b"\xff"
    elif case == "bom":
        raw = b"\xef\xbb\xbf" + raw
    pin = write_input(layout.summary, raw)
    if case == "digest-mismatch":
        # JSON상 같은 의미라도 검토한 원본 바이트가 다르면 거부해야 한다.
        layout.summary.write_bytes(raw + b" ")
    elif case == "mode":
        layout.summary.chmod(0o640)
    elif case == "symlink":
        target = layout.summary.with_name("summary-target.json")
        layout.summary.rename(target)
        layout.summary.symlink_to(target.name)

    before = filesystem_snapshot(layout.sandbox)
    with pytest.raises(type_, match=None if reason is None else f"^{reason}$"):
        activate(layout, pin)
    assert_unwritten(layout, observed, before)
    assert observed.issuer_summaries == []


@pytest.mark.parametrize(("field", "reason"), [
    ("root_path", "ledger_verified_install_path_decision_mismatch"),
    ("config_path", "ledger_verified_install_path_decision_mismatch"),
    ("path_decision_id", "ledger_verified_install_path_decision_mismatch"),
    ("activation_decision_id", "ledger_verified_install_decision_id_mismatch"),
    ("activation_argument", "ledger_verified_install_decision_id_mismatch"),
])
def test_public_activation_checks_summary_decision_bindings(layout, installed, observed, field, reason):
    changed = {
        "root_path": str(layout.root.with_name("other-ledger")),
        "config_path": str(layout.config.with_name("other.json")),
        "path_decision_id": "OTHER-PATH-ID",
        "activation_decision_id": OTHER_ACT_ID,
    }
    document = installed if field == "activation_argument" else {**installed, field: changed[field]}
    pin = write_input(layout.summary, json_bytes(document))
    before = filesystem_snapshot(layout.sandbox)
    with pytest.raises(ValueError, match=f"^{reason}$"):
        activate(layout, pin, decision_id=OTHER_ACT_ID if field == "activation_argument" else ACT_ID)
    assert_unwritten(layout, observed, before)
    assert observed.issuer_summaries == []


@pytest.mark.parametrize(("case", "reason"), [
    ("summary-config-sha", "ledger_verified_document_sha256_mismatch"),
    ("summary-record-sha", "ledger_config_binding_mismatch"),
    ("summary-dev", "ledger_root_identity_mismatch"),
    ("summary-ino", "ledger_root_identity_mismatch"),
    ("on-disk-config", "ledger_verified_document_sha256_mismatch"),
    ("on-disk-record", "ledger_verified_document_sha256_mismatch"),
    ("on-disk-root", "ledger_root_identity_mismatch"),
])
def test_public_activation_rechecks_current_bootstrap(layout, installed, observed, case, reason):
    document = {**installed}
    if case == "on-disk-root":
        original = layout.root.with_name("previous-ledger")
        layout.root.rename(original)
        layout.root.mkdir(mode=0o700)
        write_input(layout.record, (original / layout.record.name).read_bytes())
    elif case.startswith("on-disk-"):
        changed = layout.config if case == "on-disk-config" else layout.record
        changed.write_bytes(changed.read_bytes() + b" ")
    elif case.endswith("-sha"):
        key = "config_sha256" if case == "summary-config-sha" else "record_sha256"
        document[key] = "e" * 64
    else:
        key = "root_dev" if case == "summary-dev" else "root_ino"
        document[key] += 1
    pin = write_input(layout.summary, json_bytes(document))
    before = filesystem_snapshot(layout.sandbox)

    assert_activation_failure(activate(layout, pin), "verify_installed_bootstrap")

    assert observed.verification_errors == [reason]
    assert_unwritten(layout, observed, before)


@pytest.mark.parametrize("location", ["root", "config-parent"])
def test_current_temps_reject_even_after_independent_true_claim(layout, installed, observed, location):
    pin = write_input(layout.summary, json_bytes(installed))
    directory = layout.root if location == "root" else layout.config.parent
    write_input(directory / ".ledger-after-independent-check.tmp", b"synthetic retained bytes")
    before = filesystem_snapshot(layout.sandbox)

    assert_activation_failure(activate(layout, pin), "verify_installed_bootstrap")

    assert observed.verification_errors == ["ledger_bootstrap_temp_present"]
    assert observed.reads.count("record") == 1
    assert_unwritten(layout, observed, before)


@pytest.mark.parametrize(("field", "wrong"), [("tool_sha256", "d" * 64), ("tool_git_commit", "d" * 40)])
def test_public_activation_rejects_each_tool_mismatch_on_same_verified_record(layout, installed, observed,
                                                                             field, wrong):
    pin = write_input(layout.summary, json_bytes({**installed, field: wrong}))
    before = filesystem_snapshot(layout.sandbox)

    assert_activation_failure(activate(layout, pin), "verify_installed_bootstrap")

    assert observed.issuer_summaries[0][field] == wrong
    assert observed.verification_errors == ["ledger_bootstrap_tool_binding_mismatch"]
    assert observed.events == ["record-read", "verified-install"]
    assert observed.reads.count("record") == 1
    assert observed.verified_records[0] is observed.parsed_records[0]
    assert_unwritten(layout, observed, before)


def call_legacy_issuer(layout, installed, tool_fields):
    """검증 요약 adapter를 거치지 않는 B5 레거시 호출 경계를 따로 실행한다."""
    summary = {key: installed[key] for key in (
        "root_path", "config_path", "root_dev", "root_ino", "config_sha256", "record_sha256", "path_decision_id",
        *tool_fields,
    )}
    return issuer.issue_activation(
        {**summary, "status": "installed_unverified"},
        {
            "activation_path": str(layout.activation), "locator_path": str(layout.locator),
            "decision_id": ACT_ID, "verified_at_utc": "2026-11-20T12:00:00Z",
        },
        code_root=str(layout.code),
        protected_sets={key: layout.decision_document[key] for key in PROTECTION_KEYS},
    )


@pytest.mark.parametrize("present", ["tool_sha256", "tool_git_commit"])
def test_legacy_issuer_rejects_exactly_one_tool_expectation(layout, installed, observed, present):
    before = filesystem_snapshot(layout.sandbox)

    assert_activation_failure(call_legacy_issuer(layout, installed, (present,)), "validate_request")

    assert observed.reads == []
    assert_unwritten(layout, observed, before)


def test_legacy_issuer_supports_both_omitted_only_on_legacy_api(layout, installed, observed):
    result = call_legacy_issuer(layout, installed, ())

    assert_issued(layout, result, installed)
    assert set(observed.issuer_summaries[0]).isdisjoint({"tool_sha256", "tool_git_commit"})
    assert observed.events == ["record-read", "verified-install", layout.activation.name, layout.locator.name]


@pytest.mark.parametrize("existing", ["activation", "locator"])
def test_activation_preserves_existing_outputs_before_either_install(layout, installed, observed, existing):
    pin = write_input(layout.summary, json_bytes(installed))
    write_input(getattr(layout, existing), b"synthetic file already present")
    before = filesystem_snapshot(layout.sandbox)

    assert_activation_failure(activate(layout, pin), f"check_{existing}_absent")

    assert_unwritten(layout, observed, before)


def test_activation_replay_preserves_both_issued_files(layout, installed, observed):
    pin = write_input(layout.summary, json_bytes(installed))
    assert_issued(layout, activate(layout, pin), installed)
    assert observed.writes == [layout.activation.name, layout.locator.name]
    observed.writes.clear()
    before = filesystem_snapshot(layout.sandbox)

    assert_activation_failure(activate(layout, pin), "check_activation_absent")

    assert_unwritten(layout, observed, before)

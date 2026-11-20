"""A5 운영자 검증 경계의 독립 합성 파일시스템 시험이다."""

from dataclasses import dataclass
from hashlib import sha256
import importlib
import json
import os
from pathlib import Path
import stat
from types import SimpleNamespace

import pytest

from scripts import resource_calibration_ledger as common
from scripts import resource_calibration_ledger_loader as loader


_TRUST_FILE = "deploy/calibration-trust.json"
_OUTPUT_KEYS = {"basis_attestation", "deployment_trust", "path_decision", "trust_copy_sha256"}


def _api(name):
    """미구현 단계에서는 공개 API 이름을 명시하는 assertion을 낸다."""
    module_name = "scripts.resource_calibration_ledger_operator"
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as error:
        if error.name != module_name:
            raise
        module = None
    function = getattr(module, name, None)
    assert callable(function), f"A5 운영자 구성 요소 API 누락: {name}"
    return function


def _json(document):
    """구현 인코더와 독립적인 원본 JSON 바이트를 만든다."""
    return (json.dumps(document, ensure_ascii=False) + "\n").encode()


def _write(path, raw, mode=0o600):
    """합성 파일에 시험 대상 바이트와 권한을 지정한다."""
    path.write_bytes(raw)
    path.chmod(mode)


@dataclass
class Inputs:
    root: Path
    code: Path
    basis_path: Path
    decision_path: Path
    basis: dict
    trust: dict
    decision: dict

    @property
    def trust_path(self):
        """고정 checkout 상대 경로를 반환한다."""
        return self.code / _TRUST_FILE

    def pin_basis(self):
        """시험 준비자가 기록한 증명 바이트와 외부 기대 SHA를 만든다."""
        raw = _json(self.basis)
        _write(self.basis_path, raw)
        return sha256(raw).hexdigest()

    def expected(self, digest):
        """공개 계약에 명시된 네 문서 결과 필드를 구성한다."""
        return dict(basis_attestation=self.basis, deployment_trust=self.trust,
                    path_decision=self.decision, trust_copy_sha256=digest)

    def deployment(self, digest):
        """합성 pin의 고정 trust key에 공급값을 넣는다."""
        return {"code_root": str(self.code), "files_sha256": {_TRUST_FILE: digest}}


@pytest.fixture
def inputs(tmp_path):
    """실제 운영 위치와 분리한 디렉터리에 독립 증명과 배포 사본을 둔다."""
    code = tmp_path / "checkout"
    state = tmp_path / "ledger-namespace"
    attest = tmp_path / "independent-basis"
    for directory in (code, code / "deploy", state, attest):
        directory.mkdir(mode=0o700)
    decision = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": "synthetic-A5",
        "decided_at_utc": "2026-11-20T00:00:00Z",
        "root_path": str(state / "root"),
        "config_path": str(state / "config.json"),
        "activation_path": str(state / "activation.json"),
        "locator_path": str(state / "locator.json"),
        "protected_checkout_roots": [str(code)],
        "protected_lake_roots": [str(code / "lake")],
        "hermes_cache_roots": [str(tmp_path / "cache")],
        "temp_roots": [str(tmp_path / "temp")],
        "lake_root_source": {"env_file": str(code / ".env"), "anchor_dir": str(code), "raw_value": "lake"},
    }
    decision_path = attest / "decision.json"
    raw = _json(decision)
    _write(decision_path, raw)
    triple = {"path_decision_path": str(decision_path), "path_decision_sha256": sha256(raw).hexdigest(),
              "locator_path": decision["locator_path"]}
    trust = {"schema": "elp-calibration-trust/v1", **triple}
    trust_raw = _json(trust)
    _write(code / _TRUST_FILE, trust_raw, 0o644)
    # 단계별 SHA: 준비는 증명의 기존 trust SHA, 발급 입력은 deployment의 고정 trust key SHA.
    basis = {"schema": "elp-calibration-project-basis/v1", "decision_id": decision["decision_id"], **triple,
             "expected_trust_copy_sha256": sha256(trust_raw).hexdigest()}
    return Inputs(tmp_path, code, attest / "basis.json", decision_path, basis, trust, decision)


def test_basis_parser_dependency(inputs):
    """A 소유의 공통 파서가 확정된 kind와 실제 JSON을 처리하는지 확인한다."""
    try:
        parsed = common.parse_document("basis_attestation", _json(inputs.basis))
    except ValueError as error:
        pytest.fail(f"A5 공통 parser 의존성 실패: {error}")
    assert parsed == inputs.basis


def test_basis_reads_exact_pinned_readonly_document(inputs):
    """정확한 파일을 읽고 원본 바이트나 권한을 바꾸지 않는다."""
    pin = inputs.pin_basis()
    raw = inputs.basis_path.read_bytes()
    result = _api("load_basis_attestation")(str(inputs.basis_path), pin)
    assert result == inputs.basis
    assert inputs.basis_path.read_bytes() == raw
    assert stat.S_IMODE(inputs.basis_path.stat().st_mode) == 0o600


@pytest.mark.parametrize("mode", [0o644, 0o640, 0o400, 0o700, 0o4600])
def test_basis_requires_exact_file_mode(inputs, mode):
    """배포 사본용 마스크가 증명 파일의 정확한 권한 검사를 대체할 수 없다."""
    pin = inputs.pin_basis()
    inputs.basis_path.chmod(mode)
    with pytest.raises(PermissionError):
        _api("load_basis_attestation")(str(inputs.basis_path), pin)
    assert stat.S_IMODE(inputs.basis_path.stat().st_mode) == mode


@pytest.mark.parametrize("part", ["path", "sha"])
def test_basis_requires_both_arguments(inputs, part):
    """증명 파일 경로와 외부 기대 SHA를 각각 생략할 수 없다."""
    pin = inputs.pin_basis()
    args = {"path": str(inputs.basis_path), "expected_sha256": pin}
    del args["path" if part == "path" else "expected_sha256"]
    with pytest.raises(TypeError):
        _api("load_basis_attestation")(**args)


@pytest.mark.parametrize("bad_pin", [None, "", "A" * 64, "g" * 64, "0" * 63])
def test_basis_rejects_invalid_digest_before_open(inputs, monkeypatch, bad_pin):
    """잘못된 기대 SHA는 경로를 열기 전에 거부한다."""
    load = _api("load_basis_attestation")
    with monkeypatch.context() as patch:
        patch.setattr(os, "open", lambda *args, **kwargs: pytest.fail("invalid digest reached open"))
        with pytest.raises(ValueError):
            load(str(inputs.basis_path), bad_pin)


@pytest.mark.parametrize("kind", ["symlink", "ancestor_symlink", "fifo", "missing", "writable_parent"])
def test_basis_rejects_filesystem_boundary_violation(inputs, monkeypatch, kind):
    """실제 링크, FIFO와 쓰기 가능 부모는 검증 전에 거부한다."""
    load = _api("load_basis_attestation")
    pin = inputs.pin_basis()
    path = inputs.basis_path
    if kind in ("symlink", "fifo", "missing"):
        original = path.rename(path.with_name("original.json"))
        if kind == "symlink":
            path.symlink_to(original)
        if kind == "fifo":
            os.mkfifo(path, 0o600)
    elif kind == "ancestor_symlink":
        alias = inputs.root / "alias"
        alias.symlink_to(path.parent, target_is_directory=True)
        path = alias / path.name
    else:
        path.parent.chmod(0o720)

    opened = os.open

    def check_fifo_open(name, flags, *args, **kwargs):
        """FIFO를 실제로 열기 전에 nonblock 플래그를 관측한다."""
        if kind == "fifo" and name == path.name:
            assert flags & os.O_NONBLOCK
        return opened(name, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", check_fifo_open)
        with pytest.raises(OSError):
            load(str(path), pin)
    if kind == "fifo":
        assert stat.S_ISFIFO(path.lstat().st_mode)


@pytest.mark.parametrize("entry", ["file", "parent"])
@pytest.mark.parametrize("uid", [0, 2**30])
def test_basis_rejects_noncurrent_fstat_owner(inputs, monkeypatch, entry, uid):
    """합성 fstat 관측으로 소유 조건을 시험하며 실제 소유권은 건드리지 않는다."""
    load = _api("load_basis_attestation")
    pin = inputs.pin_basis()
    target = inputs.basis_path if entry == "file" else inputs.basis_path.parent
    target_info = target.stat()
    original = os.fstat
    observed = []

    def foreign_owner(fd):
        """지정한 inode만 현재 uid와 다른 것으로 관측시킨다."""
        info = original(fd)
        if (info.st_dev, info.st_ino) == (target_info.st_dev, target_info.st_ino):
            observed.append(fd)
            return SimpleNamespace(st_mode=info.st_mode, st_uid=uid if uid != os.getuid() else 1)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", foreign_owner)
        with pytest.raises(PermissionError):
            load(str(inputs.basis_path), pin)
    assert len(observed) == 1
    assert target.stat().st_uid == os.getuid()


@pytest.mark.parametrize(
    ("defect", "reason"),
    [("bom", "document_bytes"), ("duplicate", "duplicate"),
     ("extra", "document_keys"), ("wrong_schema", "document_schema")],
)
def test_basis_pin_does_not_replace_strict_parsing(inputs, defect, reason):
    """정확한 외부 SHA라도 승인된 JSON 형식만 수락한다."""
    raw = _json(inputs.basis)
    if defect == "bom":
        raw = b"\xef\xbb\xbf" + raw
    elif defect == "duplicate":
        raw = b'{"decision_id":"duplicate",' + raw[1:]
    elif defect == "extra":
        raw = _json(dict(inputs.basis, extra=True))
    else:
        raw = _json(dict(inputs.basis, schema="elp-calibration-project-basis/v2"))
    _write(inputs.basis_path, raw)
    with pytest.raises(ValueError, match=reason):
        _api("load_basis_attestation")(str(inputs.basis_path), sha256(raw).hexdigest())


def test_basis_metadata_read_pin_and_parse_use_same_fd_bytes(inputs, monkeypatch):
    """fstat, EOF를 포함한 read, SHA 및 parser에 전달한 바이트를 관측한다."""
    load = _api("load_basis_attestation")
    source = inputs.basis_path
    pin = inputs.pin_basis()
    raw = source.read_bytes()
    opened, fstat, read, parse, hash_bytes = os.open, os.fstat, os.read, common.parse_document, common.sha256
    fds = []
    events = []

    def observed_open(name, flags, *args, **kwargs):
        """증명 파일 FD와 읽기 전용 플래그를 관측한다."""
        fd = opened(name, flags, *args, **kwargs)
        if name == source.name:
            assert flags & os.O_ACCMODE == os.O_RDONLY
            assert flags & os.O_NOFOLLOW and flags & os.O_CLOEXEC
            assert kwargs["dir_fd"] is not None
            fds.append(fd)
        return fd

    def observed_stat(fd):
        """증명 파일 정보의 관측 FD를 기록한다."""
        if fd in fds:
            events.append(("fstat", fd))
        return fstat(fd)

    def observed_read(fd, size):
        """같은 FD에서 읽힌 바이트와 EOF를 기록한다."""
        chunk = read(fd, size)
        events.append(("read", fd, chunk))
        return chunk

    def observed_sha(value):
        """SHA에 전달한 바이트를 기록한다."""
        events.append(("sha", value))
        return hash_bytes(value)

    def observed_parse(kind, value):
        """파서 종류와 검증 바이트를 기록하고 공통 파서를 실행한다."""
        events.append(("parse", kind, value))
        return parse(kind, value)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observed_open)
        patch.setattr(os, "fstat", observed_stat)
        patch.setattr(os, "read", observed_read)
        patch.setattr(common, "sha256", observed_sha)
        patch.setattr(common, "parse_document", observed_parse)
        with pytest.raises(ValueError, match="sha256_mismatch"):
            load(str(source), "0" * 64)
        assert len(fds) == 1
        fd = fds.pop()
        assert events == [("fstat", fd), ("read", fd, raw), ("read", fd, b""),
                          ("fstat", fd), ("sha", raw)]
        events.clear()
        assert load(str(source), pin) == inputs.basis
    assert len(fds) == 1
    fd = fds[0]
    assert events == [("fstat", fd), ("read", fd, raw), ("read", fd, b""),
                      ("fstat", fd), ("sha", raw), ("parse", "basis_attestation", raw)]


def test_basis_preserves_primary_read_error_and_closes_every_fd(inputs, monkeypatch):
    """읽기와 정리 오류가 함께 나도 일차 객체와 모든 FD 정리 기록을 확인한다."""
    load = _api("load_basis_attestation")
    pin = inputs.pin_basis()
    opened, close = os.open, os.close
    active = {}
    first = OSError("synthetic read failure")

    def track_open(name, flags, *args, **kwargs):
        """열린 FD를 등록한다."""
        fd = opened(name, flags, *args, **kwargs)
        assert fd not in active
        active[fd] = name
        return fd

    def fail_read(fd, size):
        """실제 증명 FD에서 일차 오류를 주입한다."""
        assert active[fd] == inputs.basis_path.name
        raise first

    def track_close(fd):
        """실제 close를 하고 증명 FD에서 정리 오류를 보고한다."""
        name = active.pop(fd)
        close(fd)
        if name == inputs.basis_path.name:
            raise RuntimeError("synthetic cleanup failure")

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", track_open)
        patch.setattr(os, "read", fail_read)
        patch.setattr(os, "close", track_close)
        with pytest.raises(OSError) as caught:
            load(str(inputs.basis_path), pin)
    assert caught.value is first
    assert caught.value.ledger_io_state["cleanup_error_types"] == ["RuntimeError"]
    assert active == {}


def _tree_snapshot(root):
    """읽기 전용 호출 전후의 이름, mode, 바이트를 비교한다."""
    return {p.relative_to(root): (p.lstat().st_mode, p.read_bytes() if p.is_file() else None)
            for p in root.rglob("*")}


def test_preparation_returns_four_verified_inputs_readonly(inputs):
    """준비 단계는 증명에 고정된 digest로 네 필드를 읽기 전용 검증한다."""
    pin = inputs.pin_basis()
    before = _tree_snapshot(inputs.root)
    result = _api("load_preparation_inputs")(str(inputs.code), str(inputs.basis_path), pin)
    assert result.keys() == _OUTPUT_KEYS
    assert result == inputs.expected(inputs.basis["expected_trust_copy_sha256"])
    assert _tree_snapshot(inputs.root) == before


@pytest.mark.parametrize("part", ["basis_path", "basis_sha256"])
@pytest.mark.parametrize("absent", ["omitted", "none"])
def test_preparation_requires_both_basis_arguments(inputs, part, absent):
    """준비 공개 경계에서 두 입력을 실제로 요구한다."""
    pin = inputs.pin_basis()
    args = dict(code_root=str(inputs.code), basis_path=str(inputs.basis_path), basis_sha256=pin)
    if absent == "omitted":
        del args[part]
    else:
        args[part] = None
    with pytest.raises(TypeError if absent == "omitted" else ValueError):
        _api("load_preparation_inputs")(**args)


def test_preparation_rejects_new_whitespace_bytes_with_same_tuple(inputs):
    """같은 증명 tuple이어도 준비는 기존 배포 사본 SHA를 계속 요구한다."""
    pin = inputs.pin_basis()
    inputs.trust_path.write_bytes(b"  " + inputs.trust_path.read_bytes())
    with pytest.raises(ValueError, match="sha256_mismatch"):
        _api("load_preparation_inputs")(str(inputs.code), str(inputs.basis_path), pin)


def test_preparation_checks_pinned_tuple_before_opening_decision(inputs, monkeypatch):
    """준비용 SHA가 맞아도 독립 tuple 불일치에서 결정 파일 열기를 차단한다."""
    inputs.basis["path_decision_path"] = str(inputs.decision_path.with_name("old.json"))
    pin = inputs.pin_basis()
    opened = os.open

    def observe(name, flags, *args, **kwargs):
        """결정 파일에 도달하면 검증 순서 위반을 표시한다."""
        assert name != inputs.decision_path.name
        return opened(name, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe)
        with pytest.raises(ValueError, match="project_binding_mismatch"):
            _api("load_preparation_inputs")(str(inputs.code), str(inputs.basis_path), pin)


def test_preparation_rejects_basis_decision_id_different_from_real_path_decision(inputs):
    """증명과 사본의 tuple이 같아도 실제 결정 문서의 ID와 대조한다."""
    inputs.basis["decision_id"] = "synthetic-wrong-id"
    pin = inputs.pin_basis()
    with pytest.raises(ValueError, match="decision_id_mismatch"):
        _api("load_preparation_inputs")(str(inputs.code), str(inputs.basis_path), pin)


def test_preparation_does_not_search_for_trust_copy(inputs):
    """고정 경로의 파일이 없으면 checkout 내 다른 후보를 읽지 않는다."""
    pin = inputs.pin_basis()
    moved = inputs.trust_path.rename(inputs.code / "calibration-trust.json")
    with pytest.raises(FileNotFoundError):
        _api("load_preparation_inputs")(str(inputs.code), str(inputs.basis_path), pin)
    assert moved.is_file()


@pytest.mark.parametrize("part", ["expected_sha", "project_basis"])
def test_preparation_loader_and_helper_keep_required_inputs(inputs, part):
    """준비 공개 함수와 하위 로더에서 생략과 명시적 None을 거부한다."""
    digest = inputs.basis["expected_trust_copy_sha256"]
    project_basis = {key: inputs.basis[key] for key in ("path_decision_path", "path_decision_sha256", "locator_path")}
    fields = dict(expected_sha=digest, project_basis=project_basis)
    missing = {key: value for key, value in fields.items() if key != part}
    empty = dict(fields, **{part: None})
    public_names = {"expected_sha": "expected_trust_sha256", "project_basis": "project_basis"}
    with pytest.raises(TypeError):
        loader.load_preparation_context(str(inputs.code), **{public_names[k]: v for k, v in missing.items()})
    with pytest.raises(ValueError):
        loader.load_preparation_context(str(inputs.code), **{public_names[k]: v for k, v in empty.items()})
    with loader._LoadAttempt() as (held, state):
        with pytest.raises(TypeError):
            loader._load_context(str(inputs.code), **missing, held=held, state=state)
    with pytest.raises(ValueError):
        with loader._LoadAttempt() as (held, state):
            loader._load_context(str(inputs.code), **empty, held=held, state=state)


def test_issuance_accepts_new_whitespace_bytes_with_same_tuple_readonly(inputs):
    """발급 입력은 같은 기준의 새 사본 바이트를 고정 pin으로 검증한다."""
    pin = inputs.pin_basis()
    fresh_raw = b"  " + inputs.trust_path.read_bytes()
    fresh_digest = sha256(fresh_raw).hexdigest()
    inputs.trust_path.write_bytes(fresh_raw)
    old_digest = inputs.basis["expected_trust_copy_sha256"]
    assert fresh_digest != old_digest
    deployment = inputs.deployment(fresh_digest)
    before = _tree_snapshot(inputs.root)
    load = _api("load_issuance_inputs")
    with pytest.raises(ValueError, match="sha256_mismatch"):
        load(str(inputs.code), str(inputs.basis_path), pin, inputs.deployment(old_digest))
    result = load(str(inputs.code), str(inputs.basis_path), pin, deployment)
    assert result.keys() == _OUTPUT_KEYS
    assert result == inputs.expected(fresh_digest)
    assert deployment == inputs.deployment(fresh_digest)
    assert _tree_snapshot(inputs.root) == before


@pytest.mark.parametrize("part", ["basis_path", "basis_sha256"])
@pytest.mark.parametrize("absent", ["omitted", "none"])
def test_issuance_requires_both_basis_arguments(inputs, part, absent):
    """발급 입력에서도 경로와 외부 SHA가 모두 필수다."""
    args = dict(
        code_root=str(inputs.code), basis_path=str(inputs.basis_path), basis_sha256=inputs.pin_basis(),
        deployment=inputs.deployment(inputs.basis["expected_trust_copy_sha256"]),
    )
    if absent == "omitted":
        del args[part]
    else:
        args[part] = None
    with pytest.raises(TypeError if absent == "omitted" else ValueError):
        _api("load_issuance_inputs")(**args)


@pytest.mark.parametrize("field", ["path_decision_path", "path_decision_sha256", "locator_path", "all"])
def test_issuance_rejects_changed_tuple_even_with_new_pin(inputs, field):
    """새 사본과 유효한 새 SHA로 기존 독립 기준을 바꿀 수 없다."""
    pin = inputs.pin_basis()
    decision_path = inputs.decision_path.with_name("different-decision.json")
    decision = dict(
        inputs.decision, decision_id="synthetic-new-id", locator_path=inputs.decision["locator_path"] + "-new",
    )
    decision_raw = _json(decision)
    _write(decision_path, decision_raw)
    changes = {"path_decision_path": str(decision_path), "path_decision_sha256": sha256(decision_raw).hexdigest(),
               "locator_path": decision["locator_path"]}
    trust = dict(inputs.trust, **(changes if field == "all" else {field: changes[field]}))
    raw = _json(trust)
    inputs.trust_path.write_bytes(raw)
    deployment = inputs.deployment(sha256(raw).hexdigest())
    with pytest.raises(ValueError, match="project_binding_mismatch"):
        _api("load_issuance_inputs")(str(inputs.code), str(inputs.basis_path), pin, deployment)


def test_issuance_rejects_basis_decision_id_different_from_real_path_decision(inputs):
    """사본 tuple이 같아도 결정 파일을 읽어 서로 다른 ID를 거부한다."""
    inputs.basis["decision_id"] = "synthetic-wrong-id"
    pin = inputs.pin_basis()
    with pytest.raises(ValueError, match="decision_id_mismatch"):
        _api("load_issuance_inputs")(
            str(inputs.code), str(inputs.basis_path), pin, inputs.deployment(inputs.basis["expected_trust_copy_sha256"]),
        )


@pytest.mark.parametrize("case", ["type", "absent_pin", "wrong_key", "bad_pin", "wrong_root", "wrong_files", "wrong_name"])
def test_issuance_uses_only_fixed_trust_location_and_digest(inputs, case):
    """잘못된 deployment 구조, 고정 key 및 고정 위치의 누락을 거부한다."""
    pin = inputs.pin_basis()
    digest = inputs.basis["expected_trust_copy_sha256"]
    deployment = inputs.deployment(digest)
    if case == "type":
        deployment = [deployment]
    elif case == "absent_pin":
        deployment["files_sha256"].clear()
    elif case == "wrong_key":
        deployment["files_sha256"] = {"other-file": digest}
    elif case == "bad_pin":
        deployment["files_sha256"][_TRUST_FILE] = digest.upper()
    elif case == "wrong_root":
        deployment["code_root"] += "-elsewhere"
    elif case == "wrong_files":
        deployment["files_sha256"] = [_TRUST_FILE, digest]
    elif case == "wrong_name":
        inputs.trust_path.rename(inputs.code / "calibration-trust.json")
    with pytest.raises(FileNotFoundError if case == "wrong_name" else ValueError):
        _api("load_issuance_inputs")(str(inputs.code), str(inputs.basis_path), pin, deployment)


def test_issuance_returns_verified_digest_despite_input_mutation_and_later_bytes(inputs, monkeypatch):
    """반환 SHA는 검증 중 기록한 값이며 외부 dict나 close 후 파일과 독립이다."""
    load = _api("load_issuance_inputs")
    pin = inputs.pin_basis()
    raw = b" " + inputs.trust_path.read_bytes()
    inputs.trust_path.write_bytes(raw)
    digest = sha256(raw).hexdigest()
    deployment = inputs.deployment(digest)
    files = deployment["files_sha256"]
    later_raw = b"\n" + raw
    opened, read, closed = os.open, os.read, os.close
    active = set()
    observations = []

    def observe_open(name, flags, *args, **kwargs):
        """고정 사본을 처음 여는 시점에 외부 pin dict를 변경한다."""
        fd = opened(name, flags, *args, **kwargs)
        if name == inputs.trust_path.name:
            observations.append(("open", fd))
            active.add(fd)
            files[_TRUST_FILE] = sha256(later_raw).hexdigest()
            deployment["files_sha256"] = {}
        return fd

    def observe_read(fd, size):
        """검증이 실제 사본 FD에서 읽은 바이트와 EOF를 기록한다."""
        chunk = read(fd, size)
        if fd in active:
            observations.append(("read", fd, chunk))
        return chunk

    def replace_after_close(fd):
        """사본 FD가 닫힌 뒤 의도적으로 다른 원본을 합성 파일에 쓴다."""
        closed(fd)
        if fd in active:
            active.remove(fd)
            observations.append(("close", fd))
            inputs.trust_path.write_bytes(later_raw)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe_open)
        patch.setattr(os, "read", observe_read)
        patch.setattr(os, "close", replace_after_close)
        result = load(str(inputs.code), str(inputs.basis_path), pin, deployment)
    assert result == inputs.expected(digest)
    assert result["trust_copy_sha256"] != files[_TRUST_FILE]
    fd = observations[0][1]
    assert observations == [("open", fd), ("read", fd, raw), ("read", fd, b""), ("close", fd)]
    assert active == set()
    assert inputs.trust_path.read_bytes() == later_raw

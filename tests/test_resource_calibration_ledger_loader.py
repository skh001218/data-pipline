import copy
import errno
import hashlib
import importlib
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path

import pytest


_MODULE = "scripts.resource_calibration_ledger_loader"
_TRUST_FILE = "deploy/calibration-trust.json"
_TARGETS = ("root_path", "config_path", "activation_path", "locator_path")
_PROTECTED = (
    "protected_checkout_roots",
    "protected_lake_roots",
    "hermes_cache_roots",
    "temp_roots",
)


def _api(name):
    try:
        module = importlib.import_module(_MODULE)
    except ModuleNotFoundError as error:
        if error.name != _MODULE:
            raise
        module = None
    function = getattr(module, name, None)
    assert callable(function), f"필수 loader API가 구현되어야 합니다: {name}"
    return function


def _json_bytes(document):
    # 공통 encoder 없이 직접 JSON을 만들어 원본 바이트와 기대 해시를 고정한다.
    return (json.dumps(document, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def _digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _write(path, raw, mode):
    path.write_bytes(raw)
    path.chmod(mode)


@dataclass
class Namespace:
    base: Path
    code: Path
    decision_path: Path
    decision: dict
    trust: dict
    basis: dict

    @property
    def trust_path(self):
        return self.code / _TRUST_FILE

    @property
    def trust_pin(self):
        return _digest(_json_bytes(self.trust))

    def update_decision(self):
        raw = _json_bytes(self.decision)
        _write(self.decision_path, raw, 0o600)
        self.trust.update(
            path_decision_sha256=_digest(raw), locator_path=self.decision["locator_path"]
        )
        self.basis.update(self.trust_tuple())
        _write(self.trust_path, _json_bytes(self.trust), 0o644)

    def trust_tuple(self):
        return {
            "path_decision_path": self.trust["path_decision_path"],
            "path_decision_sha256": self.trust["path_decision_sha256"],
            "locator_path": self.trust["locator_path"],
        }

    def deployment(self, code=None):
        return {
            "code_root": str(self.code if code is None else code),
            "files_sha256": {_TRUST_FILE: self.trust_pin},
        }

    def expected_context(self):
        return {"deployment_trust": self.trust, "path_decision": self.decision}


@pytest.fixture
def namespace(tmp_path):
    # 모든 파일은 pytest가 제공한 합성 namespace 안에만 둔다.
    code = tmp_path / "checkout"
    code.mkdir(mode=0o700)
    (code / "deploy").mkdir(mode=0o700)
    (tmp_path / "project-basis").mkdir(mode=0o700)
    decision_path = tmp_path / "project-basis" / "decision.json"
    targets = {}
    for key in _TARGETS:
        parent = tmp_path / "synthetic-targets" / key
        parent.mkdir(parents=True, mode=0o700)
        targets[key] = str(parent / "candidate")
    checkout = tmp_path / "other-checkout"
    decision = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": "합성-기준-1",
        "decided_at_utc": "2026-11-20T01:02:03Z",
        **targets,
        "protected_checkout_roots": [str(checkout)],
        "protected_lake_roots": [str(checkout / "lake")],
        "hermes_cache_roots": [str(tmp_path / "protected-cache")],
        "temp_roots": [str(tmp_path / "protected-temp")],
        "lake_root_source": {
            "env_file": str(checkout / ".env"),
            "anchor_dir": str(checkout),
            "raw_value": "lake",
        },
    }
    trust = {
        "schema": "elp-calibration-trust/v1",
        "path_decision_path": str(decision_path),
    }
    data = Namespace(tmp_path, code, decision_path, decision, trust, {})
    data.update_decision()
    return data


def _decision(data):
    return _api("load_path_decision")(
        str(data.decision_path), _digest(_json_bytes(data.decision))
    )


def _context(data, phase, *, code=None, trust_pin=None, deployment=None, basis=None):
    code = data.code if code is None else code
    basis = data.basis if basis is None else basis
    if phase == "preparation":
        pin = data.trust_pin if trust_pin is None else trust_pin
        return _api("load_preparation_context")(str(code), pin, basis)
    receipt_deployment = data.deployment(code) if deployment is None else deployment
    return _api("load_execution_context")(str(code), receipt_deployment, basis)


@pytest.mark.parametrize("phase", ["standalone", "preparation", "execution"])
def test_loads_independently_encoded_documents_without_changing_inputs(namespace, phase):
    # 반환 문서 전체와 두 키의 정확한 일치, 입력 바이트와 모드의 보존을 함께 검사한다.
    files = (namespace.decision_path, namespace.trust_path)
    before = [(path.read_bytes(), path.stat().st_mode) for path in files]
    basis = copy.deepcopy(namespace.basis)
    deployment = namespace.deployment()
    deployment_before = copy.deepcopy(deployment)
    if phase == "standalone":
        assert _decision(namespace) == namespace.decision
    else:
        assert _context(namespace, phase, deployment=deployment) == namespace.expected_context()
    assert namespace.basis == basis
    assert deployment == deployment_before
    assert [(path.read_bytes(), path.stat().st_mode) for path in files] == before


_REJECTION = (OSError, ValueError, TypeError)
_PHASES = ["preparation", "execution"]


def _file_state(path):
    info = path.stat()
    return _digest(path.read_bytes()), info.st_mode, info.st_uid, info.st_ino


@pytest.mark.parametrize("mode", [0o644, 0o640, 0o400, 0o660, 0o700])
def test_decision_requires_exact_0600(namespace, mode):
    namespace.decision_path.chmod(mode)
    before = _file_state(namespace.decision_path)
    with pytest.raises(_REJECTION):
        _decision(namespace)
    assert _file_state(namespace.decision_path) == before


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("mode", [0o644, 0o600, 0o400])
def test_trust_accepts_the_permission_mask(namespace, phase, mode):
    namespace.trust_path.chmod(mode)
    before = _file_state(namespace.trust_path)
    assert _context(namespace, phase) == namespace.expected_context()
    assert _file_state(namespace.trust_path) == before


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("mode", [0o664, 0o666, 0o755, 0o646, 0o744])
def test_trust_rejects_outside_write_or_execute_bits(namespace, phase, mode):
    namespace.trust_path.chmod(mode)
    before = _file_state(namespace.trust_path)
    with pytest.raises(_REJECTION):
        _context(namespace, phase)
    assert _file_state(namespace.trust_path) == before


def _inode(info):
    return info.st_dev, info.st_ino


def _stat_with_uid(info, uid):
    fields = list(info)
    fields[stat.ST_UID] = uid
    return os.stat_result(
        fields,
        {key: getattr(info, key) for key in ("st_mtime_ns", "st_ctime_ns", "st_atime_ns")},
    )


def _observe_uid(monkeypatch, path, uid):
    # 실제 open/fstat은 유지하고 선택한 inode의 관측 UID만 바꾼다.
    inode = _inode(path.stat())
    fstat = os.fstat
    calls = []

    def observe(fd):
        info = fstat(fd)
        if _inode(info) == inode:
            calls.append(fd)
            return _stat_with_uid(info, uid)
        return info

    monkeypatch.setattr(os, "fstat", observe)
    return calls


@pytest.mark.parametrize(
    "entry", ["decision", "decision-parent", "trust", "checkout", "deploy"]
)
@pytest.mark.parametrize("uid_kind", ["foreign", "root"])
def test_checks_current_uid_on_the_exact_entries(namespace, monkeypatch, entry, uid_kind):
    uid = 0 if uid_kind == "root" else os.getuid() + 1
    if uid == os.getuid():
        pytest.skip("현재 UID가 root이면 root 소유는 현재 UID 소유와 같다")
    path = {
        "decision": namespace.decision_path,
        "decision-parent": namespace.decision_path.parent,
        "trust": namespace.trust_path,
        "checkout": namespace.code,
        "deploy": namespace.trust_path.parent,
    }[entry]
    calls = _observe_uid(monkeypatch, path, uid)
    with pytest.raises(_REJECTION):
        if entry.startswith("decision"):
            _decision(namespace)
        else:
            _context(namespace, "preparation")
    assert calls


def test_matching_root_uid_uses_the_same_owner_predicate(namespace, monkeypatch):
    fstat = os.fstat
    synthetic_inodes = {
        _inode(path.stat())
        for path in (
            namespace.decision_path, namespace.decision_path.parent,
            namespace.trust_path, namespace.trust_path.parent, namespace.code,
            *(Path(namespace.decision[key]).parent for key in _TARGETS),
        )
    }

    # 소유권을 변경하지 않고 현재 UID와 합성 항목의 관측 UID를 함께 0으로 둔다.
    def observe(fd):
        info = fstat(fd)
        return _stat_with_uid(info, 0) if _inode(info) in synthetic_inodes else info

    with monkeypatch.context() as patch:
        patch.setattr(os, "getuid", lambda: 0)
        patch.setattr(os, "fstat", observe)
        assert _decision(namespace) == namespace.decision
        assert _context(namespace, "preparation") == namespace.expected_context()


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("entry", ["checkout", "deploy"])
@pytest.mark.parametrize("mode", [0o770, 0o707])
def test_code_boundary_rejects_writable_parents(namespace, phase, entry, mode):
    path = namespace.code if entry == "checkout" else namespace.trust_path.parent
    path.chmod(mode)
    with pytest.raises(_REJECTION):
        _context(namespace, phase)
    assert stat.S_IMODE(path.stat().st_mode) == mode


@pytest.mark.parametrize("phase", _PHASES)
def test_checkout_ancestors_have_no_uid_or_write_mask_requirement(namespace, monkeypatch, phase):
    namespace.base.chmod(0o773)
    calls = _observe_uid(monkeypatch, namespace.base, os.getuid() + 1)
    assert _context(namespace, phase) == namespace.expected_context()
    assert calls
    assert stat.S_IMODE(namespace.base.stat().st_mode) == 0o773


@pytest.mark.parametrize("entry", ["decision", "decision-parent"])
def test_decision_rejects_a_real_symlink(namespace, entry):
    path = namespace.decision_path if entry == "decision" else namespace.decision_path.parent
    original = path.rename(path.with_name("original"))
    path.symlink_to(original, target_is_directory=entry != "decision")
    with pytest.raises(_REJECTION):
        _decision(namespace)
    assert path.is_symlink()
    retained = original if entry == "decision" else original / namespace.decision_path.name
    assert _digest(retained.read_bytes()) == namespace.trust["path_decision_sha256"]


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("entry", ["ancestor", "checkout", "deploy", "trust"])
def test_lexically_matching_project_still_rejects_real_symlinks(namespace, phase, entry):
    code = namespace.code
    if entry == "ancestor":
        path = namespace.base / "alias"
        path.symlink_to(namespace.base, target_is_directory=True)
        code = path / namespace.code.name
    else:
        path = {
            "checkout": namespace.code,
            "deploy": namespace.trust_path.parent,
            "trust": namespace.trust_path,
        }[entry]
        original = path.rename(path.with_name("original"))
        path.symlink_to(original, target_is_directory=entry != "trust")
    assert (code / _TRUST_FILE).samefile(namespace.trust_path)
    assert _digest((code / _TRUST_FILE).read_bytes()) == namespace.trust_pin
    with pytest.raises(_REJECTION):
        _context(namespace, phase, code=code)
    assert path.is_symlink()


@pytest.mark.parametrize("entry", ["decision", "trust"])
def test_rejects_a_real_fifo_without_blocking(namespace, monkeypatch, entry):
    path = namespace.decision_path if entry == "decision" else namespace.trust_path
    original = path.rename(path.with_name("original"))
    os.mkfifo(path, 0o600)
    open_file = os.open
    # 실패 구현이 FIFO를 블로킹 모드로 열면 정지 대신 시험에서 드러낸다.
    def guarded_open(name, flags, *args, **kwargs):
        if name in (path.name, str(path)):
            assert flags & os.O_NONBLOCK
        return open_file(name, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", guarded_open)
        with pytest.raises(_REJECTION):
            if entry == "decision":
                _decision(namespace)
            else:
                _context(namespace, "execution")
    assert stat.S_ISFIFO(path.lstat().st_mode)
    assert original.is_file()


@pytest.mark.parametrize("case", ["missing", "mismatch", "syntax", "upper"])
def test_preparation_requires_an_external_valid_pin(namespace, case):
    if case == "missing":
        with pytest.raises(TypeError):
            _api("load_preparation_context")(str(namespace.code), project_basis=namespace.basis)
        return
    pin = {"mismatch": "0" * 64, "syntax": "z" * 64, "upper": namespace.trust_pin.upper()}[case]
    with pytest.raises(_REJECTION):
        _context(namespace, "preparation", trust_pin=pin)


@pytest.mark.parametrize(
    "case", ["type", "no-code-root", "different-code-root", "no-files", "no-pin", "bad-pin", "digest"]
)
def test_execution_checks_its_own_deployment_input(namespace, case):
    deployment = namespace.deployment()
    if case == "type":
        deployment = [deployment]
    elif case == "no-code-root":
        del deployment["code_root"]
    elif case == "different-code-root":
        deployment["code_root"] = str(namespace.base / "new-checkout")
    elif case == "no-files":
        del deployment["files_sha256"]
    elif case == "no-pin":
        deployment["files_sha256"] = {"other-file": namespace.trust_pin}
    elif case == "bad-pin":
        deployment["files_sha256"][_TRUST_FILE] = "z" * 64
    else:
        deployment["files_sha256"][_TRUST_FILE] = "0" * 64
    with pytest.raises(_REJECTION):
        _context(namespace, "execution", deployment=deployment)


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("field", ["path_decision_path", "path_decision_sha256", "locator_path"])
def test_repinning_trust_does_not_replace_the_independent_project_basis(namespace, phase, field):
    basis = copy.deepcopy(namespace.basis)
    if field == "path_decision_path":
        alternate = namespace.decision_path.with_name("another.json")
        _write(alternate, namespace.decision_path.read_bytes(), 0o600)
        namespace.trust[field] = str(alternate)
    else:
        if field == "locator_path":
            namespace.decision[field] = str(Path(namespace.decision[field]).with_name("another"))
        else:
            namespace.decision["decision_id"] = "합성-기준-변경"
        namespace.update_decision()
    _write(namespace.trust_path, _json_bytes(namespace.trust), 0o644)

    with pytest.raises(_REJECTION):
        _context(namespace, phase, basis=basis)
    assert namespace.trust[field] != basis[field]


def test_new_checkout_with_valid_new_code_pin_keeps_the_existing_project_basis(namespace):
    new_code = namespace.base / "new-checkout"
    new_code.mkdir(mode=0o700)
    (new_code / "deploy").mkdir(mode=0o700)
    _write(new_code / _TRUST_FILE, _json_bytes(namespace.trust), 0o600)
    assert _context(namespace, "execution", code=new_code) == namespace.expected_context()

    basis = copy.deepcopy(namespace.basis)
    namespace.decision["decision_id"] = "별개-합성-기준"
    namespace.update_decision()
    new_pin = namespace.trust_pin
    _write(new_code / _TRUST_FILE, _json_bytes(namespace.trust), 0o600)
    assert new_pin == _digest((new_code / _TRUST_FILE).read_bytes())
    with pytest.raises(_REJECTION):
        _context(namespace, "execution", code=new_code, basis=basis)


@pytest.mark.parametrize("phase", _PHASES)
def test_locator_must_match_even_if_trust_and_supplied_basis_agree(namespace, phase):
    namespace.trust["locator_path"] += "-alternate"
    namespace.basis.update(namespace.trust_tuple())
    _write(namespace.trust_path, _json_bytes(namespace.trust), 0o644)
    with pytest.raises(_REJECTION):
        _context(namespace, phase)


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("entry", ["trust", "decision"])
def test_refuses_missing_documents_without_creating_them(namespace, phase, entry):
    path = namespace.trust_path if entry == "trust" else namespace.decision_path
    path.unlink()
    with pytest.raises(_REJECTION):
        _context(namespace, phase)
    assert not path.exists()


@pytest.mark.parametrize("entry", ["decision", "trust"])
@pytest.mark.parametrize("defect", ["extra-key", "missing-key", "duplicate-key", "bom", "nan"])
def test_a_matching_pin_cannot_bypass_strict_json(namespace, entry, defect):
    document = copy.deepcopy(namespace.decision if entry == "decision" else namespace.trust)
    raw = _json_bytes(document)
    if defect == "extra-key":
        document["extra"] = "unused"
        raw = _json_bytes(document)
    elif defect == "missing-key":
        del document["schema"]
        raw = _json_bytes(document)
    elif defect == "duplicate-key":
        raw = b'{"schema": "duplicate",' + raw[1:]
    elif defect == "bom":
        raw = b"\xef\xbb\xbf" + raw
    else:
        raw = raw.replace(json.dumps(document["schema"]).encode(), b"NaN", 1)
    if entry == "decision":
        _write(namespace.decision_path, raw, 0o600)
        with pytest.raises(_REJECTION):
            _api("load_path_decision")(str(namespace.decision_path), _digest(raw))
    else:
        _write(namespace.trust_path, raw, 0o644)
        with pytest.raises(_REJECTION):
            _context(namespace, "preparation", trust_pin=_digest(raw))


@pytest.mark.parametrize("group", _PROTECTED)
@pytest.mark.parametrize("target", _TARGETS)
def test_pinned_protection_groups_each_reject_targets(namespace, group, target):
    # lake를 checkout 밖에 두어 두 보호 집합을 독립적으로 확인한다.
    lake_root = namespace.base / "pinned-lake"
    namespace.decision["protected_lake_roots"] = [str(lake_root)]
    namespace.decision["lake_root_source"]["raw_value"] = "../pinned-lake"
    parent = Path(namespace.decision[group][0]) / "owned-parent"
    parent.mkdir(parents=True, mode=0o700)
    namespace.decision[target] = str(parent / "candidate")
    namespace.update_decision()
    before = _file_state(namespace.decision_path)
    with pytest.raises(_REJECTION):
        _decision(namespace)
    assert _file_state(namespace.decision_path) == before
    assert not (parent / "candidate").exists()


@pytest.mark.parametrize("target", _TARGETS)
@pytest.mark.parametrize("case", ["missing", "writable", "symlink", "foreign"])
def test_each_target_parent_must_meet_v4_section_2a(namespace, monkeypatch, target, case):
    path = Path(namespace.decision[target])
    parent = path.parent
    calls = None
    if case == "missing":
        parent.rmdir()
    elif case == "writable":
        parent.chmod(0o702)
    elif case == "symlink":
        retained = parent.rename(parent.with_name("original"))
        parent.symlink_to(retained, target_is_directory=True)
    else:
        calls = _observe_uid(monkeypatch, parent, os.getuid() + 1)
    with pytest.raises(_REJECTION):
        _decision(namespace)
    if calls is not None:
        assert calls
    assert not path.exists()


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("target", _TARGETS)
def test_actual_code_root_only_adds_a_context_refusal_boundary(namespace, phase, target):
    parent = namespace.code / "target-parent"
    parent.mkdir(mode=0o700)
    namespace.decision[target] = str(parent / "candidate")
    namespace.update_decision()
    before = _file_state(namespace.decision_path)
    assert _decision(namespace) == namespace.decision
    with pytest.raises(_REJECTION):
        _context(namespace, phase)
    assert _file_state(namespace.decision_path) == before
    assert str(namespace.code) not in namespace.decision["protected_checkout_roots"]


@pytest.mark.parametrize("phase", _PHASES)
def test_fixed_trust_location_ignores_runtime_environment_and_cwd(namespace, monkeypatch, phase):
    import builtins
    import io
    import sys

    alternate = namespace.base / "alternate"
    (alternate / "deploy").mkdir(parents=True)
    _write(alternate / _TRUST_FILE, b"synthetic alternate trust", 0o644)
    monkeypatch.chdir(alternate)
    monkeypatch.setattr(sys, "argv", ["candidate", "--trust", str(alternate / _TRUST_FILE)])
    for name in ("HOME", "LAKE_ROOT", "TMPDIR", "TMP", "TEMP"):
        monkeypatch.setenv(name, str(alternate))

    def without_env(operation):
        def checked(path, *args, **kwargs):
            if not isinstance(path, int):
                assert os.path.basename(os.fsdecode(path)) != ".env"
            return operation(path, *args, **kwargs)

        return checked

    # .env 문자열은 출처 기록으로만 사용되며 이름으로 열리지 않는다.
    with monkeypatch.context() as patch:
        for name in ("open", "stat", "lstat", "access"):
            patch.setattr(os, name, without_env(getattr(os, name)))
        patch.setattr(builtins, "open", without_env(builtins.open))
        patch.setattr(io, "open", without_env(io.open))
        assert _context(namespace, phase) == namespace.expected_context()


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize("condition", ["trust-pin", "project-binding"])
def test_refuses_unverified_trust_before_opening_decision(namespace, monkeypatch, phase, condition):
    opened = []
    open_file = os.open

    def observe(name, flags, *args, **kwargs):
        if name in (namespace.decision_path.name, str(namespace.decision_path)):
            opened.append(name)
        return open_file(name, flags, *args, **kwargs)

    basis = copy.deepcopy(namespace.basis)
    trust_pin = namespace.trust_pin
    if condition == "trust-pin":
        trust_pin = "a" * 64
    else:
        basis["locator_path"] += "-different"
    deployment = namespace.deployment()
    deployment["files_sha256"][_TRUST_FILE] = trust_pin
    monkeypatch.setattr(os, "open", observe)
    with pytest.raises(_REJECTION):
        _context(namespace, phase, basis=basis, trust_pin=trust_pin, deployment=deployment)
    assert opened == []


def test_decision_bytes_require_the_supplied_pin(namespace):
    raw = namespace.decision_path.read_bytes()
    _write(namespace.decision_path, raw + b" ", 0o600)
    with pytest.raises(_REJECTION):
        _decision(namespace)
    assert namespace.decision_path.read_bytes() == raw + b" "


@pytest.mark.parametrize("phase", _PHASES)
def test_fstat_read_sha_and_parser_observe_the_same_file_bytes(namespace, monkeypatch, phase):
    from scripts import resource_calibration_ledger as common

    module = importlib.import_module(_MODULE)
    documents = {
        "deployment_trust": namespace.trust_path,
        "path_decision": namespace.decision_path,
    }
    raw_by_kind = {kind: path.read_bytes() for kind, path in documents.items()}
    kind_by_inode = {_inode(path.stat()): kind for kind, path in documents.items()}
    open_fd, fstat, read, close = os.open, os.fstat, os.read, os.close
    sha, parse = hashlib.sha256, common.parse_document
    active, events, reads = {}, [], {}

    # 실제 syscall을 위임하고 FD 번호 재사용과 구별되는 열린 횟수를 기록한다.
    def observed_open(name, flags, *args, **kwargs):
        fd = open_fd(name, flags, *args, **kwargs)
        kind = kind_by_inode.get(_inode(fstat(fd)))
        if kind is not None:
            token = (kind, len(events))
            assert fd not in active
            active[fd] = token
            reads[token] = bytearray()
            events.append(("open", token, flags))
        return fd

    def observed_fstat(fd):
        info = fstat(fd)
        if fd in active:
            events.append(("fstat", active[fd], stat.S_IMODE(info.st_mode)))
        return info

    def observed_read(fd, size):
        raw = read(fd, size)
        if fd in active:
            reads[active[fd]].extend(raw)
            events.append(("read", active[fd], raw))
        return raw

    def observed_close(fd):
        close(fd)
        if fd in active:
            events.append(("close", active.pop(fd), None))

    def observed_sha(raw=b"", *args, **kwargs):
        for token in active.values():
            if raw == raw_by_kind[token[0]]:
                events.append(("sha256", token, raw))
        return sha(raw, *args, **kwargs)

    def observed_parse(kind, raw):
        for token in active.values():
            if token[0] == kind:
                events.append(("parse", token, raw))
        return parse(kind, raw)

    deployment, trust_pin = namespace.deployment(), namespace.trust_pin
    with monkeypatch.context() as patch:
        for name, wrapper in (
            ("open", observed_open), ("fstat", observed_fstat),
            ("read", observed_read), ("close", observed_close),
        ):
            patch.setattr(os, name, wrapper)
        for owner in (common, module):
            for name, value in tuple(vars(owner).items()):
                if value is sha or value is parse:
                    patch.setattr(owner, name, observed_sha if value is sha else observed_parse)
        patch.setattr(hashlib, "sha256", observed_sha)
        assert _context(namespace, phase, deployment=deployment, trust_pin=trust_pin) == namespace.expected_context()

    assert active == {}
    for kind, raw in raw_by_kind.items():
        ((token, observed),) = [(token, data) for token, data in reads.items() if token[0] == kind]
        assert observed == raw
        steps = [(step, value) for step, event_token, value in events if event_token == token]
        names = [step for step, _ in steps]
        assert names.index("open") < names.index("fstat") < names.index("read")
        assert names.index("read") < names.index("sha256") < names.index("parse") < names.index("close")
        assert [value for step, value in steps if step in ("sha256", "parse")] == [raw, raw]
        open_flags = steps[0][1]
        assert open_flags & (os.O_NOFOLLOW | os.O_CLOEXEC) == os.O_NOFOLLOW | os.O_CLOEXEC
        assert [value for step, value in steps if step == "fstat"][0] == (
            0o644 if kind == "deployment_trust" else 0o600
        )


@pytest.mark.parametrize("phase", _PHASES)
def test_deploy_parent_replacement_cannot_redirect_the_trust_read(namespace, monkeypatch, phase):
    deploy = namespace.trust_path.parent
    original = deploy.with_name("held-deploy")
    replacement = deploy.with_name("replacement")
    replacement.mkdir(mode=0o700)
    # 같은 바이트와 같은 모드여도 교체된 디렉터리에서 재경유하면 드러나야 한다.
    replacement_leaf = replacement / namespace.trust_path.name
    _write(replacement_leaf, namespace.trust_path.read_bytes(), 0o644)
    new_inode = _inode(replacement_leaf.stat())
    open_file, fstat = os.open, os.fstat
    swapped = False
    observed = []

    def replace_then_open(name, flags, *args, **kwargs):
        nonlocal swapped
        if name in (namespace.trust_path.name, str(namespace.trust_path)) and not swapped:
            deploy.rename(original)
            replacement.rename(deploy)
            swapped = True
        fd = open_file(name, flags, *args, **kwargs)
        if name in (namespace.trust_path.name, str(namespace.trust_path)):
            observed.append(_inode(fstat(fd)))
        return fd

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", replace_then_open)
        try:
            result = _context(namespace, phase)
        except OSError:
            # 구현이 이름 변경을 FD 결속과 별개로 감지해 거부하는 것도 허용한다.
            assert swapped
        else:
            assert result == namespace.expected_context()
    assert swapped
    assert new_inode not in observed
    assert _digest(namespace.trust_path.read_bytes()) == namespace.trust_pin
    assert _digest((original / namespace.trust_path.name).read_bytes()) == namespace.trust_pin


@pytest.mark.parametrize("read_failure", [True, False])
def test_cleanup_closes_every_fd_once_and_preserves_the_first_error(
    namespace, monkeypatch, capsys, read_failure
):
    open_fd, read, close = os.open, os.read, os.close
    first = OSError(errno.EIO, "synthetic-primary-detail")
    cleanup = OSError(errno.EIO, "synthetic-cleanup-detail")
    secondary = RuntimeError("synthetic-secondary-detail")
    active, opened, closed = {}, [], []
    closing_after_leaf = False

    def tracked_open(name, flags, *args, **kwargs):
        fd = open_fd(name, flags, *args, **kwargs)
        assert fd not in active
        token = (len(opened), name)
        active[fd] = token
        opened.append(token)
        return fd

    def tracked_read(fd, size):
        if active[fd][1] == namespace.decision_path.name and read_failure:
            raise first
        return read(fd, size)

    def tracked_close(fd):
        nonlocal closing_after_leaf
        token = active.pop(fd)
        close(fd)
        closed.append(token)
        if token[1] == namespace.decision_path.name:
            closing_after_leaf = True
            raise cleanup
        if closing_after_leaf:
            raise secondary

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", tracked_open)
        patch.setattr(os, "read", tracked_read)
        patch.setattr(os, "close", tracked_close)
        with pytest.raises(OSError) as caught:
            _decision(namespace)

    assert caught.value is (first if read_failure else cleanup)
    assert not active
    assert sorted(closed) == opened
    state = caught.value.ledger_io_state
    assert set(state) == {"phase", "reason", "cleanup_error_types"}
    assert all(state[key].isascii() and state[key].isidentifier() for key in ("phase", "reason"))
    assert state["cleanup_error_types"][0] == "OSError"
    assert "RuntimeError" in state["cleanup_error_types"]
    rendered = json.dumps(state)
    assert not any(
        marker in rendered
        for marker in (str(namespace.base), "synthetic-primary-detail",
                       "synthetic-cleanup-detail", "synthetic-secondary-detail", "합성-기준-1")
    )
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("phase", _PHASES)
def test_returned_documents_describe_only_the_closed_fd_snapshot(namespace, monkeypatch, phase):
    inode = _inode(namespace.trust_path.stat())
    close, fstat = os.close, os.fstat
    changed = False

    # 닫힌 직후 같은 UID가 파일을 바꾸면 첫 결과는 검증했던 내용 그대로다.
    def replace_after_close(fd):
        nonlocal changed
        is_trust = _inode(fstat(fd)) == inode
        close(fd)
        if is_trust and not changed:
            changed = True
            _write(namespace.trust_path, b"synthetic post-close change", 0o644)

    with monkeypatch.context() as patch:
        patch.setattr(os, "close", replace_after_close)
        result = _context(namespace, phase)
    assert changed
    assert result == namespace.expected_context()
    assert namespace.trust_path.read_bytes() == b"synthetic post-close change"
    with pytest.raises(_REJECTION):
        _context(namespace, phase)

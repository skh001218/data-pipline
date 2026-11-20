"""합성 파일과 실제 디렉터리 fd로 로더의 입력 경계를 확인한다."""

from hashlib import sha256
import importlib.util
import os
from pathlib import Path
import stat
from types import SimpleNamespace

import pytest

from scripts import resource_calibration_ledger as common


_MODULE = "scripts.resource_calibration_ledger_loader"


@pytest.fixture
def decision_files(tmp_path):
    # 보호 집합과 작업 대상은 서로 다른 합성 위치에 둔다.
    work = tmp_path / "ledger"
    work.mkdir(mode=0o700)
    checkout = tmp_path / "pinned-checkout"
    decision = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": "synthetic-loader-decision",
        "decided_at_utc": "2026-01-01T00:00:00Z",
        "root_path": str(work / "root"),
        "config_path": str(work / "config.json"),
        "activation_path": str(work / "activation.json"),
        "locator_path": str(work / "locator.json"),
        "protected_checkout_roots": [str(checkout)],
        "protected_lake_roots": [str(checkout / "lake")],
        "hermes_cache_roots": [str(tmp_path / "pinned-cache")],
        "temp_roots": [str(tmp_path / "pinned-temp")],
        "lake_root_source": {
            "env_file": str(checkout / ".env"),
            "anchor_dir": str(checkout),
            "raw_value": "./lake",
        },
    }
    path = work / "path-decision.json"
    raw = common.encode_document("path_decision", decision)
    path.write_bytes(raw)
    path.chmod(0o600)
    return path, sha256(raw).hexdigest(), decision


def test_load_path_decision_reads_pinned_document(decision_files):
    # 모듈 부재도 collection 오류가 아닌 공개 API assertion으로 확인한다.
    spec = importlib.util.find_spec(_MODULE)
    module = importlib.import_module(_MODULE) if spec is not None else None
    load = getattr(module, "load_path_decision", None)
    assert callable(load), "load_path_decision must be callable"
    path, digest, decision = decision_files
    assert load(str(path), digest) == decision


@pytest.mark.parametrize("target", ["root_path", "config_path", "activation_path", "locator_path"])
@pytest.mark.parametrize("problem", ["missing", "alias", "group_write", "other_write"])
def test_load_path_decision_validates_every_target_parent(decision_files, target, problem):
    from scripts import resource_calibration_ledger_loader as loader

    path, _, decision = decision_files
    parent = path.parent.parent / "target-parent"
    if problem == "alias":
        parent.symlink_to(path.parent, target_is_directory=True)
    elif problem != "missing":
        parent.mkdir(mode=0o700)
        parent.chmod(0o720 if problem == "group_write" else 0o702)
    decision[target] = str(parent / "target")
    raw = common.encode_document("path_decision", decision)
    path.write_bytes(raw)

    with pytest.raises(OSError) as caught:
        loader.load_path_decision(str(path), sha256(raw).hexdigest())
    assert caught.value.ledger_io_state["phase"] == "target_parents"
    assert path.read_bytes() == raw
    assert not (parent / "target").exists()


def test_parent_replacement_keeps_original_directory_fd(decision_files, monkeypatch):
    from scripts import resource_calibration_ledger_loader as loader

    path, digest, decision = decision_files
    # 파일을 열기 직전에 부모 이름을 실제로 교체하고 동일한 leaf에 다른 바이트를 둔다.
    replacement = path.parent.with_name("replacement")
    replacement.mkdir(mode=0o700)
    fake = replacement / path.name
    fake.write_bytes(b"replacement")
    fake.chmod(0o600)
    original_parent = path.parent.with_name("original-parent")
    real_open = loader.os.open
    switched = False

    def swap_then_open(name, flags, *, dir_fd=None):
        nonlocal switched
        if name == path.name and dir_fd is not None:
            path.parent.rename(original_parent)
            replacement.rename(path.parent)
            switched = True
        return real_open(name, flags, dir_fd=dir_fd)

    monkeypatch.setattr(loader.os, "open", swap_then_open)
    assert loader.load_path_decision(str(path), digest) == decision
    assert switched
    assert path.read_bytes() == b"replacement"
    assert sha256((original_parent / path.name).read_bytes()).hexdigest() == digest


@pytest.mark.parametrize("read_fails", [False, True])
def test_close_failure_preserves_first_error_and_closes_each_fd_once(decision_files, monkeypatch, read_fails):
    from scripts import resource_calibration_ledger_loader as loader

    path, digest, _ = decision_files
    real_read_document = common._read_document_bytes
    real_open, real_close = loader.os.open, loader.os.close
    live = {}
    opened, closed = [], []
    read_error = OSError("synthetic read detail")
    close_error = OSError("synthetic close detail")
    leaf_fd = None

    def track_open(name, flags, *, dir_fd=None):
        nonlocal leaf_fd
        fd = real_open(name, flags, dir_fd=dir_fd)
        assert fd not in live
        live[fd] = len(opened)
        opened.append(name)
        if name == path.name:
            leaf_fd = fd
        return fd

    def read_document(fd, initial):
        if read_fails:
            raise read_error
        return real_read_document(fd, initial)

    def track_close(fd):
        closed.append(live.pop(fd))
        real_close(fd)
        if fd == leaf_fd or (read_fails and leaf_fd is not None):
            raise close_error

    monkeypatch.setattr(loader.os, "open", track_open)
    monkeypatch.setattr(loader.os, "close", track_close)
    monkeypatch.setattr(common, "_read_document_bytes", read_document)
    with pytest.raises(OSError) as caught:
        loader.load_path_decision(str(path), digest)
    assert caught.value is (read_error if read_fails else close_error)
    assert not live
    assert sorted(closed) == list(range(len(opened)))
    assert caught.value.ledger_io_state == {
        "phase": "path_decision" if read_fails else "cleanup",
        "reason": "file_read_failed" if read_fails else "close_failed",
        "cleanup_error_types": ["OSError", "OSError"] if read_fails else ["OSError"],
    }


_TRUST_RELATIVE = "deploy/calibration-trust.json"


@pytest.fixture
def context_files(decision_files):
    path, digest, decision = decision_files
    checkout = path.parent.parent / "outer" / "execution-checkout"
    trust_path = checkout / _TRUST_RELATIVE
    checkout.parent.mkdir(mode=0o770)
    checkout.parent.chmod(0o770)
    checkout.mkdir(mode=0o700)
    trust_path.parent.mkdir(mode=0o700)
    project_basis = {
        "path_decision_path": str(path),
        "path_decision_sha256": digest,
        "locator_path": decision["locator_path"],
    }
    trust = {"schema": "elp-calibration-trust/v1", **project_basis}
    raw = common.encode_document("deployment_trust", trust)
    trust_path.write_bytes(raw)
    trust_path.chmod(0o600)
    return trust_path, sha256(raw).hexdigest(), project_basis, trust, decision


def _load_context(phase, checkout, digest, project_basis, **deployment_overrides):
    from scripts import resource_calibration_ledger_loader as loader

    if phase == "preparation":
        return loader.load_preparation_context(str(checkout), digest, project_basis)
    deployment = {"code_root": str(checkout), "files_sha256": {_TRUST_RELATIVE: digest}}
    deployment.update(deployment_overrides)
    return loader.load_execution_context(str(checkout), deployment, project_basis)


@pytest.mark.parametrize("phase", ["preparation", "execution"])
def test_context_uses_pinned_documents_and_preserves_four_groups(context_files, monkeypatch, phase):
    trust_path, digest, basis, trust, decision = context_files
    checkout = trust_path.parent.parent
    distraction = checkout.parent / "distraction"
    distraction.mkdir()
    monkeypatch.chdir(distraction)
    for name in ("TMPDIR", "TEMP", "TMP", "HOME", "LAKE_ROOT"):
        monkeypatch.setenv(name, str(distraction))
    monkeypatch.setattr("sys.argv", ["unused", "--locator", str(distraction / "locator")])

    assert _load_context(phase, checkout, digest, basis) == {
        "deployment_trust": trust,
        "path_decision": decision,
    }


@pytest.mark.parametrize("phase", ["preparation", "execution"])
@pytest.mark.parametrize("problem", ["trust_pin", "trust_schema", "project_basis", "locator", "decision_pin"])
def test_context_rejects_failed_trust_chain(context_files, phase, problem, monkeypatch):
    trust_path, digest, basis, trust, decision = context_files
    checkout = trust_path.parent.parent
    if problem == "trust_pin":
        digest = "0" * 64
    elif problem == "trust_schema":
        raw = trust_path.read_bytes().replace(b"elp-calibration-trust/v1", b"elp-calibration-trust/v2")
        trust_path.write_bytes(raw)
        digest = sha256(raw).hexdigest()
    elif problem == "project_basis":
        basis["path_decision_sha256"] = "0" * 64
    elif problem == "locator":
        basis["locator_path"] = trust["locator_path"] = decision["config_path"]
    else:
        basis["path_decision_sha256"] = trust["path_decision_sha256"] = "0" * 64
    if problem in {"locator", "decision_pin"}:
        raw = common.encode_document("deployment_trust", trust)
        trust_path.write_bytes(raw)
        digest = sha256(raw).hexdigest()

    opened = []
    real_open = common.os.open

    def track_open(name, flags, *, dir_fd=None):
        opened.append(name)
        return real_open(name, flags, dir_fd=dir_fd)

    monkeypatch.setattr(common.os, "open", track_open)
    with pytest.raises(ValueError) as caught:
        _load_context(phase, checkout, digest, basis)
    expected = {
        "trust_pin": "sha256_mismatch", "trust_schema": "invalid_document",
        "project_basis": "project_binding_mismatch", "locator": "locator_mismatch",
        "decision_pin": "sha256_mismatch",
    }
    assert caught.value.ledger_io_state["reason"] == expected[problem]
    assert ("path-decision.json" in opened) is (problem in {"locator", "decision_pin"})


@pytest.mark.parametrize("problem", ["missing_code_root", "other_code_root", "missing_map", "missing_pin", "bad_pin"])
def test_execution_requires_deployment_code_root_and_trust_coverage(context_files, problem):
    from scripts import resource_calibration_ledger_loader as loader

    trust_path, digest, basis, _, _ = context_files
    checkout = str(trust_path.parent.parent)
    deployment = {"code_root": checkout, "files_sha256": {_TRUST_RELATIVE: digest}}
    if problem == "missing_code_root":
        del deployment["code_root"]
    elif problem == "other_code_root":
        deployment["code_root"] = str(trust_path.parent)
    elif problem == "missing_map":
        del deployment["files_sha256"]
    elif problem == "missing_pin":
        deployment["files_sha256"] = {"other": digest}
    else:
        deployment["files_sha256"] = {_TRUST_RELATIVE: "F" * 64}
    with pytest.raises(ValueError):
        loader.load_execution_context(checkout, deployment, basis)


@pytest.mark.parametrize("basis_args", [(), (None,)], ids=["omitted", "none"])
def test_execution_without_basis_returns_documents_only(context_files, monkeypatch, basis_args):
    """독립 기준을 생략해도 두 문서만 반환하며 controller는 fail-closed 상태를 유지한다."""
    from scripts import resource_calibration_ledger_loader as loader
    from scripts import resource_calibration_once as controller

    trust_path, digest, _, trust, decision = context_files
    checkout = str(trust_path.parent.parent)
    deployment = {"code_root": checkout, "files_sha256": {_TRUST_RELATIVE: digest}, "verified": True}

    def unexpected_binding(*_args):
        """기준을 생략한 호출에서 배포 사본으로 기준을 재구성하면 실패한다."""
        pytest.fail("독립 기준 없이 프로젝트 기준을 대조했습니다")

    monkeypatch.setattr(common, "validate_project_binding", unexpected_binding)
    assert controller._PROJECT_TRUSTED_CONTEXT is None
    assert loader.load_execution_context(checkout, deployment, *basis_args) == {
        "deployment_trust": trust,
        "path_decision": decision,
    }
    assert controller._PROJECT_TRUSTED_CONTEXT is None
    with pytest.raises(controller._ControllerError):
        controller.load_trusted_context()


@pytest.mark.parametrize(("problem", "reason"), [
    ("trust_pin", "sha256_mismatch"),
    ("decision_pin", "sha256_mismatch"),
    ("locator", "locator_mismatch"),
])
def test_execution_without_basis_still_checks_document_chain(context_files, problem, reason):
    """기준을 생략해도 두 문서의 핀과 locator 결속을 검증한다."""
    from scripts import resource_calibration_ledger_loader as loader

    trust_path, digest, _, trust, decision = context_files
    checkout = str(trust_path.parent.parent)
    if problem == "trust_pin":
        digest = "0" * 64
    else:
        if problem == "decision_pin":
            trust["path_decision_sha256"] = "0" * 64
        else:
            trust["locator_path"] = decision["config_path"]
        raw = common.encode_document("deployment_trust", trust)
        trust_path.write_bytes(raw)
        digest = sha256(raw).hexdigest()
    deployment = {"code_root": checkout, "files_sha256": {_TRUST_RELATIVE: digest}}

    with pytest.raises(ValueError) as caught:
        loader.load_execution_context(checkout, deployment)
    assert caught.value.ledger_io_state["reason"] == reason
    assert caught.value.ledger_io_state["phase"] == {
        "trust_pin": "deployment_trust",
        "decision_pin": "path_decision",
        "locator": "locator_binding",
    }[problem]


@pytest.mark.parametrize("basis", [{}, False, {"schema": "elp-calibration-trust/v1"}])
def test_execution_checks_present_but_invalid_basis(context_files, basis):
    """제공된 기준은 비어 있거나 거짓으로 평가되어도 검증에서 제외하지 않는다."""
    trust_path, digest, _, _, _ = context_files
    with pytest.raises(ValueError) as caught:
        _load_context("execution", trust_path.parent.parent, digest, basis)
    assert caught.value.ledger_io_state["reason"] == "project_binding_mismatch"


def test_preparation_requires_pin_and_basis_in_public_and_shared_loaders(context_files):
    """준비 단계의 공개 함수와 하위 검증 경로에서 두 입력의 생략과 None을 거부한다."""
    from scripts import resource_calibration_ledger_loader as loader

    trust_path, digest, basis, _, _ = context_files
    checkout = str(trust_path.parent.parent)
    with pytest.raises(TypeError):
        loader.load_preparation_context(checkout, project_basis=basis)
    with pytest.raises(TypeError):
        loader.load_preparation_context(checkout, digest)
    for pin, project_basis, error in (
        (None, basis, "invalid_ledger_sha256"),
        (digest, None, "invalid_ledger_project_binding"),
    ):
        with pytest.raises(ValueError, match=error):
            loader.load_preparation_context(checkout, pin, project_basis)
        with pytest.raises(ValueError, match=error):
            with loader._LoadAttempt() as (held, state):
                loader._load_context(checkout, pin, project_basis, held, state)


@pytest.mark.parametrize("phase", ["preparation", "execution"])
def test_code_root_is_an_additional_protected_location(context_files, phase):
    trust_path, _, basis, trust, decision = context_files
    checkout = trust_path.parent.parent
    decision["root_path"] = str(checkout / "root")
    raw = common.encode_document("path_decision", decision)
    Path(basis["path_decision_path"]).write_bytes(raw)
    basis["path_decision_sha256"] = trust["path_decision_sha256"] = sha256(raw).hexdigest()
    raw = common.encode_document("deployment_trust", trust)
    trust_path.write_bytes(raw)
    with pytest.raises(ValueError, match="ledger_path_protected"):
        _load_context(phase, checkout, sha256(raw).hexdigest(), basis)


@pytest.mark.parametrize("phase", ["preparation", "execution"])
@pytest.mark.parametrize("mode", [0o600, 0o644, 0o640, 0o400, 0o664, 0o666, 0o755])
def test_deployment_trust_uses_permission_masks(context_files, phase, mode):
    trust_path, digest, basis, trust, decision = context_files
    trust_path.chmod(mode)
    checkout = trust_path.parent.parent
    if mode & (0o022 | 0o111):
        with pytest.raises(PermissionError):
            _load_context(phase, checkout, digest, basis)
    else:
        assert _load_context(phase, checkout, digest, basis) == {
            "deployment_trust": trust, "path_decision": decision,
        }
    assert stat.S_IMODE(trust_path.stat().st_mode) == mode


@pytest.mark.parametrize("mode", [0o644, 0o640, 0o400])
def test_path_decision_requires_exact_0600(decision_files, mode):
    from scripts import resource_calibration_ledger_loader as loader

    path, digest, _ = decision_files
    path.chmod(mode)
    with pytest.raises(PermissionError):
        loader.load_path_decision(str(path), digest)
    assert stat.S_IMODE(path.stat().st_mode) == mode


@pytest.mark.parametrize("problem", ["symlink", "fifo", "missing"])
@pytest.mark.parametrize("kind", ["path_decision", "deployment_trust"])
def test_loader_rejects_special_or_missing_leaf(context_files, monkeypatch, kind, problem):
    from scripts import resource_calibration_ledger_loader as loader

    trust_path, digest, basis, _, _ = context_files
    path = Path(basis["path_decision_path"]) if kind == "path_decision" else trust_path
    saved = path.with_suffix(".original")
    path.rename(saved)
    if problem == "symlink":
        path.symlink_to(saved)
    elif problem == "fifo":
        os.mkfifo(path, 0o600)

    real_open = os.open
    opened = []

    def guarded_open(name, flags, *, dir_fd=None):
        if name == path.name:
            # FIFO의 실제 open 전에 비차단 플래그를 확인해 회귀 때도 시험이 정지하지 않게 한다.
            assert flags & os.O_NONBLOCK
            assert flags & os.O_NOFOLLOW
            assert dir_fd is not None
            opened.append(name)
        return real_open(name, flags, dir_fd=dir_fd)

    monkeypatch.setattr(os, "open", guarded_open)
    with pytest.raises(OSError):
        if kind == "path_decision":
            loader.load_path_decision(str(path), basis["path_decision_sha256"])
        else:
            _load_context("preparation", trust_path.parent.parent, digest, basis)
    assert opened == [path.name]
    assert sha256(saved.read_bytes()).hexdigest() == (
        basis["path_decision_sha256"] if kind == "path_decision" else digest
    )


@pytest.mark.parametrize("phase", ["preparation", "execution"])
@pytest.mark.parametrize("problem", ["ancestor_alias", "deploy_alias", "deploy_writable", "checkout_writable"])
def test_trust_directory_chain_rejects_aliases_and_bad_final_modes(context_files, phase, problem):
    trust_path, digest, basis, _, _ = context_files
    deploy = trust_path.parent
    checkout = deploy.parent
    if problem == "ancestor_alias":
        alias = checkout.parent.with_name("checkout-alias")
        alias.symlink_to(checkout.parent, target_is_directory=True)
        checkout = alias / checkout.name
    elif problem == "deploy_alias":
        original = deploy.with_name("original-deploy")
        deploy.rename(original)
        deploy.symlink_to(original, target_is_directory=True)
    elif problem == "deploy_writable":
        deploy.chmod(0o770)
    else:
        checkout.chmod(0o707)

    with pytest.raises(OSError) as caught:
        _load_context(phase, checkout, digest, basis)
    assert caught.value.ledger_io_state["phase"] == "deployment_trust_parent"


@pytest.mark.parametrize("entry", ["decision_parent", "decision_file", "checkout", "deploy", "trust_file"])
@pytest.mark.parametrize("owner", [0, 987654])
def test_fd_owner_must_equal_current_uid(context_files, monkeypatch, entry, owner):
    from scripts import resource_calibration_ledger_loader as loader

    trust_path, digest, basis, _, _ = context_files
    path = Path(basis["path_decision_path"])
    checkout = trust_path.parent.parent
    paths = {
        "decision_parent": path.parent, "decision_file": path, "checkout": checkout,
        "deploy": trust_path.parent, "trust_file": trust_path,
    }
    altered = paths[entry].stat()
    real_fstat = os.fstat
    current_uid = os.getuid()
    if current_uid == owner:
        owner = 987655

    def observed_owner(fd):
        info = real_fstat(fd)
        if (info.st_dev, info.st_ino) != (altered.st_dev, altered.st_ino):
            return info
        return SimpleNamespace(st_mode=info.st_mode, st_uid=owner)

    # chown 없이 지정한 실제 inode의 fstat 관측값만 바꾼다.
    monkeypatch.setattr(os, "fstat", observed_owner)
    with pytest.raises(PermissionError):
        if entry.startswith("decision_"):
            loader.load_path_decision(str(path), basis["path_decision_sha256"])
        else:
            _load_context("execution", checkout, digest, basis)


def test_same_file_descriptors_and_bytes_are_used_for_both_documents(context_files, monkeypatch):
    from scripts import resource_calibration_ledger_loader as loader

    trust_path, digest, basis, trust, decision = context_files
    decision_path = Path(basis["path_decision_path"])
    originals = {
        (item.st_dev, item.st_ino): path
        for path in (trust_path, decision_path)
        for item in (path.stat(),)
    }
    real_fstat, real_read = os.fstat, os.read
    real_sha, real_parse = loader.sha256, common.parse_document
    verified_fds, read_fds, hashed, parsed = {}, {}, [], []

    def track_stat(fd):
        info = real_fstat(fd)
        path = originals.get((info.st_dev, info.st_ino))
        if path is not None:
            verified_fds.setdefault(path, fd)
        return info

    def track_read(fd, size):
        info = real_fstat(fd)
        path = originals[(info.st_dev, info.st_ino)]
        read_fds.setdefault(path, set()).add(fd)
        return real_read(fd, size)

    def track_hash(raw):
        hashed.append(raw)
        return real_sha(raw)

    def track_parser(kind, raw):
        assert raw is hashed[len(parsed)]
        parsed.append(kind)
        return real_parse(kind, raw)

    monkeypatch.setattr(os, "fstat", track_stat)
    monkeypatch.setattr(os, "read", track_read)
    monkeypatch.setattr(loader, "sha256", track_hash)
    monkeypatch.setattr(common, "parse_document", track_parser)
    assert _load_context("execution", trust_path.parent.parent, digest, basis) == {
        "deployment_trust": trust, "path_decision": decision,
    }
    assert parsed == ["deployment_trust", "path_decision"]
    assert read_fds == {path: {fd} for path, fd in verified_fds.items()}
    assert verified_fds.keys() == {trust_path, decision_path}

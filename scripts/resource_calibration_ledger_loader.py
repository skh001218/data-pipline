"""외부에서 고정한 두 문서를 읽기 전용으로 검증하는 구성 요소다."""

from hashlib import sha256
import os
import stat

from scripts import resource_calibration_ledger as common


_TARGET_FIELDS = ("root_path", "config_path", "activation_path", "locator_path")
_TRUST_RELATIVE = "deploy/calibration-trust.json"
_TRUST_DIRECTORY, _TRUST_NAME = _TRUST_RELATIVE.split("/")


class _LoadAttempt:
    """공개 진단에는 고정 단계·사유와 정리 오류 타입만 담는다."""

    def __init__(self):
        self.held = []
        self.state = {"phase": "input", "reason": "invalid_input", "cleanup_error_types": []}

    def __enter__(self):
        return self.held, self.state

    def __exit__(self, _exc_type, primary, _traceback):
        cleanup_types = self.state["cleanup_error_types"]
        # 부모 walk는 중간 fd의 close가 실패하면 정리를 기록하고 즉시 그 예외를 올린다.
        first_close = None
        if cleanup_types:
            self.state.update(phase="cleanup", reason="close_failed")
        while self.held:
            error = common._close_fd(self.held.pop(), cleanup_types)
            if first_close is None:
                first_close = error
        if primary is not None:
            primary.ledger_io_state = self.state
        elif first_close is not None:
            self.state.update(phase="cleanup", reason="close_failed")
            first_close.ledger_io_state = self.state
            raise first_close


def _read_pinned(kind, parent_fd, name, expected_sha, held, state):
    """권한을 관측한 fd에서 읽은 바이트를 해시와 파서에 함께 넘긴다."""
    state.update(phase=kind, reason="file_open_or_metadata")
    fd = os.open(name, common._READER_FLAGS, dir_fd=parent_fd)
    held.append(fd)
    info = os.fstat(fd)
    mode = stat.S_IMODE(info.st_mode)
    if kind == "path_decision":
        mode_allowed = mode == 0o600
    else:
        mode_allowed = not mode & (0o022 | 0o111)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or not mode_allowed:
        raise PermissionError("ledger_loader_file_type_owner_or_mode_mismatch")

    state["reason"] = "file_read_failed"
    raw = common._read_document_bytes(fd, info)
    state["reason"] = "sha256_mismatch"
    if sha256(raw).hexdigest() != expected_sha:
        raise ValueError("ledger_loader_sha256_mismatch")
    state["reason"] = "invalid_document"
    document = common.parse_document(kind, raw)
    state["reason"] = "file_identity_changed"
    common._verify_entry_name(parent_fd, name, info)
    return document


def _read_path_decision(path, expected_sha, held, state):
    """결정 파일을 검증한 부모 fd에서 연다."""
    state.update(phase="path_decision_parent", reason="parent_open_or_metadata")
    parent, name = common._open_path_parent(path, held, state["cleanup_error_types"])
    return _read_pinned("path_decision", parent, name, expected_sha, held, state)


def _validate_target_parents(decision, held, state):
    """네 대상의 부모만 확인하고 대상 이름의 설치 상태는 건드리지 않는다."""
    state.update(phase="target_parents", reason="parent_open_or_metadata")
    for name in _TARGET_FIELDS:
        common._open_path_parent(decision[name], held, state["cleanup_error_types"])


def load_path_decision(path: str, expected_sha256: str) -> dict:
    """호출자가 제공한 절대 경로와 기대 SHA로 결정 문서를 읽는다."""
    with _LoadAttempt() as (held, state):
        common._require_path(path)
        common._require_digest(expected_sha256)
        decision = _read_path_decision(path, expected_sha256, held, state)
        _validate_target_parents(decision, held, state)
        return decision


def _read_trust(code_root, expected_sha, held, state):
    """슬래시부터 검증한 코드 루트 fd에서만 고정 배포 사본을 찾는다."""
    state.update(phase="deployment_trust_parent", reason="parent_open_or_metadata")
    root_fd = common._walk_parent(common._path_parts(code_root), held, state["cleanup_error_types"])
    deploy_fd = os.open(_TRUST_DIRECTORY, common._DIRECTORY_FLAGS, dir_fd=root_fd)
    held.append(deploy_fd)
    common._directory_info(deploy_fd, final_parent=True)
    return _read_pinned("deployment_trust", deploy_fd, _TRUST_NAME, expected_sha, held, state)


def _load_context(code_root, expected_sha, project_basis, held, state):
    """필수 SHA와 독립 프로젝트 기준을 검증한 뒤 결정 문서를 읽는다."""
    common._require_digest(expected_sha)
    trust = _read_trust(code_root, expected_sha, held, state)
    state.update(phase="project_binding", reason="project_binding_mismatch")
    common.validate_project_binding(project_basis, trust)
    return _load_decision_context(code_root, trust, held, state)


def _load_decision_context(code_root, trust, held, state):
    """핀 검증을 마친 배포 사본에서 결정 문서의 경로와 SHA를 얻는다."""
    decision = _read_path_decision(trust["path_decision_path"], trust["path_decision_sha256"], held, state)

    state.update(phase="target_paths", reason="protected_path")
    common.validate_protected_paths(
        [decision[name] for name in _TARGET_FIELDS],
        protected_sets={name: decision[name] for name in common._PROTECTION_GROUPS},
        code_root=code_root,
    )
    _validate_target_parents(decision, held, state)
    state.update(phase="locator_binding", reason="locator_mismatch")
    if decision["locator_path"] != trust["locator_path"]:
        raise ValueError("ledger_loader_locator_mismatch")
    return {"deployment_trust": trust, "path_decision": decision}


def load_preparation_context(code_root: str, expected_trust_sha256: str, project_basis: dict) -> dict:
    """준비 단계의 필수 배포 사본 SHA와 독립 프로젝트 기준을 대조한다."""
    with _LoadAttempt() as (held, state):
        common._require_path(code_root)
        return _load_context(code_root, expected_trust_sha256, project_basis, held, state)


def load_execution_context(code_root: str, deployment: dict, project_basis: dict | None = None) -> dict:
    """배포 입력의 핀으로 두 문서를 검증해 반환한다. 운영 권위는 상위 receipt 검증에 달려 있다."""
    with _LoadAttempt() as (held, state):
        common._require_path(code_root)
        state.update(phase="deployment_input", reason="invalid_deployment")
        if type(deployment) is not dict:
            raise ValueError("ledger_loader_invalid_deployment")
        snapshot = deployment.copy()
        receipt_root = snapshot.get("code_root")
        if type(receipt_root) is not str or receipt_root != code_root:
            raise ValueError("ledger_loader_code_root_mismatch")
        state["reason"] = "invalid_trust_coverage"
        files = snapshot.get("files_sha256")
        if type(files) is not dict:
            raise ValueError("ledger_loader_missing_trust_coverage")
        expected_sha = files.get(_TRUST_RELATIVE)
        if project_basis is not None:
            return _load_context(code_root, expected_sha, project_basis, held, state)
        common._require_digest(expected_sha)
        trust = _read_trust(code_root, expected_sha, held, state)
        return _load_decision_context(code_root, trust, held, state)

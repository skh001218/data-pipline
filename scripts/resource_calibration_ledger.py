"""교정 ledger에 사용할 공통 fd I/O 경계다."""

from contextlib import contextmanager
from datetime import datetime
import errno
from hashlib import sha256
import json
import os
import posixpath
import re
from secrets import token_hex
import stat


_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_TEMP_FLAGS = os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
_ERROR_TYPE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")


def _leaf_name(name):
    """상대 fd 바로 아래의 단일 이름만 허용한다."""
    if type(name) is not str or name in ("", ".", "..") or "/" in name or "\0" in name:
        raise ValueError("invalid_ledger_leaf_name")
    return name


def _path_parts(path):
    """경로 별칭을 보정하지 않고 정규 절대 경로의 성분을 확인한다."""
    if type(path) is not str or not path.startswith("/"):
        raise ValueError("invalid_ledger_absolute_path")
    return [_leaf_name(part) for part in path[1:].split("/")]


def _directory_info(fd, *, final_parent):
    """열린 디렉터리와 최종 부모의 소유·쓰기 권한을 fd에서 확인한다."""
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode):
        raise NotADirectoryError("ledger_parent_not_directory")
    if final_parent and (info.st_uid != os.getuid() or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
        raise PermissionError("ledger_parent_owner_or_mode_mismatch")


def _close_fd(fd, cleanup_types):
    """fd를 한 번만 닫고 오류가 있으면 원래 객체와 안전한 타입을 보존한다."""
    try:
        os.close(fd)
    except BaseException as error:
        name = type(error).__name__
        cleanup_types.append(name if _ERROR_TYPE.fullmatch(name) else "UnknownError")
        return error
    return None


def _walk_parent(parts, held, cleanup_types):
    """루트부터 디렉터리 fd를 따라가며 최종 부모 fd를 유지한다."""
    held.append(os.open("/", _DIRECTORY_FLAGS))
    _directory_info(held[-1], final_parent=not parts)
    for index, name in enumerate(parts):
        held.append(os.open(name, _DIRECTORY_FLAGS, dir_fd=held[-1]))
        _directory_info(held[-1], final_parent=(index == len(parts) - 1))
        close_error = _close_fd(held.pop(-2), cleanup_types)
        if close_error is not None:
            raise close_error
    return held[-1]


def _failure_state(phase, *, install_attempted=False, temp_name=None, target_name=None):
    """부분 실패에서 공개할 고정 상태 필드만 준비한다."""
    return {
        "phase": phase, "install_attempted": install_attempted,
        "temp_name": temp_name, "target_name": target_name, "cleanup_error_types": [],
    }


@contextmanager
def open_parent_pair(root_path: str, config_path: str):
    """두 부모를 첫 작업 전에 검증하고 호출자 작업이 끝날 때까지 유지한다."""
    state = _failure_state("validate_paths")
    held = []
    primary = None
    try:
        *root_parts, root_name = _path_parts(root_path)
        *config_parts, config_name = _path_parts(config_path)
        state["phase"] = "open_root_parent"
        root_parent_fd = _walk_parent(root_parts, held, state["cleanup_error_types"])
        state["phase"] = "open_config_parent"
        config_parent_fd = _walk_parent(config_parts, held, state["cleanup_error_types"])
        state["phase"] = "body"
        yield {
            "root_parent_fd": root_parent_fd, "config_parent_fd": config_parent_fd,
            "root_name": root_name, "config_name": config_name,
        }
    except BaseException as error:
        primary = error
    finally:
        while held:
            close_error = _close_fd(held.pop(), state["cleanup_error_types"])
            if primary is None and close_error is not None:
                state["phase"] = "close_parents"
                primary = close_error
    if primary is not None:
        # 설치 작업에서 이미 남긴 실패 단계에 부모 정리 오류만 더한다.
        prior = getattr(primary, "ledger_io_state", None)
        if (state["phase"] == "body" and type(prior) is dict
                and type(prior.get("cleanup_error_types")) is list):
            prior["cleanup_error_types"].extend(state["cleanup_error_types"])
        else:
            primary.ledger_io_state = state
        raise primary


def _write_all(fd, payload):
    """짧은 쓰기를 이어가되 진행이 멈추면 설치 전에 중단한다."""
    pending = memoryview(payload)
    while pending:
        written = os.write(fd, pending)
        if written == 0:
            raise OSError(errno.EIO, "ledger_temp_write_no_progress")
        pending = pending[written:]


def _read_digest(fd, expected_size):
    """같은 fd의 바이트를 끝까지 검증하며 예상 길이를 넘는 읽기를 제한한다."""
    digest = sha256()
    size = 0
    while size <= expected_size:
        chunk = os.read(fd, min(65536, expected_size + 1 - size))
        if not chunk:
            break
        digest.update(chunk)
        size += len(chunk)
    return size, digest.hexdigest()


def install_verified_bytes(parent_fd: int, target_name: str, payload: bytes) -> dict:
    """검증된 부모 fd에서 같은 fd로 읽어 확인한 바이트를 배타 설치한다."""
    state = _failure_state("validate_inputs")
    fd = None
    primary = None
    try:
        target_name = _leaf_name(target_name)
        state["target_name"] = target_name
        if type(parent_fd) is not int or parent_fd < 0 or type(payload) is not bytes:
            raise ValueError("invalid_ledger_install_inputs")
        _directory_info(parent_fd, final_parent=True)
        state["phase"] = "open_temp"
        temp_name = f".ledger-{token_hex(16)}.tmp"
        state["temp_name"] = temp_name
        fd = os.open(temp_name, _TEMP_FLAGS, 0o600, dir_fd=parent_fd)
        state["phase"] = "write_temp"
        _write_all(fd, payload)
        state["phase"] = "fsync_temp"
        os.fsync(fd)
        state["phase"] = "rewind_temp"
        os.lseek(fd, 0, os.SEEK_SET)
        state["phase"] = "read_temp"
        size, digest = _read_digest(fd, len(payload))
        state["phase"] = "verify_temp"
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600):
            raise PermissionError("ledger_temp_owner_or_mode_mismatch")
        if size != len(payload) or info.st_size != size or digest != sha256(payload).hexdigest():
            raise OSError(errno.EIO, "ledger_temp_bytes_mismatch")

        state["phase"] = "link_target"
        state["install_attempted"] = True
        os.link(temp_name, target_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd, follow_symlinks=False)
        state["phase"] = "verify_target"
        target = os.stat(target_name, dir_fd=parent_fd, follow_symlinks=False)
        if (target.st_dev, target.st_ino) != (info.st_dev, info.st_ino):
            raise OSError(errno.EIO, "ledger_target_identity_mismatch")
        state["phase"] = "unlink_temp"
        os.unlink(temp_name, dir_fd=parent_fd)
        state["phase"] = "fsync_parent"
        os.fsync(parent_fd)
    except BaseException as error:
        primary = error
    finally:
        # 실패 뒤 이름을 정리하지 않고 이 함수가 연 fd만 한 번 닫는다.
        if fd is not None:
            close_error = _close_fd(fd, state["cleanup_error_types"])
            if primary is None and close_error is not None:
                state["phase"] = "close_temp"
                primary = close_error
    if primary is not None:
        primary.ledger_io_state = state
        raise primary
    return {"sha256": digest, "dev": info.st_dev, "ino": info.st_ino, "size": size}


_PROTECTION_GROUPS = frozenset({
    "protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots",
})
_PATH_COLLECTIONS = (list, tuple, set, frozenset)
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_GIT_COMMIT_HEX = re.compile(r"[0-9a-fA-F]{40}")
_ACTIVATION_DECISION_ID = re.compile(r"VERI-LEDGER-ACT-[0-9]{8}-[0-9]{3}")
_UTC_DATETIME = re.compile(
    r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"|[0-9]{8}T[0-9]{6})(?:[.,][0-9]+)?Z"
)


def _require_text(value):
    """JSON 문자열이 UTF-8로 표현 가능한지 확인한다."""
    if type(value) is not str:
        raise ValueError("invalid_ledger_string")
    try:
        value.encode("utf-8")
    except UnicodeError:
        raise ValueError("invalid_ledger_string") from None


def _require_path(path):
    """파일이나 디렉터리 이름이 있는 정규 절대 경로를 확인한다."""
    _require_text(path)
    _path_parts(path)


def _require_policy_path(path):
    """보호 경계 비교에서는 파일시스템 최상위도 정규 경로로 취급한다."""
    if type(path) is not str or path != "/":
        _require_path(path)


def _protected_roots(protected_sets, code_root):
    """명시된 네 묶음을 복사하고 실행 코드 루트를 추가한다."""
    if type(protected_sets) is not dict:
        raise ValueError("invalid_ledger_protected_sets")
    snapshot = protected_sets.copy()
    if snapshot.keys() != _PROTECTION_GROUPS:
        raise ValueError("invalid_ledger_protected_sets")
    roots = []
    for entries in snapshot.values():
        if type(entries) not in _PATH_COLLECTIONS:
            raise ValueError("invalid_ledger_protected_group")
        group = tuple(entries)
        if not group:
            raise ValueError("invalid_ledger_protected_group")
        roots.extend(group)
    roots.append(code_root)
    for root in roots:
        _require_policy_path(root)
    return tuple(roots)


def _same_or_below(path, root):
    """경로 성분 경계를 기준으로 동등 관계와 하위 관계를 확인한다."""
    return path == root or path.startswith(root.rstrip("/") + "/")


def _check_paths(paths, roots):
    """검증된 보호 집합 안에 대상 경로가 하나라도 있으면 거부한다."""
    for path in paths:
        _require_policy_path(path)
        if any(_same_or_below(path, root) for root in roots):
            raise ValueError("ledger_path_protected")


def validate_protected_paths(paths, *, protected_sets, code_root):
    """명시 인자로 전달된 경계에서만 대상 경로의 위치를 검증한다."""
    if type(paths) not in _PATH_COLLECTIONS:
        raise ValueError("invalid_ledger_paths")
    _check_paths(tuple(paths), _protected_roots(protected_sets, code_root))


def _require_digest(value):
    """SHA-256은 소문자 16진수 64자리 문자열로 받는다."""
    if type(value) is not str or _SHA256_HEX.fullmatch(value) is None:
        raise ValueError("invalid_ledger_sha256")


def _require_integer(value):
    """bool과 실수를 JSON 정수 필드에서 거부한다."""
    if type(value) is not int:
        raise ValueError("invalid_ledger_integer")


def _require_git_commit(value):
    """launcher와 같은 40자리 hex 형식을 검사하고 원문을 유지한다."""
    if type(value) is not str or _GIT_COMMIT_HEX.fullmatch(value) is None:
        raise ValueError("invalid_ledger_git_commit")


def _require_activation_decision_id(value):
    """Veri의 활성화 결정 ID를 원문 형식 그대로 검사한다."""
    if type(value) is not str or _ACTIVATION_DECISION_ID.fullmatch(value) is None:
        raise ValueError("invalid_ledger_activation_decision_id")


def _require_temp_absence_checked(value):
    """독립 확인 기록에는 JSON true만 허용한다."""
    if value is not True:
        raise ValueError("invalid_ledger_temp_absent_checked")


def _require_utc(value):
    """UTC Z 표기와 실제 달력 날짜 및 시각을 확인한다."""
    if type(value) is not str or _UTC_DATETIME.fullmatch(value) is None:
        raise ValueError("invalid_ledger_utc")
    try:
        datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("invalid_ledger_utc") from None


def _validate_fields(payload, fields):
    """객체의 키와 해당 필드의 타입 및 형식을 확인한다."""
    if type(payload) is not dict or payload.keys() != fields.keys():
        raise ValueError("invalid_ledger_document_keys")
    for name, validate in fields.items():
        validate(payload[name])


def _validate_tool(tool):
    """기록에 포함된 tool 객체도 고정 키 집합으로 검증한다."""
    _validate_fields(tool, {"path": _require_text, "sha256": _require_digest, "git_commit": _require_text})


def _validate_decision_roots(roots):
    """결정 문서의 각 보호 목록에 정규 절대 경로를 사전순으로 요구한다."""
    if type(roots) is not list or not roots:
        raise ValueError("invalid_ledger_decision_roots")
    for root in roots:
        _require_policy_path(root)
    if roots != sorted(set(roots)):
        raise ValueError("invalid_ledger_decision_root_order")


def _validate_lake_root_source(source):
    """lake 출처 객체의 고정 키와 필드 형식을 확인한다."""
    _validate_fields(source, {
        "env_file": _require_path, "anchor_dir": _require_policy_path, "raw_value": _require_text,
    })


def _validate_path_decision(decision):
    """결정 내부의 보호 경계와 lake 출처를 문자열로만 대조한다."""
    paths = (
        decision["root_path"], decision["config_path"],
        decision["activation_path"], decision["locator_path"],
    )
    if len(set(paths)) != len(paths):
        raise ValueError("ledger_decision_paths_not_distinct")
    roots = tuple(root for group in _PROTECTION_GROUPS for root in decision[group])
    _check_paths(paths, roots)

    source = decision["lake_root_source"]
    anchor = source["anchor_dir"]
    if (posixpath.split(source["env_file"]) != (anchor, ".env")
            or anchor not in decision["protected_checkout_roots"]):
        raise ValueError("ledger_lake_source_anchor_mismatch")

    # 상대 값은 anchor에 붙이고 선행 슬래시를 하나로 통일해 어휘적으로 정규화한다.
    raw_value = source["raw_value"]
    joined = posixpath.join(anchor, raw_value)
    lake_root = posixpath.normpath("/" + joined.lstrip("/"))
    if "\0" in raw_value or lake_root not in decision["protected_lake_roots"]:
        raise ValueError("ledger_lake_source_root_mismatch")


_PROJECT_BINDING_FIELDS = {
    "path_decision_path": _require_path, "path_decision_sha256": _require_digest,
    "locator_path": _require_path,
}


_DOCUMENT_SPECS = {
    "record": ("elp-calibration-ledger-bootstrap/v1", {
        "schema": _require_text, "root": _require_path, "config_path": _require_path,
        "created_at_utc": _require_utc, "uid": _require_integer, "path_decision_id": _require_text,
        "tool": _validate_tool,
    }),
    "config": ("elp-calibration-ledger-config/v1", {
        "schema": _require_text, "root": _require_path, "bootstrap_record_sha256": _require_digest,
        "path_decision_id": _require_text,
    }),
    "activation": ("elp-calibration-ledger-activation/v1", {
        "schema": _require_text, "decision_id": _require_text, "path_decision_id": _require_text,
        "config_path": _require_path, "config_sha256": _require_digest, "record_sha256": _require_digest,
        "root_path": _require_path, "root_dev": _require_integer, "root_ino": _require_integer,
        "verified_at_utc": _require_utc,
    }),
    "locator": ("elp-calibration-ledger-locator/v1", {
        "schema": _require_text, "activation_path": _require_path, "activation_sha256": _require_digest,
    }),
    "path_decision": ("elp-calibration-ledger-path-decision/v1", {
        "schema": _require_text, "decision_id": _require_text, "decided_at_utc": _require_utc,
        "root_path": _require_path, "config_path": _require_path, "activation_path": _require_path,
        "locator_path": _require_path, "protected_checkout_roots": _validate_decision_roots,
        "protected_lake_roots": _validate_decision_roots, "hermes_cache_roots": _validate_decision_roots,
        "temp_roots": _validate_decision_roots, "lake_root_source": _validate_lake_root_source,
    }),
    "deployment_trust": ("elp-calibration-trust/v1", {"schema": _require_text, **_PROJECT_BINDING_FIELDS}),
    "basis_attestation": ("elp-calibration-project-basis/v1", {
        "schema": _require_text, "decision_id": _require_text, **_PROJECT_BINDING_FIELDS,
        "expected_trust_copy_sha256": _require_digest,
    }),
    "verified_install": ("elp-calibration-ledger-verified-install/v1", {
        "schema": _require_text, "activation_decision_id": _require_activation_decision_id,
        "path_decision_id": _require_text, "root_path": _require_path,
        "root_dev": _require_integer, "root_ino": _require_integer, "config_path": _require_path,
        "config_sha256": _require_digest, "record_sha256": _require_digest,
        "tool_sha256": _require_digest, "tool_git_commit": _require_git_commit,
        "temp_absent_checked": _require_temp_absence_checked,
    }),
}


def _validate_document(kind, payload):
    """문서 종류별로 정의된 v1 스키마만 허용한다."""
    if type(kind) is not str or kind not in _DOCUMENT_SPECS:
        raise ValueError("invalid_ledger_document_kind")
    schema, fields = _DOCUMENT_SPECS[kind]
    _validate_fields(payload, fields)
    if payload["schema"] != schema:
        raise ValueError("unsupported_ledger_document_schema")
    if kind == "path_decision":
        _validate_path_decision(payload)


def _unique_json_keys(pairs):
    """중첩 객체를 포함해 디코딩 후 같은 키가 두 번 나오면 거부한다."""
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_ledger_document_key")
        result[key] = value
    return result


def _reject_json_constant(_value):
    """JSON 규격 밖의 비유한 상수를 거부한다."""
    raise ValueError("nonfinite_ledger_document_number")


def parse_document(kind, raw):
    """원본 UTF-8 바이트를 읽고 계약의 정확한 스키마를 검증한다."""
    if type(raw) is not bytes or raw.startswith(b"\xef\xbb\xbf"):
        raise ValueError("invalid_ledger_document_bytes")
    try:
        payload = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_unique_json_keys, parse_constant=_reject_json_constant,
        )
    except (UnicodeError, json.JSONDecodeError, RecursionError):
        raise ValueError("invalid_ledger_document_json") from None
    _validate_document(kind, payload)
    return payload


def encode_document(kind, payload):
    """동일한 스키마로 검증한 뒤 UTF-8 JSON과 마지막 개행을 반환한다."""
    if type(payload) is dict:
        payload = payload.copy()
        if kind == "record" and type(payload.get("tool")) is dict:
            payload["tool"] = payload["tool"].copy()
        elif type(kind) is str and kind == "path_decision":
            for name in _PROTECTION_GROUPS | {"lake_root_source"}:
                value = payload.get(name)
                if type(value) in (list, dict):
                    payload[name] = value.copy()
    _validate_document(kind, payload)
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return (serialized + "\n").encode("utf-8")


def validate_project_binding(project_basis, deployment_copy) -> None:
    """배포 사본의 세 값을 호출자가 별도로 공급한 프로젝트 기준과 대조한다."""
    if type(project_basis) is not dict or type(deployment_copy) is not dict:
        raise ValueError("invalid_ledger_project_binding")
    basis = project_basis.copy()
    deployment = deployment_copy.copy()
    _validate_fields(basis, _PROJECT_BINDING_FIELDS)
    _validate_document("deployment_trust", deployment)
    if any(basis[name] != deployment[name] for name in _PROJECT_BINDING_FIELDS):
        raise ValueError("ledger_project_binding_mismatch")


def validate_decision_bindings(decision, *, record, config, activation, locator, locator_path) -> None:
    """결정과 네 문서 및 명시된 locator 경로의 A2-2 필드를 대조한다."""
    if any(type(document) is not dict for document in (decision, record, config, activation, locator)):
        raise ValueError("invalid_ledger_decision_binding")
    decision, record, config, activation, locator = (
        document.copy() for document in (decision, record, config, activation, locator)
    )
    bindings = {
        "root_path": (record.get("root"), config.get("root"), activation.get("root_path")),
        "config_path": (record.get("config_path"), activation.get("config_path")),
        "activation_path": (locator.get("activation_path"),),
        "locator_path": (locator_path,),
        "decision_id": (
            record.get("path_decision_id"), config.get("path_decision_id"), activation.get("path_decision_id"),
        ),
    }
    for name, values in bindings.items():
        expected = decision.get(name)
        if name == "decision_id":
            _require_text(expected)
        else:
            _require_path(expected)
        if any(type(value) is not str or value != expected for value in values):
            raise ValueError("ledger_decision_binding_mismatch")


_READER_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
_RECORD_NAME = "bootstrap-record.json"
_INSTALLED_CONTEXT_FIELDS = {
    "root_path": _require_path, "expected_record_sha256": _require_digest,
    "expected_config_sha256": _require_digest, "expected_root_dev": _require_integer,
    "expected_root_ino": _require_integer,
}


def _verification_inputs(context, specific_fields):
    """신뢰 context에서 검증에 쓰는 필드와 보호 경계를 작업 전에 복사한다."""
    fields = {"config_path": _require_path, "path_decision_id": _require_text, **specific_fields}
    required = fields.keys() | {"protected_sets", "code_root"}
    if type(context) is not dict:
        raise ValueError("invalid_ledger_verification_context")
    snapshot = context.copy()
    if not required <= snapshot.keys():
        raise ValueError("invalid_ledger_verification_context")
    values = {name: snapshot[name] for name in fields}
    _validate_fields(values, fields)
    roots = _protected_roots(snapshot["protected_sets"], snapshot["code_root"])
    return values, roots


@contextmanager
def _verification_fds():
    """검증 fd들을 한 번씩 닫고 작업 또는 호출자의 최초 예외를 보존한다."""
    held = []
    cleanup_types = []
    primary = None
    try:
        yield held, cleanup_types
    except BaseException as error:
        primary = error
    finally:
        while held:
            close_error = _close_fd(held.pop(), cleanup_types)
            if primary is None and close_error is not None:
                primary = close_error
        if primary is not None:
            if cleanup_types:
                prior = getattr(primary, "ledger_io_state", None)
                if type(prior) is dict and type(prior.get("cleanup_error_types")) is list:
                    prior["cleanup_error_types"].extend(cleanup_types)
                else:
                    primary.ledger_io_state = _failure_state("verify_cleanup")
                    primary.ledger_io_state["cleanup_error_types"].extend(cleanup_types)
            raise primary


def _verified_entry(parent_fd, name, flags, entry_type, mode, held):
    """이름을 fd 기준으로 열고 같은 fd의 형식·권한·소유를 확인한다."""
    fd = os.open(name, flags, dir_fd=parent_fd)
    held.append(fd)
    info = os.fstat(fd)
    if (stat.S_IFMT(info.st_mode) != entry_type or stat.S_IMODE(info.st_mode) != mode
            or info.st_uid != os.getuid()):
        raise PermissionError("ledger_verified_entry_type_owner_or_mode_mismatch")
    return fd, info


def _verify_entry_name(parent_fd, name, info):
    """열린 fd와 부모에 남은 이름의 dev/ino 일치를 확인한다."""
    named = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if (named.st_dev, named.st_ino) != (info.st_dev, info.st_ino):
        raise OSError(errno.EIO, "ledger_verified_entry_identity_mismatch")


def _read_document_bytes(fd, initial):
    """바이트를 한 fd에서 읽고 읽는 동안 파일 상태가 바뀌지 않았는지 확인한다."""
    data = bytearray()
    while len(data) <= initial.st_size:
        chunk = os.read(fd, min(65536, initial.st_size + 1 - len(data)))
        if not chunk:
            break
        data.extend(chunk)
    final = os.fstat(fd)
    if (len(data) != initial.st_size or final.st_size != initial.st_size
            or final.st_mtime_ns != initial.st_mtime_ns or final.st_ctime_ns != initial.st_ctime_ns
            or final.st_mode != initial.st_mode or final.st_uid != initial.st_uid):
        raise OSError(errno.EIO, "ledger_verified_document_changed")
    return bytes(data)


def _read_document_at(kind, parent_fd, name, held, *, expected_sha=None):
    """같은 fd의 바이트로 해시와 엄격한 문서 형식을 검증한다."""
    fd, info = _verified_entry(parent_fd, name, _READER_FLAGS, stat.S_IFREG, 0o600, held)
    raw = _read_document_bytes(fd, info)
    digest = sha256(raw).hexdigest()
    if expected_sha is not None and digest != expected_sha:
        raise ValueError("ledger_verified_document_sha256_mismatch")
    document = parse_document(kind, raw)
    _verify_entry_name(parent_fd, name, info)
    return document, digest


def _open_path_parent(path, held, cleanup_types):
    """절대 경로의 부모를 슬래시부터 no-follow로 열고 마지막 이름을 분리한다."""
    *parts, name = _path_parts(path)
    return _walk_parent(parts, held, cleanup_types), name


def _verify_config_root_record(fixed, expected, roots, held, cleanup_types, *, preissue):
    """고정 config와 그 안의 root를 검증하고 root fd에서 bootstrap 기록을 검사한다."""
    config_path = fixed["config_path"]
    path_decision_id = fixed["path_decision_id"]
    config_parent, config_name = _open_path_parent(config_path, held, cleanup_types)
    config, config_digest = _read_document_at(
        "config", config_parent, config_name, held, expected_sha=expected["config_sha256"],
    )
    root_path = config["root"]
    if (root_path != expected["root_path"] or config["path_decision_id"] != path_decision_id
            or config["bootstrap_record_sha256"] != expected["record_sha256"]):
        raise ValueError("ledger_config_binding_mismatch")
    _check_paths((root_path,), roots)
    if _same_or_below(root_path, config_path) or _same_or_below(config_path, root_path):
        raise ValueError("ledger_config_root_overlap")

    root_parent, root_name = _open_path_parent(root_path, held, cleanup_types)
    root_fd, info = _verified_entry(root_parent, root_name, _DIRECTORY_FLAGS, stat.S_IFDIR, 0o700, held)
    if (info.st_dev, info.st_ino) != (expected["root_dev"], expected["root_ino"]):
        raise ValueError("ledger_root_identity_mismatch")

    record, record_digest = _read_document_at(
        "record", root_fd, _RECORD_NAME, held, expected_sha=config["bootstrap_record_sha256"],
    )
    if (record["root"] != root_path or record["config_path"] != config_path
            or record["path_decision_id"] != path_decision_id or record["uid"] != os.getuid()):
        raise ValueError("ledger_record_binding_mismatch")

    if preissue:
        for parent_fd in (root_fd, config_parent):
            if any(name.startswith(".ledger-") and name.endswith(".tmp") for name in os.listdir(parent_fd)):
                raise ValueError("ledger_bootstrap_temp_present")
    _verify_entry_name(root_parent, root_name, info)
    verified = {
        "root_fd": root_fd, "root_path": root_path, "config_path": config_path,
        "path_decision_id": path_decision_id, "config_sha256": config_digest, "record_sha256": record_digest,
        "root_dev": info.st_dev, "root_ino": info.st_ino,
    }
    if preissue:
        # 발급자는 SHA를 대조한 바이트에서 파싱된 기록을 같은 검증 구간에서 받는다.
        verified["record"] = record
    return verified


@contextmanager
def verify_installed_bootstrap(context):
    """발급 전 설치 상태를 대조하고 열린 root fd와 검증한 기록을 제공한다."""
    fixed, roots = _verification_inputs(context, _INSTALLED_CONTEXT_FIELDS)
    _check_paths((fixed["config_path"], fixed["root_path"]), roots)
    expected = {"root_path": fixed["root_path"]}
    for name in _INSTALLED_CONTEXT_FIELDS.keys() - {"root_path"}:
        expected[name.removeprefix("expected_")] = fixed[name]
    with _verification_fds() as (held, cleanup_types):
        yield _verify_config_root_record(fixed, expected, roots, held, cleanup_types, preissue=True)


@contextmanager
def verify_activated_ledger(context):
    """고정 locator부터 기록까지 연결을 검증한 뒤 열린 root fd를 제공한다."""
    fixed, roots = _verification_inputs(context, {"locator_path": _require_path})
    locator_path = fixed["locator_path"]
    _check_paths((locator_path, fixed["config_path"]), roots)
    with _verification_fds() as (held, cleanup_types):
        locator_parent, locator_name = _open_path_parent(locator_path, held, cleanup_types)
        locator, _ = _read_document_at("locator", locator_parent, locator_name, held)
        activation_path = locator["activation_path"]
        _check_paths((activation_path,), roots)
        activation_parent, activation_name = _open_path_parent(activation_path, held, cleanup_types)
        activation, activation_digest = _read_document_at(
            "activation", activation_parent, activation_name, held, expected_sha=locator["activation_sha256"],
        )
        if (activation["config_path"] != fixed["config_path"]
                or activation["path_decision_id"] != fixed["path_decision_id"]):
            raise ValueError("ledger_activation_binding_mismatch")
        verified = _verify_config_root_record(fixed, activation, roots, held, cleanup_types, preissue=False)
        verified.update(locator_path=locator_path, activation_path=activation_path,
                        activation_sha256=activation_digest, decision_id=activation["decision_id"])
        yield verified

"""교정 ledger에 사용할 공통 fd I/O 경계다."""

from contextlib import contextmanager
import errno
from hashlib import sha256
import os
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

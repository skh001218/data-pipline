"""교정 ledger의 root, record, config를 최초 한 번 설치한다."""

from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from itertools import combinations
import os
import re
import stat
from threading import Lock

from scripts import resource_calibration_ledger as common


_RECORD_NAME = "bootstrap-record.json"
_ROOT_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_UMASK_LOCK = Lock()


def _error_type(error):
    name = type(error).__name__
    return name if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", name) else "UnknownError"


def _validate_paths(paths, protected_sets, code_root):
    """공통 경로 정책을 적용하고 작업 대상 간 포함 관계를 거부한다."""
    common.validate_protected_paths(paths, protected_sets=protected_sets, code_root=code_root)
    for left, right in combinations(paths, 2):
        if left == right or left.startswith(right + "/") or right.startswith(left + "/"):
            raise ValueError("ledger_paths_overlap")


def _require_absent(fd, name):
    """기존 객체는 종류에 관계없이 덮어쓰지 않는다."""
    try:
        os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    raise FileExistsError("ledger_target_exists")


def _observe(fd, name):
    """획득한 디렉터리 fd에서만 잔존 상태를 확인한다."""
    if name is None:
        return {"state": "absent"}
    if fd is None:
        return {"state": "unknown", "error_type": "ObservationUnavailable"}
    try:
        info = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return {"state": "absent"}
    except Exception as error:
        return {"state": "unknown", "error_type": _error_type(error)}
    return {
        "state": "present", "dev": info.st_dev, "ino": info.st_ino,
        "size": info.st_size, "mode": stat.S_IMODE(info.st_mode),
    }


class _Installation:
    """설치 단계와 파일별 위치를 작업별로 유지한다."""

    def __init__(self, first, second, *, has_record=False):
        self.phase = "validate_request"
        self.started = False
        self.second_attempted = False
        self.cleanup_errors = []
        self.first = first
        self.second = second
        self.parents = {}
        self.names = {first: "", second: ""}
        self.temps = {second: None}
        if has_record:
            self.names["record"] = _RECORD_NAME
            self.temps["record"] = None
        else:
            self.temps[first] = None

    def remember_pair(self, pair):
        # 원본 부모 close가 실패해도 같은 디렉터리에서 재조회할 수 있다.
        for key, prefix in ((self.first, "root"), (self.second, "config")):
            self.names[key] = pair[f"{prefix}_name"]
            self.parents[key] = os.dup(pair[f"{prefix}_parent_fd"])

    @contextmanager
    def cleanup(self, phase, action, *args):
        primary = None
        try:
            yield
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                action(*args)
            except BaseException as error:
                self.cleanup_errors.append(_error_type(error))
                if primary is None:
                    self.phase = phase
                    raise

    @contextmanager
    def creation_mask(self):
        # 두 설치 API 사이에 프로세스 umask의 설정·복원 구간이 겹치지 않도록 한다.
        with _UMASK_LOCK:
            self.phase = "set_umask"
            previous = os.umask(0o077)
            with self.cleanup("restore_umask", os.umask, previous):
                yield

    def install(self, key, fd, payload):
        self.phase = f"{key}.install"
        try:
            # encode_document가 검증한 바이트와 같은 fd에서 다시 읽은 SHA가 일치해야 한다.
            installed = common.install_verified_bytes(fd, self.names[key], payload)
        except BaseException as error:
            state = getattr(error, "ledger_io_state", {})
            self.phase = f"{key}.{state.get('phase', 'install')}"
            self.temps[key] = state.get("temp_name")
            if key == self.second:
                self.second_attempted = state.get("install_attempted", False)
            raise
        if key == self.second:
            self.second_attempted = True
        return installed

    def failure(self, error, observations):
        state = getattr(error, "ledger_io_state", {})
        phase = self.phase
        if phase == "open_parents":
            phase = state.get("phase", phase)
        return {
            "phase": phase, "error_type": _error_type(error),
            "cleanup_error_types": self.cleanup_errors + state.get("cleanup_error_types", []),
            "states": observations,
        }

    def _observe_all(self):
        states = {
            key: _observe(self.parents.get(key), name)
            for key, name in self.names.items()
            if key != "record"
        }
        if "record" in self.names:
            # root 이름의 조회 결과와 별개로, 확인해 둔 root fd에서 기록을 관찰한다.
            record_parent = self.parents.get("record")
            root_absent = record_parent is None and states[self.first]["state"] == "absent"
            for key, name in (("record", _RECORD_NAME), ("record_tmp", self.temps["record"])):
                states[key] = {"state": "absent"} if root_absent else _observe(record_parent, name)
        for key in (self.first, self.second):
            if key in self.temps:
                states[f"{key}_tmp"] = _observe(self.parents.get(key), self.temps[key])
        return states

    def finish(self, error):
        # 마지막 관찰 fd의 close 오류도 반환에 반영할 수 있도록 먼저 상태를 확보한다.
        try:
            observations = self._observe_all()
        finally:
            for fd in reversed(tuple(self.parents.values())):
                try:
                    os.close(fd)
                except BaseException as cleanup_error:
                    self.cleanup_errors.append(_error_type(cleanup_error))
                    if error is None:
                        self.phase = "close_observation_fds"
                        error = cleanup_error
        if error is None:
            return None
        if not isinstance(error, Exception):
            raise error
        return self.failure(error, observations)


def _create_root(work, pair, record_bytes):
    fd = pair["root_parent_fd"]
    name = pair["root_name"]
    work.phase = "mkdir_root"
    work.started = True
    os.mkdir(name, 0o700, dir_fd=fd)
    work.phase = "open_root"
    root_fd = os.open(name, _ROOT_FLAGS, dir_fd=fd)
    with work.cleanup("close_root", os.close, root_fd):
        work.phase = "verify_root"
        info = os.fstat(root_fd)
        target = os.stat(name, dir_fd=fd, follow_symlinks=False)
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            raise PermissionError("ledger_root_owner_or_mode_mismatch")
        if (target.st_dev, target.st_ino) != (info.st_dev, info.st_ino):
            raise OSError("ledger_root_identity_mismatch")
        work.parents["record"] = os.dup(root_fd)
        work.install("record", root_fd, record_bytes)
        # record 설치 원형에서 root fd를 fsync한 뒤 상위 이름을 동기화한다.
        work.phase = "fsync_root_parent"
        os.fsync(fd)
    return info


def bootstrap(request, *, protected_sets, code_root):
    """고정 합성 입력으로 bootstrap을 설치하고 성공 또는 잔존 상태를 반환한다."""
    work = _Installation("root", "config", has_record=True)
    error = None
    try:
        request = deepcopy(request)
        root = request["root_path"]
        config = request["config_path"]
        decision_id = request["path_decision_id"]
        _validate_paths((root, config), deepcopy(protected_sets), code_root)
        record_bytes = common.encode_document("record", {
            "schema": "elp-calibration-ledger-bootstrap/v1",
            "root": root, "config_path": config, "uid": os.getuid(),
            "path_decision_id": decision_id, "created_at_utc": request["created_at_utc"],
            "tool": request["tool"],
        })
        record_sha = sha256(record_bytes).hexdigest()
        config_bytes = common.encode_document("config", {
            "schema": "elp-calibration-ledger-config/v1",
            "root": root, "bootstrap_record_sha256": record_sha, "path_decision_id": decision_id,
        })
        work.phase = "open_parents"
        with common.open_parent_pair(root, config) as pair:
            work.phase = "retain_observation_fds"
            work.remember_pair(pair)
            work.phase = "check_root_absent"
            _require_absent(pair["root_parent_fd"], pair["root_name"])
            work.phase = "check_config_absent"
            _require_absent(pair["config_parent_fd"], pair["config_name"])
            # 첫 변경 전에 확보한 config 부모 fd에서 잔존 임시 이름만 검사한다.
            work.phase = "scan_config_parent"
            if any(name.startswith(".ledger-") and name.endswith(".tmp")
                   for name in os.listdir(pair["config_parent_fd"])):
                raise ValueError("ledger_bootstrap_temp_present")
            with work.creation_mask():
                info = _create_root(work, pair, record_bytes)
                installed = work.install("config", pair["config_parent_fd"], config_bytes)
            work.phase = "close_parents"
        result = {
            "status": "installed_unverified", "root_path": root, "config_path": config,
            "record_path": f"{root}/{_RECORD_NAME}", "record_sha256": record_sha,
            "config_sha256": installed["sha256"], "root_dev": info.st_dev,
            "root_ino": info.st_ino, "path_decision_id": decision_id,
        }
    except BaseException as caught:
        error = caught
    failure = work.finish(error)
    if failure is None:
        return result
    if work.second_attempted:
        status = "install_attempted_unknown"
    elif work.started:
        status = "failed_before_install"
    else:
        status = "precheck_failed"
    return {"status": status, **failure}

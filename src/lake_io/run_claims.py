"""v15 월분할 run ID를 로컬 lake에 배타적으로 예약한다."""

from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re
import secrets
import stat
from uuid import uuid4

from .local import LocalBackend, ManifestError, _check_name, _fsync_dir, _read_metadata


_SOURCE_ID = re.compile(r"[0-9a-f]{64}")
_RUN_NAMESPACES = ("_claims", "_bronze_runs", "_runs", "_bronze_run_ids")


class RunClaimExistsError(ManifestError):
    """이미 사용한 ID이므로 새 실행에 쓸 수 없다."""


class RunClaimWriteError(ManifestError):
    """예약 쓰기 실패와 재조회 결과를 전달한다."""

    def __init__(self, claim_exists: bool | None):
        self.claim_exists = claim_exists
        status = {True: "존재", False: "없음", None: "확인 실패"}[claim_exists]
        super().__init__(f"run 예약 쓰기 실패 (재조회: {status})")


@dataclass(frozen=True, slots=True)
class _RunClaim:
    run_id: str
    source_file_id: str
    code_version: str
    created_at: str
    claim_token: str = field(repr=False)


def _entry_exists(backend: LocalBackend, path: Path) -> bool:
    """심볼릭 링크를 허용하지 않고 일반 파일 여부와 무관하게 기존 이름을 차단한다."""
    try:
        backend._data_path(path).lstat()
    except FileNotFoundError:
        return False
    return True


def _check_directory(backend: LocalBackend, path: Path, *, allow_missing: bool = False) -> None:
    try:
        mode = backend._data_path(path).lstat().st_mode
    except FileNotFoundError:
        if allow_missing:
            return
        raise
    if not stat.S_ISDIR(mode):
        raise ManifestError("run 예약 경로에 디렉터리가 아닌 항목이 있음")


def _install_claim(path: Path, claim: _RunClaim) -> None:
    temporary = path.with_name(f".{uuid4().hex}.tmp")
    stream = temporary.open("x", encoding="utf-8")
    try:
        with stream:
            json.dump(asdict(claim), stream)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError as error:
            raise RunClaimExistsError("이미 사용한 run ID") from error
    except BaseException as error:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            error.add_note("run 예약 임시 파일 정리 실패")
        raise
    temporary.unlink()
    _fsync_dir(path.parent)


def create_run_claim(
    backend: LocalBackend, run_id: str, source_file_id: str, *, code_version: str
) -> _RunClaim:
    """초기화된 data 아래에 새 예약을 기록하고 실행에 필요한 메모리 값을 반환한다."""
    if backend.policy.mode != "real":
        raise ValueError("run 예약은 real 분할 정책만 허용함")
    if type(run_id) is not str:
        raise ValueError("잘못된 run ID")
    _check_name(run_id)
    if type(source_file_id) is not str or not _SOURCE_ID.fullmatch(source_file_id):
        raise ValueError("source_file_id는 소문자 SHA-256 hex 64자여야 함")
    if type(code_version) is not str or not code_version:
        raise ValueError("호출자가 비어 있지 않은 코드 버전을 제공해야 함")

    namespace = backend.data / "_manifests"
    path = namespace / "_claims" / f"{run_id}.json"
    _check_directory(backend, backend.data)
    _check_directory(backend, namespace, allow_missing=True)
    for name in _RUN_NAMESPACES:
        directory = namespace / name
        _check_directory(backend, directory, allow_missing=True)
        if _entry_exists(backend, directory / path.name):
            raise RunClaimExistsError("이미 사용한 run ID")

    claim = _RunClaim(
        run_id, source_file_id, code_version, datetime.now(UTC).isoformat(), secrets.token_hex(16)
    )
    try:
        namespace.mkdir(exist_ok=True)
        path.parent.mkdir(exist_ok=True)
        # 새 하위 디렉터리의 이름도 동기화한 뒤 예약 파일을 설치한다.
        _fsync_dir(backend.data)
        _fsync_dir(namespace)
        _install_claim(path, claim)
    except BaseException as error:
        # link 또는 이후 동기화가 실패해도 예약이 보일 수 있다.
        try:
            exists = _entry_exists(backend, path)
        except Exception:
            exists = None
        if not isinstance(error, Exception) or isinstance(error, RunClaimExistsError):
            raise
        raise RunClaimWriteError(exists) from error
    return claim


def verify_run_claim(backend: LocalBackend, claim: _RunClaim) -> None:
    """예약 파일과 메모리의 실행 식별자를 대조한다. 디스크 토큰은 반환하지 않는다."""
    path = backend.data / "_manifests" / "_claims" / f"{claim.run_id}.json"
    _check_name(claim.run_id)
    try:
        raw = _read_metadata(backend._data_path(path))
    except (OSError, ValueError, ManifestError):
        # 파싱 오류의 원문과 파일 내용은 호출자 진단에 포함하지 않는다.
        raise ManifestError("run 예약을 확인할 수 없음") from None
    if (raw is None or raw.keys() != _RunClaim.__dataclass_fields__.keys()
            or raw["run_id"] != claim.run_id or raw["source_file_id"] != claim.source_file_id
            or raw["claim_token"] != claim.claim_token):
        raise ManifestError("run 예약의 실행 식별자가 일치하지 않음")

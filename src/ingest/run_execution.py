"""월분할 실행의 일회성 자격과 활성화 진입 조건을 관리한다."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from enum import StrEnum
import os
from pathlib import Path
import stat
from typing import TypeVar

from lake_io.local import LocalBackend, ManifestError, _check_name
from lake_io.run_claims import create_run_claim, verify_run_claim


_Result = TypeVar("_Result")


class ExecutionState(StrEnum):
    CLAIMED = "claimed"
    RUNNING = "running"
    ACTIVATION_ATTEMPTED = "activation_attempted"
    FINISHED = "finished"
    ABORTED = "aborted"


class RunExecutionError(RuntimeError):
    """실행 자격이나 활성화 진입 조건을 충족하지 못했다."""


def _data_identity(backend: LocalBackend) -> tuple[Path, int, int]:
    """data 경로 이동과 같은 경로의 디렉터리 교체를 구분한다."""
    try:
        path = backend.data.resolve(strict=True)
        metadata = path.stat(follow_symlinks=False)
    except Exception:
        raise RunExecutionError("실행 자격의 데이터 루트를 확인할 수 없음") from None
    if not stat.S_ISDIR(metadata.st_mode):
        raise RunExecutionError("실행 자격의 데이터 루트는 디렉터리여야 함")
    return path, metadata.st_dev, metadata.st_ino


class RunExecution:
    """월 단위 진입점에서 단일 작성자가 사용하는 일회성 실행 객체."""

    __slots__ = (
        "__backend", "__claim", "__claim_data_identity", "__read_current_active", "__baseline", "__state",
        "__owner_pid",
    )

    def __new__(cls):
        raise TypeError("RunExecution.claim으로 새 예약을 만들어야 함")

    def __reduce_ex__(self, protocol):
        raise TypeError("run 실행은 복제하거나 직렬화할 수 없음")

    @classmethod
    def claim(
        cls,
        backend: LocalBackend,
        run_id: str,
        source_file_id: str,
        *,
        code_version: str,
        read_current_active: Callable[[str], str | None],
    ) -> "RunExecution":
        """영속 예약 직후 현재 활성 run ID 또는 없음(None)을 읽어 고정한다."""
        # 예약 및 사용자 콜백 전에 소유 프로세스를 고정한다. fork 후 재발급하지 않는다.
        owner_pid = os.getpid()
        claim = create_run_claim(backend, run_id, source_file_id, code_version=code_version)
        if os.getpid() != owner_pid:
            raise RunExecutionError("예약을 시작한 프로세스만 실행 자격을 가질 수 있음")
        execution = object.__new__(cls)
        execution.__owner_pid = owner_pid
        execution.__backend = backend
        execution.__claim = claim
        execution.__read_current_active = read_current_active
        execution.__state = ExecutionState.CLAIMED
        # 예약 저장 직후 첫 사용자 콜백이 시작되기 전에 데이터 루트를 고정한다.
        execution.__claim_data_identity = _data_identity(backend)
        execution._require_owner()
        execution.__baseline = cls._read_active(read_current_active, source_file_id)
        execution._check_claim_root()
        return execution

    @staticmethod
    def _read_active(reader: Callable[[str], str | None], source_file_id: str) -> str | None:
        current = reader(source_file_id)
        if current is not None:
            if type(current) is not str:
                raise RunExecutionError("활성 포인터 조회는 run ID 또는 None을 반환해야 함")
            _check_name(current)
        return current

    @property
    def run_id(self) -> str:
        return self.__claim.run_id

    @property
    def source_file_id(self) -> str:
        return self.__claim.source_file_id

    @property
    def state(self) -> ExecutionState:
        return self.__state

    def abort(self) -> None:
        """호출자가 발견한 실패나 중단을 기록하고 실행 자격을 영구 폐기한다."""
        if self.__state is not ExecutionState.FINISHED:
            self.__state = ExecutionState.ABORTED

    @contextmanager
    def running(self) -> Iterator["RunExecution"]:
        """입력 시작부터 활성화 결과 판정과 정리까지 실행 범위를 감싼다."""
        self._require_owner()
        if self.__state is not ExecutionState.CLAIMED:
            self.abort()
            raise RunExecutionError("새로 예약한 실행만 시작할 수 있음")
        try:
            self._verify_claim()
            self.__state = ExecutionState.RUNNING
            yield self
            self._require_owner()
        except BaseException:
            self.abort()
            raise
        else:
            if self.__state is ExecutionState.ACTIVATION_ATTEMPTED:
                self.__state = ExecutionState.FINISHED
            else:
                self.abort()

    def _require_owner(self) -> None:
        """fork로 상속한 메모리 자격을 폐기하며 소유 PID를 갱신하지 않는다."""
        if os.getpid() != self.__owner_pid:
            self.abort()
            raise RunExecutionError("실행 자격은 예약을 시작한 프로세스에만 속함")

    def _require_running(self) -> None:
        self._require_owner()
        if self.__state is not ExecutionState.RUNNING:
            raise RunExecutionError("쓰기에는 진행 중인 run 실행 자격이 필요함")

    def _check_data_root(self, backend: LocalBackend) -> None:
        if _data_identity(backend) != self.__claim_data_identity:
            raise RunExecutionError("실행 자격의 데이터 루트가 예약과 일치하지 않음")

    def _check_claim_root(self) -> None:
        self._require_owner()
        self._check_data_root(self.__backend)
        self._require_owner()

    def _verify_claim(self) -> None:
        self._check_claim_root()
        try:
            verify_run_claim(self.__backend, self.__claim)
        except ManifestError:
            raise
        except Exception:
            raise RunExecutionError("실행 자격의 예약을 확인할 수 없음") from None
        self._check_claim_root()

    def _require_backend_check_state(self) -> None:
        self._require_owner()
        # 교체 콜백 안에서도 대상 루트를 대조한다. 쓰기 진입은 _require_running에서 제한한다.
        if self.__state not in (ExecutionState.RUNNING, ExecutionState.ACTIVATION_ATTEMPTED):
            raise RunExecutionError("backend 확인에는 진행 중이거나 활성화 시도 중인 실행 자격이 필요함")

    def require_backend(self, backend: LocalBackend) -> None:
        """실행 또는 활성화 시도 중 전달된 backend의 data 루트를 예약과 대조한다."""
        try:
            self._require_backend_check_state()
            self._verify_claim()
            self._check_data_root(backend)
            self._require_backend_check_state()
        except ManifestError:
            self.abort()
            raise RunExecutionError("실행 자격의 예약을 확인할 수 없음") from None
        except BaseException:
            self.abort()
            raise

    def _checked_step(self, operation: Callable[[], _Result]) -> _Result:
        try:
            self._require_running()
            self._verify_claim()
            self._require_running()
            result = operation()
            self._check_claim_root()
            return result
        except BaseException:
            self.abort()
            raise

    def stage(self, operation: Callable[[], _Result]) -> _Result:
        """진행 중인 실행의 입력 처리나 staging 작업을 실패 감지 범위에서 호출한다."""
        return self._checked_step(operation)

    def publish(self, operation: Callable[[], _Result]) -> _Result:
        """진행 중인 실행에서 파티션 및 manifest 게시 작업을 호출한다."""
        return self._checked_step(operation)

    def attempt_activation(
        self,
        replace: Callable[[], _Result],
        *,
        input_validated: bool,
        split_gate_passed: bool,
        partitions_published: bool,
        manifest_verified: bool,
        verify_locks: Callable[[], bool],
        verify_budget: Callable[[], bool],
    ) -> _Result:
        """잠금과 자원을 지금 재검사하고 모든 조건을 통과한 뒤 교체를 한 번 호출한다."""
        def attempt() -> _Result:
            if any(condition is not True for condition in (
                input_validated, split_gate_passed, partitions_published, manifest_verified,
            )):
                raise RunExecutionError("입력 검증·분할 게이트·게시·manifest 확인이 필요함")
            if verify_locks() is not True:
                raise RunExecutionError("활성화 직전 잠금 보유 확인 실패")
            self._check_claim_root()
            self._require_running()
            if verify_budget() is not True:
                raise RunExecutionError("활성화 직전 자원 검사 실패")
            self._check_claim_root()
            self._require_running()
            current = self._read_active(self.__read_current_active, self.source_file_id)
            self._check_claim_root()
            self._require_running()
            if current != self.__baseline:
                raise RunExecutionError("활성 포인터가 run 예약 직후 기준값과 다름")
            # 검증 콜백이 끝난 뒤 교체를 호출하기 직전에 예약을 다시 대조한다.
            self._verify_claim()
            self._require_running()
            self.__state = ExecutionState.ACTIVATION_ATTEMPTED
            return replace()

        return self._checked_step(attempt)

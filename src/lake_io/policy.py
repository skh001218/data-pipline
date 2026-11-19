"""기획서 v10 9.1의 읽기 이름과 저장소 쓰기 정책을 검증한다."""
from dataclasses import dataclass, field
import re

from lake_io.datasets import REAL_DATASETS, validate_real_dataset


_BATCH_ID = re.compile(r"[0-9a-f]{64}")
_FAULT_LAYERS = frozenset({"bronze", "silver", "quarantine", "tmp", "eval"})
_MODES = frozenset({"real", "fault_test", "maintenance"})
_WRITE_OPERATIONS = frozenset({"staging", "publish", "cleanup"})


def _valid_batch_id(batch_id: object) -> bool:
    return type(batch_id) is str and _BATCH_ID.fullmatch(batch_id) is not None


def fault_dataset(batch_id: object, layer: object) -> str:
    """유효한 배치와 레이어의 이름을 생성하고 잘못된 인자는 ValueError로 거부한다."""
    if not _valid_batch_id(batch_id):
        raise ValueError("batch_id는 소문자 SHA-256 hex 64자여야 합니다")
    if type(layer) is not str or layer not in _FAULT_LAYERS:
        raise ValueError("허용되지 않는 fault layer")
    return f"fault_test__{batch_id}__{layer}"


def validate_dataset_name(name: object) -> str:
    """모드와 무관하게 등록된 읽기 이름을 그대로 반환하며 그 외는 ValueError다."""
    if type(name) is str:
        if name in REAL_DATASETS:
            return name
        # 접두만 검사하면 다른 레이어와 경로 조각이 섞인 이름도 통과할 수 있다.
        match name.split("__", 2):
            case ["fault_test", batch_id, layer] if _valid_batch_id(batch_id) and layer in _FAULT_LAYERS:
                return name
    raise ValueError("등록되지 않은 데이터셋 이름")


@dataclass(frozen=True, slots=True)
class DatasetPolicy:
    """필수 실행 모드와 fault_test 전용 배치로 고정한 쓰기 정책."""

    mode: str
    batch_id: str | None = None
    _fault_names: frozenset[str] = field(init=False, default=frozenset(), repr=False, compare=False)

    def __post_init__(self) -> None:
        if type(self.mode) is not str or self.mode not in _MODES:
            raise ValueError("허용되지 않는 정책 mode")
        if self.mode == "fault_test":
            # 배치별로 생성한 정확한 이름 집합을 정책 생성 시 한 번만 고정한다.
            names = frozenset(fault_dataset(self.batch_id, layer) for layer in _FAULT_LAYERS)
            object.__setattr__(self, "_fault_names", names)
        elif self.batch_id is not None:
            raise ValueError("batch_id는 fault_test 정책에서만 허용됩니다")

    def validate_write(self, operation: object, name: object) -> str:
        """연산에 허용된 이름을 그대로 반환하며 거부 시 ValueError를 발생시킨다."""
        if type(operation) is not str or operation not in _WRITE_OPERATIONS:
            raise ValueError("허용되지 않는 쓰기 operation")
        if self.mode == "real":
            return validate_real_dataset(name)
        if self.mode == "maintenance":
            if operation != "cleanup":
                raise ValueError("maintenance 정책은 cleanup operation만 허용합니다")
            # 버전 삭제 보호는 LocalBackend의 기존 cleanup 로직이 적용한다.
            return validate_dataset_name(name)
        if type(name) is not str or name not in self._fault_names:
            raise ValueError("현재 fault_test 배치에서 허용되지 않는 데이터셋 이름")
        return name

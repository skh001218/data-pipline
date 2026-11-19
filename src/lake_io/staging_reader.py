"""lake staging의 정확한 Parquet 파일과 run 전용 임시 경로를 제공한다."""
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
import re
import stat
from tempfile import TemporaryDirectory

from .local import LocalBackend, PathEscapeError, _NAME
from .policy import validate_dataset_name


@dataclass(frozen=True)
class StagingFile:
    """열거한 파일 경로와 교체·수정 감지에 쓰는 stat 값."""

    path: Path
    device: int
    inode: int
    size: int
    modified_ns: int
    changed_ns: int


def validate_staging_name(value: str) -> None:
    """경로 한 칸에 사용할 이름을 전체 일치로 검사한다."""
    if type(value) is not str or _NAME.fullmatch(value) is None:
        raise PathEscapeError("허용되지 않는 staging 경로 이름")


def _run_path(backend: LocalBackend, run_id: str) -> Path:
    validate_staging_name(run_id)
    return backend._data_path(backend.data / "_staging" / run_id)


def _parquet_file(backend: LocalBackend, directory: Path, path: Path) -> StagingFile:
    path = backend._data_path(path)
    for part in path.relative_to(directory).parts:
        validate_staging_name(part)
    if path.suffix != ".parquet" or any(char in str(path) for char in "*?[]"):
        raise PathEscapeError("staging 파일은 와일드카드 없는 Parquet 경로여야 합니다")
    metadata = path.lstat()
    if not stat.S_ISREG(metadata.st_mode):
        raise PathEscapeError("staging 경로가 일반 파일이 아닙니다")
    return StagingFile(
        path, metadata.st_dev, metadata.st_ino, metadata.st_size,
        metadata.st_mtime_ns, metadata.st_ctime_ns,
    )


def _check_intermediate(backend: LocalBackend, directory: Path) -> None:
    # 중간 writer가 남기는 평평한 순번 파일만 검사한다. 내용은 읽지 않는다.
    entries = list(directory.iterdir())
    if {path.name for path in entries} != {f"part-{index:06d}.parquet" for index in range(len(entries))}:
        raise PathEscapeError("중간 staging 파일 목록이 순번 규약과 일치하지 않습니다")
    for path in entries:
        _parquet_file(backend, directory, path)


def list_staging_parquets(
    backend: LocalBackend, run_id: str, dataset: str, expected_file_counts: Mapping[str, int],
    *, intermediate_source_file_id: str | None = None,
) -> dict[str, tuple[StagingFile, ...]]:
    """기대 파티션·파일 수를 확인하고 staging의 최종 파일만 반환한다.

    bronze_real에서만 intermediate_source_file_id로 현재 원본의 정확한 중간
    파티션을 지정할 수 있다. 그 경로와 파일 이름·종류를 확인한 뒤 집계에서 분리한다.
    """
    validate_dataset_name(dataset)
    intermediate_partition = None
    if intermediate_source_file_id is not None:
        if dataset != "bronze_real":
            raise ValueError("중간 staging 컨텍스트는 bronze_real에서만 허용됩니다")
        if (type(intermediate_source_file_id) is not str
                or re.fullmatch(r"[0-9a-f]{64}", intermediate_source_file_id) is None):
            raise ValueError("중간 source_file_id는 소문자 SHA-256 hex 64자여야 합니다")
        intermediate_partition = f"source_file_id={intermediate_source_file_id}"
    for partition, count in expected_file_counts.items():
        validate_staging_name(partition)
        if partition == intermediate_partition:
            raise ValueError("중간 staging 파티션은 최종 출력에 지정할 수 없습니다")
        if type(count) is not int or count < 1:
            raise ValueError("staging 파일 수는 양의 정수여야 합니다")
    root = backend._data_path(_run_path(backend, run_id) / dataset)
    try:
        mode = root.lstat().st_mode
    except FileNotFoundError:
        if expected_file_counts:
            raise
        return {}
    if not stat.S_ISDIR(mode):
        raise PathEscapeError("staging 데이터셋 경로가 일반 디렉터리가 아닙니다")

    parts = {}
    for entry in sorted(root.iterdir()):
        validate_staging_name(entry.name)
        path = backend._data_path(entry)
        if not stat.S_ISDIR(path.lstat().st_mode):
            raise PathEscapeError("staging 파티션 경로가 일반 디렉터리가 아닙니다")
        if entry.name == intermediate_partition:
            _check_intermediate(backend, path)
        else:
            parts[entry.name] = path
    if parts.keys() != expected_file_counts.keys():
        raise ValueError("staging partitions 목록이 기대 파티션과 일치하지 않습니다")

    result = {}
    for partition, directory in parts.items():
        files = tuple(
            _parquet_file(backend, directory, path) for path in backend._scan_staging(directory)
        )
        if len(files) != expected_file_counts[partition]:
            raise ValueError("staging file_count가 기대값과 일치하지 않습니다")
        result[partition] = files
    return result


@contextmanager
def staging_spill_directory(backend: LocalBackend, run_id: str, name: str) -> Iterator[Path]:
    """기존 run staging에 고유한 임시 디렉터리를 만들고 사용 후 정리한다."""
    validate_staging_name(name)
    root = _run_path(backend, run_id)
    data_device = backend._data_path(backend.data).lstat().st_dev
    metadata = root.lstat()
    if not stat.S_ISDIR(metadata.st_mode):
        raise PathEscapeError("run staging 경로가 일반 디렉터리가 아닙니다")
    if metadata.st_dev != data_device:
        raise PathEscapeError("run staging이 data와 다른 파일시스템입니다")
    # v14는 spill도 data 파일시스템에 한정한다. 임시 경로를 만든 뒤에도 재확인한다.
    with TemporaryDirectory(prefix=f"{name}-", dir=root) as directory:
        spill = backend._data_path(Path(directory))
        if spill.lstat().st_dev != data_device:
            raise PathEscapeError("spill이 data와 다른 파일시스템입니다")
        yield spill

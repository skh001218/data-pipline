"""안정된 체크포인트에서 run 출력량과 data 가용량을 측정한다."""

import shutil
import stat
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from os import PathLike, stat_result
from pathlib import Path

from ingest.resource_budget import check_output_budget

from .local import LocalBackend, PathEscapeError, _NAME
from .policy import validate_dataset_name


@dataclass(frozen=True)
class RunOutputStats:
    """이번 run 출력 바이트와 data 파일시스템의 가용 바이트."""

    output_bytes: int
    free_bytes: int


def _require_name(name: str) -> None:
    if type(name) is not str or _NAME.fullmatch(name) is None:
        raise PathEscapeError(f"허용되지 않는 저장소 이름: {name!r}")


def _require_directory(path: Path) -> stat_result:
    metadata = path.lstat()
    if not stat.S_ISDIR(metadata.st_mode):
        raise PathEscapeError(f"일반 디렉터리가 아님: {path}")
    return metadata


def _directory_present(path: Path) -> bool:
    # 선택적인 staging 루트만 초기 부재를 허용한다. 열거된 항목의 누락은 전파한다.
    try:
        _require_directory(path)
    except FileNotFoundError:
        return False
    return True


def _output_bytes(backend: LocalBackend, directory: Path, *, require_file: bool = False) -> int:
    _require_directory(directory)
    files = backend._scan_staging(directory)
    # 예상 파티션은 기존 스캔에서 확인한 일반 파일이 하나 이상 있어야 한다.
    if require_file and not files:
        raise FileNotFoundError(f"예상 run 산출물 파일이 없음: {directory}")

    total = 0
    for path in files:
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            raise PathEscapeError(f"일반 파일이 아님: {path}")
        total += metadata.st_size
    return total


def _declared_spills(run: Path, spill_paths: Iterable[str | PathLike[str]]) -> set[Path]:
    spills = set()
    for supplied_path in spill_paths:
        path = Path(supplied_path)
        if path.parent != run or path.name in {"..", "intermediate"}:
            raise PathEscapeError(f"run 직하 전용 spill 경로가 아님: {path}")
        try:
            validate_dataset_name(path.name)
        except ValueError:
            spills.add(path)
        else:
            raise PathEscapeError(f"spill 경로가 등록 데이터셋과 충돌: {path}")
    return spills


def _check_spill(directory: Path, data_device: int) -> None:
    # 합계에서 빼더라도 링크·특수 파일·탐색 실패와 다른 파일시스템은 거부한다.
    pending = [directory]
    while pending:
        path = pending.pop()
        metadata = path.lstat()
        if metadata.st_dev != data_device:
            raise PathEscapeError(f"data와 다른 파일시스템의 spill 경로: {path}")
        if stat.S_ISDIR(metadata.st_mode):
            pending.extend(path.iterdir())
        elif path == directory or not stat.S_ISREG(metadata.st_mode):
            raise PathEscapeError(f"허용되지 않는 spill 경로 유형: {path}")


def _versions(data: Path, run_id: str) -> Iterator[tuple[tuple[str, str], Path]]:
    for dataset in data.iterdir():
        if dataset.name in {"_staging", "_manifests"}:
            _require_directory(dataset)
            continue
        validate_dataset_name(dataset.name)
        _require_directory(dataset)
        for partition in dataset.iterdir():
            _require_name(partition.name)
            _require_directory(partition)
            for version in partition.iterdir():
                if version.name == f"v={run_id}":
                    _require_directory(version)
                    yield (dataset.name, partition.name), version
                else:
                    if not version.name.startswith("v="):
                        raise PathEscapeError(f"등록되지 않은 버전 경로: {version}")
                    _require_name(version.name[2:])


def measure_run_outputs(
    backend: LocalBackend,
    run_id: str,
    *,
    expected_partitions: Iterable[tuple[str, str]],
    spill_paths: Iterable[str | PathLike[str]],
) -> RunOutputStats:
    """호출자가 같은 run의 쓰기와 이동을 멈춘 경계에서 측정한다."""
    _require_name(run_id)
    expected = set()
    for dataset, partition in expected_partitions:
        validate_dataset_name(dataset)
        _require_name(partition)
        expected.add((dataset, partition))

    data = backend._data_path(backend.data)
    data_metadata = _require_directory(data)
    staging = data / "_staging"
    run = staging / run_id
    spills = _declared_spills(run, spill_paths)

    partitions = {}
    intermediate = None
    if _directory_present(staging) and _directory_present(run):
        for dataset in run.iterdir():
            if dataset in spills:
                _check_spill(dataset, data_metadata.st_dev)
                spills.remove(dataset)
                continue
            if dataset.name == "intermediate":
                intermediate = dataset
                continue
            validate_dataset_name(dataset.name)
            _require_directory(dataset)
            for partition in dataset.iterdir():
                _require_name(partition.name)
                _require_directory(partition)
                partitions[dataset.name, partition.name] = partition

    if spills:
        raise FileNotFoundError(f"선언한 spill 디렉터리가 없음: {sorted(spills)}")

    for key, version in _versions(data, run_id):
        if key in partitions:
            raise PathEscapeError(f"run의 staging과 version이 공존: {key}")
        partitions[key] = version

    missing = expected - partitions.keys()
    if missing:
        raise FileNotFoundError(f"예상 run 산출물이 없음: {sorted(missing)}")

    total = sum(
        _output_bytes(backend, directory, require_file=key in expected)
        for key, directory in partitions.items()
    )
    if intermediate is not None:
        # 기존 staging 시험의 run 직하 중간 출력도 같은 run에 귀속된다.
        total += _output_bytes(backend, intermediate)
    return RunOutputStats(output_bytes=total, free_bytes=shutil.disk_usage(data).free)


def check_run_budget(
    backend: LocalBackend,
    run_id: str,
    *,
    expected_partitions: Iterable[tuple[str, str]],
    spill_paths: Iterable[str | PathLike[str]],
    max_output_bytes: int,
    min_free_bytes: int,
) -> RunOutputStats:
    """안정된 경계에서 측정한 뒤 호출자가 지정한 두 한도를 검사한다."""
    stats = measure_run_outputs(
        backend, run_id, expected_partitions=expected_partitions, spill_paths=spill_paths,
    )
    check_output_budget(
        output_bytes=stats.output_bytes,
        free_bytes=stats.free_bytes,
        max_output_bytes=max_output_bytes,
        min_free_bytes=min_free_bytes,
    )
    return stats

"""staging 파티션의 출력량과 가용 디스크를 측정한다."""

import shutil
import stat
from dataclasses import dataclass

from .local import LocalBackend, PathEscapeError, _NAME


@dataclass(frozen=True)
class StagingStats:
    """지정한 파티션의 출력량과 해당 파일시스템의 가용량."""

    output_bytes: int
    free_bytes: int


def measure_staging(
    backend: LocalBackend, dataset: str, partition: str, run_id: str
) -> StagingStats:
    """staging의 일반 파일 크기 합계와 가용 디스크를 바이트로 반환한다."""
    stage = backend.staging_dir(dataset, partition, run_id)
    output_bytes = 0
    for path in backend._scan_staging(stage):
        # 파일 내용을 열지 않고, 크기를 읽는 시점의 파일 유형도 확인한다.
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            raise PathEscapeError(f"일반 파일이 아님: {path}")
        output_bytes += metadata.st_size

    return StagingStats(output_bytes=output_bytes, free_bytes=shutil.disk_usage(stage).free)


def measure_run_staging(backend: LocalBackend, run_id: str) -> StagingStats:
    """같은 run의 staging 전체 바이트와 가용량을 변경 없이 실측한다."""
    if type(run_id) is not str or _NAME.fullmatch(run_id) is None:
        raise PathEscapeError("허용되지 않는 run staging 이름")
    stage = backend._data_path(backend.data / "_staging" / run_id)
    try:
        stage_mode = stage.lstat().st_mode
    except FileNotFoundError:
        # 새 run이면 아직 경로가 없다. 생성 없이 가장 가까운 디렉터리의 가용량을 읽는다.
        for parent in stage.parents:
            try:
                mode = parent.lstat().st_mode
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(mode):
                raise PathEscapeError(f"일반 staging 상위 디렉터리가 아님: {parent}")
            return StagingStats(0, shutil.disk_usage(parent).free)
        raise
    if not stat.S_ISDIR(stage_mode):
        raise PathEscapeError(f"일반 run staging 디렉터리가 아님: {stage}")

    output_bytes = 0
    for path in backend._scan_staging(stage):
        # 탐색에서 보였던 항목이 사라지거나 파일 종류가 바뀌면 부분 합계를 반환하지 않는다.
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            raise PathEscapeError(f"일반 파일이 아님: {path}")
        output_bytes += metadata.st_size
    return StagingStats(output_bytes, shutil.disk_usage(stage).free)

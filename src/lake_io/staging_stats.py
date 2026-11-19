"""staging 파티션의 출력량과 가용 디스크를 측정한다."""

import shutil
import stat
from dataclasses import dataclass

from .local import LocalBackend, PathEscapeError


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

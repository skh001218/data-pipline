"""월 bronze의 완료를 확인하거나 명시된 기존 분할 CLI를 한 번 호출한다."""

import argparse
from contextlib import ExitStack, closing, redirect_stdout
from datetime import date
import json
from pathlib import Path
import re
import sys

from lake_io import BronzeRun, DatasetPolicy, LocalBackend, active_bronze_run
from lake_io.raw_reader import open_raw_container

from .archive import open_zip_csv
from .bronze_classification import classify_bronze_record
from .gzip_archive import open_gzip_csv
from .records import iter_csv_records

from .stage2_day_run import BRONZE_RUN, SOURCE_FILE_ID


_OCTOBER = "2019-10"
_SPLIT_OPTIONS = {
    "--lake-root", "--raw-name", "--expected-sha256", "--run-id", "--code-version",
    "--conninfo-env", "--spill-dir-name", "--batch-rows", "--max-uncompressed-bytes",
    "--memory-limit-bytes", "--max-spill-bytes", "--max-output-bytes", "--min-free-bytes",
}


def _backend(lake_root, month, source_file_id, expected_run_id):
    if re.fullmatch(r"[0-9]{4}-(?:0[1-9]|1[0-2])", month) is None:
        raise ValueError("월은 YYYY-MM 형식이어야 합니다")
    date.fromisoformat(f"{month}-01")
    if re.fullmatch(r"[0-9a-f]{64}", source_file_id) is None:
        raise ValueError("원본 ID는 소문자 SHA-256이어야 합니다")
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.=-]*", expected_run_id) is None:
        raise ValueError("기대 run ID가 올바르지 않습니다")
    if (source_file_id == SOURCE_FILE_ID or expected_run_id == BRONZE_RUN) and (
        month, source_file_id, expected_run_id
    ) != (_OCTOBER, SOURCE_FILE_ID, BRONZE_RUN):
        raise ValueError("2019-10 원본과 기대 run 식별자가 일치하지 않습니다")
    return LocalBackend(lake_root, policy=DatasetPolicy("real"))


def _completed(active: BronzeRun | None, month: str, source_file_id: str, expected_run_id: str) -> dict:
    if active is None:
        raise RuntimeError("활성 월 bronze run이 없습니다")
    if (active.run_id, active.source_file_id) != (expected_run_id, source_file_id):
        raise RuntimeError("활성 월 bronze run의 식별자가 기대값과 다릅니다")
    # 월은 공개 run 메타데이터에 기록된 bronze 날짜 파티션으로 확인한다.
    partitions = [output.partition for output in active.outputs if output.dataset == "bronze_real"]
    if not partitions or any(not partition.startswith(f"event_date={month}-") for partition in partitions):
        raise RuntimeError("활성 bronze 날짜에서 요청한 월을 확인할 수 없습니다")
    return {"status": "already_complete", "run_id": active.run_id, "month": month}


def check_completed_month(
    lake_root, *, month=_OCTOBER, source_file_id=SOURCE_FILE_ID, expected_run_id=BRONZE_RUN,
) -> dict:
    """공개 활성 run 메타데이터에서 월 완료를 읽기 전용으로 확인한다."""
    backend = _backend(lake_root, month, source_file_id, expected_run_id)
    return _completed(active_bronze_run(backend, source_file_id), month, source_file_id, expected_run_id)


def _split_arguments(split_args, backend, source_file_id, expected_run_id) -> tuple[list[str], dict[str, str]]:
    if not isinstance(split_args, (list, tuple)) or not all(isinstance(arg, str) for arg in split_args):
        raise ValueError("분할에는 명시적인 CLI 문자열 인자 목록이 필요합니다")
    argv = list(split_args)
    args = iter(argv)
    values = {}
    for arg in args:
        option, equals, value = arg.partition("=")
        if option not in _SPLIT_OPTIONS or option in values:
            raise ValueError("지원하지 않거나 중복된 분할 인자가 있습니다")
        if not equals:
            value = next(args, "")
        if not value or value.startswith("--"):
            raise ValueError("분할 인자 값이 필요합니다")
        values[option] = value
    if values.keys() != _SPLIT_OPTIONS:
        raise ValueError("기존 분할 CLI의 필수 인자를 모두 지정해야 합니다")
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", values["--conninfo-env"]) is None:
        raise ValueError("연결 정보 환경 변수의 이름이 필요합니다")
    if (Path(values["--lake-root"]).resolve() != backend.root
            or values["--expected-sha256"] != source_file_id
            or values["--run-id"] != expected_run_id):
        raise ValueError("분할 CLI의 lake root, 원본 ID 또는 run ID가 기대값과 다릅니다")
    return argv, values


def _check_source_month(backend, *, month, source_file_id, raw_name, max_uncompressed_bytes):
    found_bronze_date = False
    with open_raw_container(backend, raw_name, source_file_id) as raw, ExitStack() as archive:
        if raw_name.endswith(".zip"):
            stream, _ = archive.enter_context(open_zip_csv(raw, max_uncompressed_bytes=max_uncompressed_bytes))
        elif raw_name.endswith(".csv.gz"):
            stream = archive.enter_context(open_gzip_csv(raw, max_uncompressed_bytes=max_uncompressed_bytes))
        else:
            raise ValueError("원본 이름은 .zip 또는 .csv.gz로 끝나야 합니다")

        # 기존 분할의 날짜 판정을 그대로 적용하고 격리 행은 월의 근거에서 제외한다.
        with closing(iter_csv_records(stream, source_file_id)) as records:
            for record in records:
                event_date = classify_bronze_record(record).event_date
                if event_date is None:
                    continue
                if event_date.isoformat()[:7] != month:
                    raise ValueError("원본 bronze 날짜가 요청한 월과 다릅니다")
                found_bronze_date = True
    if not found_bronze_date:
        raise ValueError("원본에 요청 월을 확인할 수 있는 bronze 날짜가 없습니다")


def run_month(*, lake_root, month, source_file_id, expected_run_id, split_args=None) -> dict:
    """활성 run을 검증하고, 신규 원본에 한해 기존 CLI를 호출한다."""
    backend = _backend(lake_root, month, source_file_id, expected_run_id)
    active = active_bronze_run(backend, source_file_id)
    if active is not None or source_file_id == SOURCE_FILE_ID:
        return _completed(active, month, source_file_id, expected_run_id)

    argv, values = _split_arguments(split_args, backend, source_file_id, expected_run_id)
    _check_source_month(
        backend, month=month, source_file_id=source_file_id, raw_name=values["--raw-name"],
        max_uncompressed_bytes=int(values["--max-uncompressed-bytes"]),
    )
    from .__main__ import main as split_main

    if split_main(argv) != 0:
        raise RuntimeError("기존 월분할 CLI가 실패했습니다")
    result = check_completed_month(
        lake_root, month=month, source_file_id=source_file_id, expected_run_id=expected_run_id,
    )
    return {**result, "status": "split_complete"}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Stage 3 월분할 및 완료 확인", allow_abbrev=False)
    parser.add_argument("--lake-root", required=True, type=Path)
    parser.add_argument("--month", required=True)
    parser.add_argument("--source-file-id", required=True)
    parser.add_argument("--expected-run-id", required=True)
    parser.add_argument("--split-args", nargs=argparse.REMAINDER, help="기존 분할 CLI 인자")
    args = parser.parse_args(argv)
    try:
        # 표준 출력에는 worker 결과 한 개를 남긴다.
        with redirect_stdout(sys.stderr):
            result = run_month(**vars(args))
    except Exception as error:
        print(json.dumps({"error_type": type(error).__name__}), file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

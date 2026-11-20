"""검증된 월분할 API를 명령줄에서 한 번 실행한다."""
import argparse
import json
import os
import re
import sys

from ingest.pipeline import run_monthly_pipeline
from lake_io import BronzePublishError, DatasetPolicy, LocalBackend


def _integer(value: str) -> int:
    try:
        return int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("정수 바이트 수 또는 행 수가 필요합니다") from None


def _env_name(value: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) is None:
        raise argparse.ArgumentTypeError("연결 정보 환경 변수의 이름이 필요합니다")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ingest", description="월 raw 압축 CSV를 날짜별 bronze로 분할합니다",
        allow_abbrev=False,
    )
    parser.add_argument("--lake-root", required=True)
    parser.add_argument("--raw-name", required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--code-version", required=True, help="실행 코드 버전")
    parser.add_argument("--conninfo-env", required=True, type=_env_name, help="DB 연결 정보의 환경 변수 이름")
    parser.add_argument("--spill-dir-name", required=True)
    for option in (
        "--batch-rows", "--max-uncompressed-bytes", "--memory-limit-bytes",
        "--max-spill-bytes", "--max-output-bytes", "--min-free-bytes",
    ):
        parser.add_argument(option, required=True, type=_integer)
    args, unknown = parser.parse_known_args(argv)
    if unknown:
        parser.error("지원하지 않는 인자가 있습니다")

    conninfo = os.environ.get(args.conninfo_env)
    if not conninfo:
        print(json.dumps({"error": "missing_conninfo_env", "run_id": args.run_id}), file=sys.stderr)
        return 2

    # 예외 원문·체인·노트에는 연결 정보가 들어 있을 수 있어 CLI에는 종류만 기록한다.
    try:
        backend = LocalBackend(args.lake_root, policy=DatasetPolicy("real"))
        result = run_monthly_pipeline(
            backend, args.raw_name, args.expected_sha256, args.run_id,
            code_version=args.code_version, conninfo=conninfo,
            batch_rows=args.batch_rows, max_uncompressed_bytes=args.max_uncompressed_bytes,
            memory_limit_bytes=args.memory_limit_bytes, max_spill_bytes=args.max_spill_bytes,
            max_output_bytes=args.max_output_bytes, min_free_bytes=args.min_free_bytes,
            spill_dir_name=args.spill_dir_name,
        )
    except BronzePublishError as error:
        print(json.dumps({
            "state": error.state.value, "run_id": error.run_id,
            "cause_type": type(error.__cause__ or error).__name__,
            "diagnostic_types": [type(item).__name__ for item in error.diagnostics],
        }), file=sys.stderr)
        return 1
    except (Exception, KeyboardInterrupt) as error:
        print(json.dumps({
            "error": "execution_error", "run_id": args.run_id, "cause_type": type(error).__name__,
        }), file=sys.stderr)
        return 130 if isinstance(error, KeyboardInterrupt) else 1

    print(json.dumps({
        "state": result.state.value, "run_id": result.run.run_id,
        "bronze_rows": result.run.bronze_rows, "quarantine_rows": result.run.quarantine_rows,
    }))
    if result.diagnostics:
        print(json.dumps({
            "warning": "publication_diagnostics", "run_id": result.run.run_id,
            "diagnostic_types": [type(item).__name__ for item in result.diagnostics],
        }), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

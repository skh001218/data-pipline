"""검증된 월 raw 컨테이너를 날짜별 bronze 활성 스냅샷으로 게시한다."""
from collections.abc import Iterator
from contextlib import ExitStack, closing

import pyarrow.parquet as pq

from ingest.archive import open_zip_csv
from ingest.bronze_output import write_bronze_staging
from ingest.gzip_archive import open_gzip_csv
from ingest.intermediate import _SCHEMA as INTERMEDIATE_SCHEMA
from ingest.intermediate import stage_records
from ingest.records import CSVRecord, iter_csv_records
from ingest.run_execution import RunExecution
from ingest.split_gate import validate_split_staging
from lake_io import BronzeChecks, BronzePublishResult, LocalBackend, active_bronze_run, publish_bronze_run
from lake_io.raw_reader import open_raw_container
from lake_io.run_budget import check_run_budget
from lake_io.staging_reader import StagingFile, list_staging_parquets


def _read_intermediate(files: tuple[StagingFile, ...], batch_rows: int) -> Iterator[CSVRecord]:
    # :06d는 최소 폭이므로 자릿수가 늘어도 파일 순번을 정수로 비교한다.
    for file in sorted(files, key=lambda item: int(item.path.stem.removeprefix("part-"))):
        with pq.ParquetFile(file.path) as parquet:
            if not parquet.schema_arrow.equals(INTERMEDIATE_SCHEMA):
                raise ValueError("중간 Parquet 스키마가 레코드 계약과 일치하지 않습니다")
            for batch in parquet.iter_batches(batch_size=batch_rows):
                for row in batch.to_pylist():
                    yield CSVRecord(
                        row["source_file_id"], row["source_record_no"],
                        row["source_event_id"], row["raw_fields"],
                    )


def run_monthly_pipeline(
    backend: LocalBackend,
    raw_name: str,
    expected_sha256: str,
    run_id: str,
    *,
    code_version: str,
    conninfo: str,
    batch_rows: int,
    max_uncompressed_bytes: int,
    memory_limit_bytes: int,
    max_spill_bytes: int,
    max_output_bytes: int,
    min_free_bytes: int,
    spill_dir_name: str,
) -> BronzePublishResult:
    """호출자가 제공한 run ID와 코드 버전으로 로컬 real 스냅샷을 만든다.

    입력 및 게이트 예외는 그대로 전파한다. 활성화 상태와 정리 진단은
    lake_io가 반환하거나 예외에 기록한 값을 유지한다.
    """
    if backend.policy.mode != "real":
        raise ValueError("월분할은 real 저장소 정책이 필요합니다")
    backend._data_path(backend.data).mkdir(parents=True, exist_ok=True)

    def read_current_active(source_file_id: str) -> str | None:
        active = active_bronze_run(backend, source_file_id)
        return None if active is None else active.run_id

    def check_budget(expected_partitions: tuple[tuple[str, str], ...]) -> None:
        check_run_budget(
            backend, run_id, expected_partitions=expected_partitions, spill_paths=(),
            max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
        )

    def execute() -> BronzePublishResult:
        check_budget(())
        partition = f"source_file_id={expected_sha256}"
        intermediate_key = ("bronze_real", partition)
        writer_limits = {
            "batch_rows": batch_rows, "max_output_bytes": max_output_bytes,
            "min_free_bytes": min_free_bytes,
        }

        # CSV를 끝까지 검사하고 압축·raw 문맥이 정상 종료되어야 중간 결과를 읽는다.
        with open_raw_container(backend, raw_name, expected_sha256) as raw, ExitStack() as archive:
            if raw_name.endswith(".zip"):
                stream, _ = archive.enter_context(open_zip_csv(raw, max_uncompressed_bytes=max_uncompressed_bytes))
            elif raw_name.endswith(".csv.gz"):
                stream = archive.enter_context(open_gzip_csv(raw, max_uncompressed_bytes=max_uncompressed_bytes))
            else:
                raise ValueError("원본 이름은 .zip 또는 .csv.gz로 끝나야 합니다")
            with closing(iter_csv_records(stream, expected_sha256)) as records:
                intermediate = stage_records(
                    backend, run_id, expected_sha256, records, **writer_limits,
                    after_batch=lambda: check_budget((intermediate_key,)),
                )
                if next(records, None) is not None:
                    raise ValueError("중간 writer가 전체 CSV 레코드를 처리하지 않았습니다")

        files = ()
        if intermediate.file_count:
            files = list_staging_parquets(
                backend, run_id, "bronze_real", {partition: intermediate.file_count},
            )[partition]
        with closing(_read_intermediate(files, batch_rows)) as records:
            output = write_bronze_staging(
                backend, run_id, expected_sha256, records, **writer_limits,
                after_batch=lambda partitions: check_budget((intermediate_key, *partitions)),
            )
        if not intermediate.row_count == output.input_rows == output.bronze_rows + output.quarantine_rows:
            raise ValueError("중간 Parquet와 최종 writer의 행 수가 일치하지 않습니다")

        checked = validate_split_staging(
            backend, run_id, expected_sha256, expected_source_records=intermediate.row_count,
            expected_partitions=output.partitions, memory_limit_bytes=memory_limit_bytes,
            max_spill_bytes=max_spill_bytes, spill_dir_name=spill_dir_name,
        )
        if (checked.source_records, checked.bronze_rows, checked.quarantine_rows) != (
            intermediate.row_count, output.bronze_rows, output.quarantine_rows,
        ):
            raise ValueError("중간 Parquet, 최종 writer와 DuckDB 집계의 행 수가 일치하지 않습니다")

        # 압축·CSV 검증과 ID 고유성·합계 게이트가 모두 정상 종료된 뒤에만 게시한다.
        return publish_bronze_run(
            backend, run_id, expected_sha256,
            conninfo=conninfo, outputs={key: count.rows for key, count in checked.partitions.items()},
            checks=BronzeChecks(
                source_records=checked.source_records, crc_ok=True, csv_structure_ok=True,
                header_ok=True, event_ids_unique=True,
            ),
            max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
            execution=execution, split_gate_passed=True,
        )

    # 예약 직후 활성 manifest를 확인한 기준값은 실행 객체가 고정한다.
    execution = RunExecution.claim(
        backend, run_id, expected_sha256, code_version=code_version,
        read_current_active=read_current_active,
    )
    # 준비부터 게시 결과까지 예외나 중단이 발생하면 실행 자격을 즉시 폐기한다.
    with execution.running():
        return execution.stage(execute)

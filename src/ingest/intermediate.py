"""CSV 레코드를 중간 Parquet staging에 기록한다."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.parquet as pq

from ingest.identity import source_event_id
from ingest.records import CSVRecord
from ingest.resource_budget import check_output_budget
from lake_io.local import LocalBackend
from lake_io.staging_stats import measure_staging


_SCHEMA = pa.schema([
    pa.field("source_file_id", pa.string(), nullable=False),
    pa.field("source_record_no", pa.int64(), nullable=False),
    pa.field("source_event_id", pa.string(), nullable=False),
    pa.field("raw_fields", pa.list_(pa.field("element", pa.string(), nullable=False)), nullable=False),
])


@dataclass(frozen=True)
class IntermediateStageResult:
    """이번 호출이 완료한 중간 출력의 행 수와 파일 수."""

    row_count: int
    file_count: int


def stage_records(
    backend: LocalBackend,
    run_id: str,
    source_file_id: str,
    records: Iterable[CSVRecord],
    *,
    batch_rows: int,
    max_output_bytes: int,
    min_free_bytes: int,
    after_batch: Callable[[], None] | None = None,
) -> IntermediateStageResult:
    """레코드를 원본 파일별 임시 staging에 배치로 기록한다.

    호출자가 소유한 압축·raw context의 정상 종료와 전체 검증이 끝나야
    다음 단계에서 이 파일을 사용할 수 있다. after_batch는 배치 파일을 닫은 뒤 호출한다.
    """
    for name, value, minimum in (
        ("batch_rows", batch_rows, 1),
        ("max_output_bytes", max_output_bytes, 1),
        ("min_free_bytes", min_free_bytes, 0),
    ):
        if type(value) is not int or value < minimum:
            raise ValueError(f"{name}는 {minimum} 이상의 내장 정수여야 합니다")
    # 빈 iterator에서도 기존 식별자 규약으로 원본 파일 해시를 검사한다.
    source_event_id(source_file_id, 1)

    dataset = "bronze_real"
    partition = f"source_file_id={source_file_id}"
    stage = backend.staging_dir(dataset, partition, run_id)

    def check_budget() -> None:
        stats = measure_staging(backend, dataset, partition, run_id)
        check_output_budget(
            output_bytes=stats.output_bytes,
            max_output_bytes=max_output_bytes,
            free_bytes=stats.free_bytes,
            min_free_bytes=min_free_bytes,
        )

    batch: list[dict[str, str | int | list[str]]] = []
    file_count = 0

    def write_batch() -> None:
        nonlocal file_count
        table = pa.Table.from_pylist(batch, schema=_SCHEMA)
        check_budget()
        path = stage / f"part-{file_count:06d}.parquet"
        # 기존 파일을 보호하고 오류가 나도 staging의 진단 자료를 남긴다.
        with path.open("xb") as sink:
            pq.write_table(table, sink)
        if after_batch is not None:
            after_batch()
        check_budget()
        file_count += 1
        batch.clear()

    check_budget()
    row_count = 0
    for row_count, record in enumerate(records, start=1):
        if not isinstance(record, CSVRecord):
            raise TypeError("records의 각 항목은 CSVRecord여야 합니다")
        if not isinstance(record.source_file_id, str) or record.source_file_id != source_file_id:
            raise ValueError("CSVRecord의 source_file_id가 입력 해시와 다릅니다")
        if type(record.source_record_no) is not int or record.source_record_no != row_count:
            raise ValueError("source_record_no는 1부터 연속된 내장 정수여야 합니다")
        expected_id = source_event_id(source_file_id, row_count)
        if not isinstance(record.source_event_id, str) or record.source_event_id != expected_id:
            raise ValueError("source_event_id가 원본 파일 해시와 레코드 번호에 맞지 않습니다")
        if not isinstance(record.fields, list) or not all(isinstance(field, str) for field in record.fields):
            raise ValueError("CSVRecord.fields는 문자열 목록이어야 합니다")

        # 다음 레코드를 읽기 전에 원본 문자열 목록의 현재 값을 배치에 보존한다.
        batch.append({
            "source_file_id": record.source_file_id,
            "source_record_no": record.source_record_no,
            "source_event_id": record.source_event_id,
            "raw_fields": record.fields.copy(),
        })
        if len(batch) == batch_rows:
            write_batch()

    if batch:
        write_batch()
    check_budget()
    return IntermediateStageResult(row_count=row_count, file_count=file_count)

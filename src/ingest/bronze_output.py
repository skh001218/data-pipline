"""논리 CSV 레코드를 v13 스키마의 날짜별 bronze·격리 staging에 쓴다."""
from collections.abc import Callable, Iterable
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.parquet as pq

from ingest.bronze_classification import classify_bronze_record
from ingest.identity import source_event_id
from ingest.records import CSVRecord
from ingest.resource_budget import check_output_budget
from lake_io.local import LocalBackend
from lake_io.staging_stats import measure_run_staging


_ORIGINAL_FIELDS = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)
_ID_FIELDS = (
    pa.field("source_file_id", pa.string(), nullable=False),
    pa.field("source_record_no", pa.int64(), nullable=False),
    pa.field("source_event_id", pa.string(), nullable=False),
)
_BRONZE_SCHEMA = pa.schema([
    *(pa.field(name, pa.string(), nullable=False) for name in _ORIGINAL_FIELDS),
    *_ID_FIELDS,
    pa.field("event_date", pa.date32(), nullable=False),
])
_QUARANTINE_SCHEMA = pa.schema([
    *_ID_FIELDS,
    pa.field("raw_fields", pa.list_(pa.field("element", pa.string(), nullable=False)), nullable=False),
    pa.field("field_count", pa.int64(), nullable=False),
    pa.field("reason_code", pa.string(), nullable=False),
    pa.field("detected_stage", pa.string(), nullable=False),
    pa.field("run_id", pa.string(), nullable=False),
])
_SCHEMAS = {"bronze_real": _BRONZE_SCHEMA, "quarantine_bronze_split": _QUARANTINE_SCHEMA}


@dataclass(frozen=True)
class PartitionOutputStats:
    """이번 호출에서 staging에 쓴 파티션의 행과 파일 수."""

    rows: int
    file_count: int


@dataclass(frozen=True)
class BronzeOutputStats:
    """이번 호출이 쓴 결과와 입력 레코드 수."""

    input_rows: int
    bronze_rows: int
    quarantine_rows: int
    partitions: dict[tuple[str, str], PartitionOutputStats]


def _validate_record(record: CSVRecord, source_file_id: str, number: int) -> None:
    if not isinstance(record, CSVRecord):
        raise ValueError("CSVRecord 입력이 필요합니다")
    if type(record.source_record_no) is not int or record.source_record_no != number:
        raise ValueError("source_record_no는 1부터 빈 번호 없이 이어져야 합니다")
    if type(record.source_file_id) is not str or record.source_file_id != source_file_id:
        raise ValueError("source_file_id가 입력 원본과 일치하지 않습니다")
    if type(record.source_event_id) is not str or record.source_event_id != source_event_id(source_file_id, number):
        raise ValueError("source_event_id가 원본과 논리 레코드 번호에 일치하지 않습니다")
    if type(record.fields) is not list or any(type(value) is not str for value in record.fields):
        raise ValueError("fields는 원본 문자열 목록이어야 합니다")


def write_bronze_staging(
    backend: LocalBackend,
    run_id: str,
    source_file_id: str,
    records: Iterable[CSVRecord],
    *,
    batch_rows: int,
    max_output_bytes: int,
    min_free_bytes: int,
    after_batch: Callable[[tuple[tuple[str, str], ...]], None] | None = None,
) -> BronzeOutputStats:
    """CSVRecord 순회 결과를 run staging에 쓰고 파티션별 행·파일 수를 돌려준다.

    전체 staging은 쓰기 직전·직후와 종료 시 검사한다. 실패하면 이미 쓴 파일을
    진단용으로 보존한다. 입력 context는 호출자가 열고 닫으며, 게시 전에 전체
    입력의 CRC·CSV·ID 및 행 수 검증을 완료하는 책임도 호출자에게 있다.
    after_batch에는 배치 파일을 모두 닫은 뒤 지금까지 쓴 파티션을 전달한다.
    """
    if type(batch_rows) is not int or batch_rows < 1:
        raise ValueError("batch_rows는 양의 내장 정수여야 합니다")
    # 비어 있는 입력도 승인된 계약으로 원본 ID를 확인한다.
    source_event_id(source_file_id, 1)
    partitions: dict[tuple[str, str], PartitionOutputStats] = {}
    pending: dict[tuple[str, str], list[dict]] = {}

    def check_budget() -> None:
        stats = measure_run_staging(backend, run_id)
        check_output_budget(
            output_bytes=stats.output_bytes, max_output_bytes=max_output_bytes,
            free_bytes=stats.free_bytes, min_free_bytes=min_free_bytes,
        )

    def flush() -> None:
        # 모든 파티션을 합쳐 현재 배치 크기의 행만 보관한다.
        last_key = next(reversed(pending))
        for key, rows in pending.items():
            dataset, partition = key
            previous = partitions.get(key, PartitionOutputStats(0, 0))
            schema = _SCHEMAS[dataset]
            table = pa.Table.from_pylist(rows, schema=schema)
            if not table.schema.equals(schema, check_metadata=True):
                raise ValueError(f"{dataset} Arrow schema가 v13 계약과 일치하지 않습니다")
            directory = backend.staging_dir(dataset, partition, run_id)
            path = directory / f"part-{previous.file_count:06d}.parquet"
            check_budget()
            with path.open("xb") as target:
                pq.write_table(table, target)
            partitions[key] = PartitionOutputStats(previous.rows + len(rows), previous.file_count + 1)
            # 마지막 파일을 닫으면 기존 staging 검사에 앞서 run 전체를 측정한다.
            if after_batch is not None and key == last_key:
                after_batch(tuple(partitions))
            check_budget()
        pending.clear()

    check_budget()
    input_rows = bronze_rows = 0
    for input_rows, record in enumerate(records, start=1):
        _validate_record(record, source_file_id, input_rows)
        classification = classify_bronze_record(record)
        key = classification.dataset, classification.partition
        projected = {
            "source_file_id": record.source_file_id,
            "source_record_no": record.source_record_no,
            "source_event_id": record.source_event_id,
        }
        if classification.reason_code is None:
            projected.update(zip(_ORIGINAL_FIELDS, record.fields, strict=True))
            projected["event_date"] = classification.event_date
            bronze_rows += 1
        else:
            projected.update(
                raw_fields=record.fields.copy(),
                field_count=len(record.fields),
                reason_code=classification.reason_code,
                detected_stage="bronze_split",
                run_id=run_id,
            )
        pending.setdefault(key, []).append(projected)
        if input_rows % batch_rows == 0:
            flush()
    if pending:
        flush()
    check_budget()
    return BronzeOutputStats(input_rows, bronze_rows, input_rows - bronze_rows, partitions)

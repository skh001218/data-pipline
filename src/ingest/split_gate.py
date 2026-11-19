"""게시 전 staging에서 bronze·격리 결과를 DuckDB로 검증한다."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
import re

import duckdb
import pyarrow.parquet as pq

from lake_io.local import LocalBackend
from lake_io.staging_reader import (
    StagingFile,
    list_staging_parquets,
    staging_spill_directory,
    validate_staging_name,
)


_BRONZE = "bronze_real"
_QUARANTINE = "quarantine_bronze_split"
_SHA256 = re.compile(r"[0-9a-f]{64}")

_STRING = ("BYTE_ARRAY", "STRING", 0, 0)
_INT64 = ("INT64", "NONE", 0, 0)
_ID_COLUMNS = (
    ("source_file_id", *_STRING),
    ("source_record_no", *_INT64),
    ("source_event_id", *_STRING),
)
_ORIGINAL = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)
_PHYSICAL_SCHEMAS = {
    _BRONZE: (
        *((name, *_STRING) for name in _ORIGINAL),
        *_ID_COLUMNS,
        ("event_date", "INT32", "DATE", 0, 0),
    ),
    _QUARANTINE: (
        *_ID_COLUMNS,
        ("raw_fields.list.element", "BYTE_ARRAY", "STRING", 1, 1),
        ("field_count", *_INT64),
        *((name, *_STRING) for name in ("reason_code", "detected_stage", "run_id")),
    ),
}

_BRONZE_SQL = """
    SELECT 'bronze_real' AS dataset, mapping.partition_name,
           source_file_id, source_record_no, source_event_id,
           event_date IS DISTINCT FROM CAST(substr(mapping.partition_name, 12) AS DATE) AS bad_partition_value
    FROM read_parquet(?, hive_partitioning = false, filename = true) AS parquet
    JOIN (SELECT unnest(?::VARCHAR[]) AS path, unnest(?::VARCHAR[]) AS partition_name) AS mapping
      ON parquet.filename = mapping.path
"""
_QUARANTINE_SQL = """
    SELECT 'quarantine_bronze_split' AS dataset, mapping.partition_name,
           source_file_id, source_record_no, source_event_id,
           (run_id IS DISTINCT FROM ? OR detected_stage IS DISTINCT FROM 'bronze_split'
            OR reason_code IS NULL OR reason_code NOT IN
                  ('column_count_mismatch', 'event_time_missing', 'event_time_unparseable')
            OR raw_fields IS NULL OR field_count IS DISTINCT FROM array_length(raw_fields)
            OR array_length(list_filter(raw_fields, lambda field: field IS NULL)) <> 0) AS bad_partition_value
    FROM read_parquet(?, hive_partitioning = false, filename = true) AS parquet
    JOIN (SELECT unnest(?::VARCHAR[]) AS path, unnest(?::VARCHAR[]) AS partition_name) AS mapping
      ON parquet.filename = mapping.path
"""


@dataclass(frozen=True)
class SplitPartitionCounts:
    rows: int
    file_count: int


@dataclass(frozen=True)
class SplitGateResult:
    source_records: int
    bronze_rows: int
    quarantine_rows: int
    partitions: dict[tuple[str, str], SplitPartitionCounts]


def _expected_counts(
    source_file_id: str, expected_partitions: Mapping[tuple[str, str], object]
) -> dict[tuple[str, str], SplitPartitionCounts]:
    counts = {}
    for key, expected in expected_partitions.items():
        if type(key) is not tuple or len(key) != 2 or any(type(part) is not str for part in key):
            raise ValueError("출력 키에는 데이터셋과 파티션 이름이 필요합니다")
        dataset, partition = key
        if dataset == _BRONZE:
            try:
                valid = partition == f"event_date={date.fromisoformat(partition.removeprefix('event_date=')).isoformat()}"
            except ValueError:
                valid = False
        else:
            valid = dataset == _QUARANTINE and partition == f"source_file_id={source_file_id}"
        if not valid:
            raise ValueError("허용되지 않는 분할 파티션입니다")
        rows, files = getattr(expected, "rows", None), getattr(expected, "file_count", None)
        if type(rows) is not int or rows < 1 or type(files) is not int or files < 1:
            raise ValueError("기대 rows와 file_count는 양의 정수여야 합니다")
        counts[key] = SplitPartitionCounts(rows, files)
    return counts


def _check_parquet_schema(dataset: str, file: StagingFile) -> None:
    # Arrow로 복원한 nullable 표시 대신 실제 Parquet 정의·반복 수준을 본다.
    with pq.ParquetFile(file.path) as parquet:
        schema = parquet.schema
        actual = tuple(
            (column.path, column.physical_type, column.logical_type.type,
             column.max_definition_level, column.max_repetition_level)
            for column in (schema.column(index) for index in range(len(schema)))
        )
    if actual != _PHYSICAL_SCHEMAS[dataset]:
        raise ValueError("staging Parquet 물리 스키마가 v13과 일치하지 않습니다")


def validate_split_staging(
    backend: LocalBackend,
    run_id: str,
    source_file_id: str,
    *,
    expected_source_records: int,
    expected_partitions: Mapping[tuple[str, str], object],
    memory_limit_bytes: int,
    spill_dir_name: str,
    max_spill_bytes: int,
) -> SplitGateResult:
    """호출자가 준 입력 행 수와 출력 파티션의 rows·file_count를 검증한다.

    DuckDB에 바이트 단위 메모리·spill 한도와 run 내부 임시 폴더 이름을
    명시한다. 호출자는 staging을 안정된 상태로 유지하고 raw·압축 context를
    정상 종료한 뒤 호출한다. 같은 run의 현재 원본 중간 staging은 경로만 확인하고
    최종 결과 집계에서 제외한다. CRC 완료 확인과 게이트 이후 게시도 호출자 책임이다.
    """
    validate_staging_name(spill_dir_name)
    if type(source_file_id) is not str or _SHA256.fullmatch(source_file_id) is None:
        raise ValueError("source_file_id는 소문자 SHA-256 hex 64자여야 합니다")
    if type(expected_source_records) is not int or not 0 <= expected_source_records < 1 << 63:
        raise ValueError("expected_source_records는 음이 아닌 int64 범위 정수여야 합니다")
    if type(memory_limit_bytes) is not int or memory_limit_bytes < 1:
        raise ValueError("memory_limit_bytes는 양의 정수여야 합니다")
    if type(max_spill_bytes) is not int or max_spill_bytes < 0:
        raise ValueError("max_spill_bytes는 음이 아닌 정수여야 합니다")
    counts = _expected_counts(source_file_id, expected_partitions)

    def list_output():
        return {
            dataset: list_staging_parquets(
                backend, run_id, dataset,
                {part: count.file_count for (kind, part), count in counts.items() if kind == dataset},
                intermediate_source_file_id=source_file_id if dataset == _BRONZE else None,
            )
            for dataset in (_BRONZE, _QUARANTINE)
        }

    files_by_dataset = list_output()
    branches, parameters = [], []
    for dataset, sql in ((_BRONZE, _BRONZE_SQL), (_QUARANTINE, _QUARANTINE_SQL)):
        paths = []
        for part, files in files_by_dataset[dataset].items():
            for file in files:
                _check_parquet_schema(dataset, file)
                paths.append((str(file.path), part))
        if paths:
            files, partitions = map(list, zip(*paths, strict=True))
            branches.append(sql)
            if dataset == _QUARANTINE:
                parameters.append(run_id)
            parameters.extend((files, files, partitions))

    if not branches:
        if expected_source_records != 0:
            raise ValueError("원본 행 수와 staging 합계가 일치하지 않습니다")
        return SplitGateResult(0, 0, 0, {})

    # SQL에 삽입하는 조각은 고정된 두 SELECT뿐이다. 경로와 파티션 값은 바인딩한다.
    staged_sql = " UNION ALL ".join(branches)
    query = f"""
        WITH staged AS ({staged_sql})
        SELECT GROUPING(dataset), dataset, partition_name, count(*),
               count(DISTINCT source_record_no), min(source_record_no), max(source_record_no),
               count(DISTINCT source_event_id),
               count(*) FILTER (WHERE source_file_id IS DISTINCT FROM ?),
               count(*) FILTER (
                   WHERE source_event_id IS DISTINCT FROM
                         sha256(? || ':' || CAST(source_record_no AS VARCHAR))
               ),
               count(*) FILTER (WHERE bad_partition_value)
        FROM staged
        GROUP BY GROUPING SETS ((dataset, partition_name), ())
    """
    with staging_spill_directory(backend, run_id, spill_dir_name) as spill:
        with duckdb.connect(":memory:", config={
            "memory_limit": f"{memory_limit_bytes}B",
            "max_temp_directory_size": f"{max_spill_bytes}B",
            "temp_directory": str(spill),
            "autoload_known_extensions": "false",
            "autoinstall_known_extensions": "false",
        }) as connection:
            parameters.extend((source_file_id, source_file_id))
            aggregates = connection.execute(query, parameters).fetchall()

    # Python으로 가져오는 것은 파티션별 카운트와 전체 집계 한 행뿐이다.
    actual = {(dataset, part): rows for is_total, dataset, part, rows, *_ in aggregates if not is_total}
    total, number_count, first, last, id_count, bad_source, bad_id, bad_partition = next(
        row[3:] for row in aggregates if row[0]
    )
    if actual != {key: count.rows for key, count in counts.items()}:
        raise ValueError("파티션별 staging 행 수가 기대값과 일치하지 않습니다")
    if total != expected_source_records:
        raise ValueError("원본 행 수와 staging 합계가 일치하지 않습니다")
    # 행 수, 고유 번호 수, 범위가 맞으면 int64 번호 1..N에 누락·중복이 없다.
    if number_count != total or first != 1 or last != expected_source_records:
        raise ValueError("source_record_no는 1부터 N까지 연속이고 고유해야 합니다")
    if bad_source:
        raise ValueError("staging source_file_id가 원본 ID와 일치하지 않습니다")
    if id_count != total or bad_id:
        raise ValueError("source_event_id에 null·중복 또는 해시 불일치가 있습니다")
    if bad_partition:
        raise ValueError("staging 파티션 값 또는 격리 필드가 v13 계약과 일치하지 않습니다")
    if list_output() != files_by_dataset:
        raise ValueError("검증 중 staging 파일이 변경되었습니다")
    bronze_rows = sum(rows for (dataset, _), rows in actual.items() if dataset == _BRONZE)
    return SplitGateResult(expected_source_records, bronze_rows, expected_source_records - bronze_rows, counts)

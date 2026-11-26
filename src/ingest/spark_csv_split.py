"""검증된 raw stream의 논리 CSV를 Spark 경유 bronze staging 후보로 분할한다."""
from collections import Counter
from contextlib import closing
from datetime import date
from itertools import islice
import os
from pathlib import Path
import re
from tempfile import mkdtemp


def _project(value, run_id):
    """Spark worker와 Python 대조가 동일한 승인 분류기를 사용한다."""
    from ingest.records import CSVRecord
    from ingest.bronze_classification import classify_bronze_record
    from ingest.bronze_output import _ORIGINAL_FIELDS

    record = CSVRecord(**value)
    classified = classify_bronze_record(record)
    row = {name: value[name] for name in ('source_file_id', 'source_record_no', 'source_event_id')}
    if classified.reason_code is None:
        row.update(zip(_ORIGINAL_FIELDS, record.fields, strict=True))
        row['event_date'] = classified.event_date
    else:
        row.update(raw_fields=record.fields.copy(), field_count=len(record.fields),
                   reason_code=classified.reason_code, detected_stage='bronze_split', run_id=run_id)
    return (classified.dataset, classified.partition), row


def _spark_schema(schema):
    """승인 Arrow 스키마의 타입·nullability를 Spark 입력에도 적용한다."""
    import pyarrow as pa
    from pyspark.sql import types as T

    def kind(value):
        if pa.types.is_string(value): return T.StringType()
        if pa.types.is_int64(value): return T.LongType()
        if pa.types.is_date32(value): return T.DateType()
        if pa.types.is_list(value): return T.ArrayType(kind(value.value_type), value.value_field.nullable)
        raise ValueError('지원하지 않는 bronze 타입')
    return T.StructType([T.StructField(f.name, kind(f.type), f.nullable) for f in schema])


def _multiset(rows, schema):
    # 필드 순서가 아닌 승인 열 순서로 모든 값과 중복도를 대조한다.
    return Counter(tuple(tuple(row[name]) if isinstance(row[name], list) else row[name]
                         for name in schema.names) for row in rows)


def prepare_spark_csv_split_candidates(
    backend, spark, stream, *, run_id, source_file_id, expected_month,
    expected_input_count, batch_size, max_output_bytes, min_free_bytes,
):
    """호출자 소유의 검증 stream을 유한 배치로 읽고 staging 메타만 반환한다.

    import나 Spark 기동 시 입력 처리는 없다. 압축 context의 정상 종료/CRC 확인,
    반환된 인자로 실행할 split gate, 월 최종 검증과 게시는 호출자 책임이다.
    실패한 부분 파일은 삭제하지 않으며 active pointer에는 접근하지 않는다.
    출력 상한과 디스크 여유 하한은 호출자가 명시하며 같은 run 전체를 측정한다.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from ingest.records import iter_csv_records
    from ingest.bronze_output import _SCHEMAS, BronzeOutputStats, PartitionOutputStats
    from lake_io.staging_reader import list_staging_parquets, validate_staging_name
    from ingest.resource_budget import check_output_budget
    from lake_io.staging_stats import measure_run_staging

    def check_budget():
        # 기존 bronze writer와 같은 검증·측정으로 배치 사이 총 출력도 제한한다.
        measured = measure_run_staging(backend, run_id)
        check_output_budget(
            output_bytes=measured.output_bytes, max_output_bytes=max_output_bytes,
            free_bytes=measured.free_bytes, min_free_bytes=min_free_bytes,
        )

    if type(batch_size) is not int or batch_size < 1:
        raise ValueError('batch_size는 양의 정수여야 합니다')
    if type(expected_input_count) is not int or not 0 <= expected_input_count < 1 << 63:
        raise ValueError('expected_input_count는 음이 아닌 int64여야 합니다')
    # stage3_monthly의 YYYY-MM/실제 달력 계약을 그대로 유지한다.
    if type(expected_month) is not str or re.fullmatch(r'[0-9]{4}-(?:0[1-9]|1[0-2])', expected_month) is None:
        raise ValueError('월은 YYYY-MM 형식이어야 합니다')
    date.fromisoformat(f'{expected_month}-01')
    validate_staging_name(run_id)
    for dataset in _SCHEMAS:
        backend.policy.validate_write('staging', dataset)
    # 공개 목록 검사가 기존 출력·경로 별칭을 입력 소비 전에 거부한다.
    for dataset in _SCHEMAS:
        list_staging_parquets(backend, run_id, dataset, {})
    check_budget()
    canonical_schema = pa.schema([
        pa.field('source_file_id', pa.string(), nullable=False),
        pa.field('source_record_no', pa.int64(), nullable=False),
        pa.field('source_event_id', pa.string(), nullable=False),
        pa.field('fields', pa.list_(pa.field('element', pa.string(), nullable=False)), nullable=False),
    ])
    partitions, paths = {}, {}
    intermediate = None
    transfer_count = 0
    input_count = bronze_count = 0
    with closing(iter_csv_records(stream, source_file_id)) as records:
        while batch := list(islice(records, batch_size)):
            values = [vars(record).copy() for record in batch]
            expected = {}
            for value in values:
                key, row = _project(value, run_id)
                if key[0] == 'bronze_real' and row['event_date'].isoformat()[:7] != expected_month:
                    raise ValueError('원본 bronze 날짜가 요청한 월과 다릅니다')
                expected.setdefault(key, []).append(row)
            input_count += len(batch)
            if input_count > expected_input_count:
                raise ValueError('원본 입력 행 수 불일치')
            # canonical CSV ID를 갖는 DataFrame에서 Spark 분류·분할을 실제 수행한다.
            frame = spark.createDataFrame(values, schema=_spark_schema(canonical_schema))
            tagged = frame.rdd.map(lambda row: _project(row.asDict(recursive=True), run_id))
            prepared = {}
            for key, originals in expected.items():
                schema = _SCHEMAS[key[0]]
                selected = tagged.filter(lambda item, key=key: item[0] == key).map(lambda item: item[1])
                split = spark.createDataFrame(selected, schema=_spark_schema(schema))
                # 행 task-result를 JVM→Python으로 모으지 않고 소유 run 안에 직접 쓴다.
                # dataset 밖의 배타 디렉터리도 기존 run 전체 예산에 포함하며 보존한다.
                if intermediate is None:
                    directory = backend.staging_dir(*key, run_id)
                    run_root = directory.parents[1]
                    if run_root.stat().st_dev != backend.data.stat().st_dev:
                        raise ValueError('Spark 중간 출력은 lake와 같은 파일시스템이어야 합니다')
                    intermediate = Path(mkdtemp(prefix='spark-csv-transfer-', dir=run_root))
                    if intermediate.stat().st_dev != run_root.stat().st_dev:
                        raise ValueError('Spark 중간 출력은 run과 같은 파일시스템이어야 합니다')
                destination = intermediate / f'split-{transfer_count:06d}'
                transfer_count += 1
                check_budget()
                split.write.mode('errorifexists').parquet(str(destination))
                check_budget()
                selected_paths = []
                with os.scandir(destination) as entries:
                    for entry in entries:
                        if entry.name == '_SUCCESS' or entry.name.startswith('.'):
                            continue
                        if (not entry.name.startswith('part-') or not entry.name.endswith('.parquet')
                                or not entry.is_file(follow_symlinks=False)):
                            raise ValueError('Spark 중간 출력의 Parquet 파일 목록 불일치')
                        selected_paths.append(Path(entry.path))
                if not selected_paths:
                    raise ValueError('Spark 중간 출력 Parquet 파일이 없습니다')
                actual = []
                for path in sorted(selected_paths):
                    with pq.ParquetFile(path) as parquet:
                        for block in parquet.iter_batches(batch_size=batch_size):
                            if block.num_rows > batch_size or len(actual) + block.num_rows > len(originals):
                                raise ValueError('Spark 후보 행 수 불일치')
                            for value in block.to_pylist():
                                if set(value) != set(schema.names):
                                    raise ValueError('Spark 후보 schema 불일치')
                                actual.append(value)
                if _multiset(actual, schema) != _multiset(originals, schema):
                    raise ValueError('Spark 후보 원문·ID·행 수 불일치')
                prepared[key] = pa.Table.from_pylist(actual, schema=schema)
            # 배치의 모든 대상 충돌을 확인한 뒤에만 첫 파일을 생성한다.
            targets = {}
            for key in prepared:
                previous = partitions.get(key, PartitionOutputStats(0, 0))
                directory = backend.staging_dir(*key, run_id)
                path = directory / f'part-{previous.file_count:06d}.parquet'
                if path.exists() or path.is_symlink():
                    raise FileExistsError('기존 staging 후보 파일이 있습니다')
                targets[key] = path
            for key, table in prepared.items():
                path = targets[key]
                check_budget()
                with path.open('xb') as target:
                    pq.write_table(table, target)
                check_budget()
                with pq.ParquetFile(path) as parquet:
                    if parquet.metadata.num_rows != table.num_rows or not parquet.schema_arrow.equals(_SCHEMAS[key[0]], check_metadata=True):
                        raise ValueError('Parquet 후보 schema·행 수 불일치')
                previous = partitions.get(key, PartitionOutputStats(0, 0))
                partitions[key] = PartitionOutputStats(previous.rows + table.num_rows, previous.file_count + 1)
                paths.setdefault(key, []).append(path)
                if key[0] == 'bronze_real': bronze_count += table.num_rows
    if input_count != expected_input_count:
        raise ValueError('원본 입력 행 수 불일치')
    if not bronze_count:
        raise ValueError('원본에 요청 월을 확인할 수 있는 bronze 날짜가 없습니다')
    # 후속 gate가 같은 소유 staging과 정확한 파일 수를 검사하도록 메타를 고정한다.
    for dataset in _SCHEMAS:
        list_staging_parquets(backend, run_id, dataset,
                              {part: count.file_count for (kind, part), count in partitions.items() if kind == dataset})
    check_budget()
    stats = BronzeOutputStats(input_count, bronze_count, input_count - bronze_count, partitions)
    return {'stats': stats, 'paths': paths, 'schemas': dict(_SCHEMAS),
            'source_file_id': source_file_id, 'expected_month': expected_month,
            'split_gate_args': {'run_id': run_id, 'source_file_id': source_file_id,
                                'expected_source_records': input_count,
                                'expected_partitions': dict(partitions)}}

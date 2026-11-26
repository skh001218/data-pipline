"""공개 Spark 정제 결과를 게시하지 않고 lake 후보 두 개로 연결한다."""
from __future__ import annotations

from collections import Counter
from datetime import date
from decimal import Decimal


def _schemas(result):
    """분산 집계로 확정된 Decimal 타입을 사용하며 가격 전체를 다시 모으지 않는다."""
    import pyarrow as pa
    from pyspark.sql.types import DecimalType
    from ingest.silver import _ORIGINAL_FIELDS

    price = result.silver_rows.schema['price'].dataType
    if (type(price) is not DecimalType or type(price.precision) is not int
            or type(price.scale) is not int or not 1 <= price.precision <= 38
            or not 0 <= price.scale <= price.precision):
        raise ValueError('Spark price Decimal 정밀도·scale 불일치')
    common = [
        *(pa.field(name, pa.string()) for name in _ORIGINAL_FIELDS if name != 'price'),
        pa.field('source_file_id', pa.string()), pa.field('source_record_no', pa.int64()),
        pa.field('source_event_id', pa.string()), pa.field('event_date', pa.date32()),
        pa.field('data_origin', pa.string()),
    ]
    return {
        'silver_events': pa.schema([
            *common, pa.field('price_raw', pa.string()),
            pa.field('price', pa.decimal128(price.precision, price.scale)),
            pa.field('event_ts_utc', pa.timestamp('us', tz='UTC')),
            pa.field('session_key', pa.string()), pa.field('quality_flags', pa.list_(pa.string())),
            pa.field('brand_normalized', pa.string()), pa.field('category_code_normalized', pa.string()),
        ]),
        'quarantine_silver': pa.schema([
            *common, pa.field('price', pa.string()), pa.field('reason_code', pa.string()),
        ]),
    }


def _batches(frame, schema, *, day, source_file_id, batch_size, accepted):
    """유한 배치만 보유하고 원본 UTC parser로 호스트 시간대의 영향을 없앤다."""
    import pyarrow as pa
    from ingest.silver import _event_timestamp

    batch = []
    # Arrow 배치 전에 JVM으로 전달될 결과도 기존 shuffle 설정의 개수로 명시 분할한다.
    # 숫자·heap 상향이나 선취 없이, 같은 스키마와 모든 행을 그대로 전송한다.
    transferred = frame.repartition(int(frame.sparkSession.conf.get("spark.sql.shuffle.partitions")))
    for original in transferred.toLocalIterator(prefetchPartitions=False):
        row = original.asDict().copy()
        if (row.get('data_origin') != 'real' or row.get('source_file_id') != source_file_id
                or not isinstance(row.get('source_event_id'), str) or not row['source_event_id']
                or type(row.get('source_record_no')) is not int or row['source_record_no'] < 1):
            raise ValueError('후보의 data_origin 또는 입력 ID 불일치')
        if isinstance(row.get('event_date'), str):
            row['event_date'] = date.fromisoformat(row['event_date'])
        if row.get('event_date') != day:
            raise ValueError('후보의 입력 날짜 불일치')
        if accepted:
            timestamp = _event_timestamp(row['event_time'])
            if timestamp.date() != day:
                raise ValueError('silver 후보의 UTC 날짜 불일치')
            # Spark TimestampType의 naive datetime을 로컬 시간으로 해석하지 않는다.
            row['event_ts_utc'] = timestamp
            price = row['price']
            if price is not None and (not isinstance(price, Decimal) or not price.is_finite()):
                raise ValueError('후보 가격은 유한한 Decimal이어야 합니다')
        if any(name not in row for name in schema.names):
            raise ValueError('후보 필수 컬럼 누락')
        batch.append(row)
        if len(batch) == batch_size:
            # Arrow의 안전 변환은 scale 축소나 정밀도 초과를 반올림하지 않고 거부한다.
            yield pa.Table.from_pylist(batch, schema=schema)
            batch = []
    if batch:
        yield pa.Table.from_pylist(batch, schema=schema)


def prepare_spark_silver_candidates(
    backend, spark, *, run_id, reader_id, source_file_id, expected_run_id, day,
    allowed_event_types, expected_input_count, batch_size,
) -> dict:
    """real 입력만 검증·스트리밍하고 원자 게시를 후속 호출자에게 맡긴다.

    쓰기 전 검증 순회와 쓰기 순회 모두 공개 reader의 pin 안에서 수행한다.
    중간 실패 때 현재 호출이 만든 부분 파일도 삭제하지 않는다.
    """
    import pyarrow.parquet as pq
    from ingest.spark_silver import reading_spark_silver_day

    if isinstance(day, str):
        day = date.fromisoformat(day)
    if type(day) is not date or type(batch_size) is not int or batch_size <= 0:
        raise ValueError('날짜와 양의 batch_size가 필요합니다')
    if type(expected_input_count) is not int or expected_input_count < 0:
        raise ValueError('expected_input_count는 음수가 아닌 정수여야 합니다')
    datasets = ('silver_events', 'quarantine_silver')
    for dataset in datasets:
        backend.policy.validate_write('staging', dataset)

    with reading_spark_silver_day(
        backend, spark, reader_id=reader_id, source_file_id=source_file_id,
        expected_run_id=expected_run_id, day=day, allowed_event_types=allowed_event_types,
        expected_input_count=expected_input_count,
    ) as prepared:
        bronze, result = prepared['bronze'], prepared['silver']
        counts = (result.input_count, result.silver_count, result.quarantine_count,
                  result.retransmission_count)
        if (any(type(n) is not int or n < 0 for n in counts)
                or counts[0] != sum(counts[1:]) or counts[0] != expected_input_count
                or bronze.input_count != counts[0] or bronze.run_id != expected_run_id
                or bronze.source_file_id != source_file_id or bronze.day != day):
            raise ValueError('bronze 메타 또는 입력·silver·격리·재전송 행 수 불일치')
        schemas = _schemas(result)
        frames = dict(zip(datasets, (result.silver_rows, result.quarantine_rows), strict=True))
        expected = dict(zip(datasets, counts[1:3], strict=True))
        flags, reasons = Counter(), Counter()
        missing = result.original_field_missing_counts
        from ingest.silver import _ORIGINAL_FIELDS
        if (set(missing) != set(_ORIGINAL_FIELDS)
                or any(type(n) is not int or not 0 <= n <= counts[0] for n in missing.values())):
            raise ValueError('원본 결측 숫자 집계 불일치')

        def batches(dataset):
            return _batches(
                frames[dataset], schemas[dataset], day=day, source_file_id=source_file_id,
                batch_size=batch_size, accepted=dataset == 'silver_events',
            )

        # 뒤쪽 행의 혼입이나 손실 변환도 파일 생성 전에 거부한다.
        for dataset in datasets:
            actual = 0
            for table in batches(dataset):
                actual += table.num_rows
                if dataset == 'silver_events':
                    for values in table['quality_flags'].to_pylist():
                        flags.update(values)
                else:
                    reasons.update(table['reason_code'].to_pylist())
            if actual != expected[dataset]:
                raise ValueError(f'{dataset} 후보 행 수 불일치')
        if (dict(reasons) != result.quarantine_reason_counts
                or any(not isinstance(k, str) or type(v) is not int or v < 0
                       for k, v in result.quarantine_reason_counts.items())):
            raise ValueError('격리 사유 숫자 집계 불일치')

        partition = f'event_date={day.isoformat()}'
        paths = {
            dataset: backend.staging_dir(dataset, partition, run_id) / 'part-000000.parquet'
            for dataset in datasets
        }
        # 두 번째 후보의 기존 파일 충돌도 첫 번째 파일을 만들기 전에 거부한다.
        if any(path.exists() or path.is_symlink() for path in paths.values()):
            raise FileExistsError('기존 staging 후보 파일이 있습니다')
        for dataset, path in paths.items():
            with path.open('xb') as stream:
                with pq.ParquetWriter(stream, schemas[dataset]) as writer:
                    actual = 0
                    for table in batches(dataset):
                        writer.write_table(table)
                        actual += table.num_rows
            with pq.ParquetFile(path) as parquet:
                if (actual != expected[dataset] or parquet.metadata.num_rows != actual
                        or parquet.schema_arrow != schemas[dataset]):
                    raise ValueError(f'{dataset} 후보 Parquet 행 수 또는 스키마 불일치')
        return {
            'paths': paths, 'bronze': bronze,
            'quality_counts': {
                'input_count': counts[0], 'silver_count': counts[1],
                'quarantine_count': counts[2], 'retransmission_count': counts[3],
                'quarantine_reason_counts': dict(reasons), 'quality_flag_counts': dict(flags),
                'original_field_missing_counts': dict(missing),
            },
        }

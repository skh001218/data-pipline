"""정규화된 static Spark microbatch의 executor stage → driver 원자 커밋.

연결 factory는 별도 승인 runtime이 주입하는 무인자 경계다. 비밀값을 이
모듈이나 직렬화할 closure에 직접 담지 않는다. import/콜백 생성은 연결과
Spark 실행을 하지 않는다. Raw Kafka 파싱·stream 시작·복구는 호출자 책임이다.
"""
from __future__ import annotations

from itertools import islice
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ingest.stream_store import StreamStore


_COLUMNS = ('topic', 'partition', 'offset', 'eid', 't_us', 'kafka_ts_us', 'cat', 'bad', 'gen')
_RAW_COLUMNS = ('raw_key_b64', 'raw_value_b64', 'kafka_timestamp_ms',
                'wire_payload_json', 'event_type', 'data_origin')
_RECORD_COLUMNS = ('offset', 'eid', 't_us', 'kafka_ts_us', 'cat', 'bad', 'gen')


def _integer(value, name, *, minimum=0):
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f'invalid {name}')


def _validate_schema(batch_df):
    # Spark는 대소문자 비구분 해석도 하므로 모호한 추가 열까지 거부한다.
    from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType

    fields = batch_df.schema.fields
    names = [field.name for field in fields]
    if (len({name.casefold() for name in names}) != len(names)
            or not set(_COLUMNS).issubset(names)):
        raise ValueError('missing or ambiguous normalized columns')
    expected = {
        'topic': (StringType,), 'partition': (IntegerType, LongType),
        'offset': (IntegerType, LongType), 'eid': (StringType,),
        't_us': (IntegerType, LongType), 'kafka_ts_us': (IntegerType, LongType),
        'cat': (StringType,), 'bad': (BooleanType,), 'gen': (StringType,),
    }
    raw = set(_RAW_COLUMNS).intersection(name.casefold() for name in names)
    if raw and not set(_RAW_COLUMNS).issubset(names):
        raise ValueError('incomplete raw Kafka metadata columns')
    if raw:
        expected.update({name: (StringType,) for name in _RAW_COLUMNS})
        expected['kafka_timestamp_ms'] = (IntegerType, LongType)
    if any(type(field.dataType) not in expected[field.name]
           for field in fields if field.name in expected):
        raise ValueError('invalid normalized column type')
    if batch_df.isStreaming:
        raise ValueError('expected a static microbatch DataFrame')
    return _RAW_COLUMNS if raw else ()


def _driver_bounds(batch_df, store):
    from pyspark.sql import functions as F

    # 원문 행은 driver로 가져오지 않는다. 두 그룹이면 scope 위반이 확정된다.
    groups = (batch_df.groupBy('topic', 'partition').agg(
        F.min('offset').alias('lo'), F.max('offset').alias('hi'),
        F.count('*').alias('n'), F.count('offset').alias('nonnull'),
        F.countDistinct('offset').alias('distinct_offsets'),
    ).limit(2).collect())
    if not groups:
        return None, None, 0
    if len(groups) != 1:
        raise ValueError('expected exactly one Kafka topic/partition')
    group = groups[0]
    if group['topic'] != store.topic:
        raise ValueError('Kafka topic mismatch')
    _integer(group['partition'], 'Kafka partition')
    if group['partition'] != 0:
        raise ValueError('expected Kafka partition zero')
    lo, hi, count = group['lo'], group['hi'], group['n']
    _integer(lo, 'driver_min')
    _integer(hi, 'driver_max')
    _integer(count, 'driver_count', minimum=1)
    if (hi < lo or count != hi - lo + 1 or group['nonnull'] != count
            or group['distinct_offsets'] != count):
        raise ValueError('invalid or noncontiguous Kafka offset range')
    return lo, hi, count


def _stage_partition(rows, *, connection_factory, store, batch_id,
                     stage_batch_size, driver_min, driver_max, raw_columns=()):
    from ingest.stream_store import stage_stream_records, _validate_raw_metadata

    connection = None
    try:
        source = iter(rows)
        while True:
            # 각 physical partition을 제한된 chunk로 소비하고 빈 partition은 연결하지 않는다.
            chunk = list(islice(source, stage_batch_size))
            if not chunk:
                break
            records = []
            for row in chunk:
                if row['topic'] != store.topic:
                    raise ValueError('executor Kafka topic mismatch')
                _integer(row['partition'], 'executor Kafka partition')
                if row['partition'] != 0:
                    raise ValueError('executor Kafka partition mismatch')
                _integer(row['offset'], 'executor offset')
                if not driver_min <= row['offset'] <= driver_max:
                    raise ValueError('executor offset outside driver range')
                if row['gen'] != store.run_generation:
                    raise ValueError('executor generation mismatch')
                record = {name: row[name] for name in _RECORD_COLUMNS + raw_columns}
                # 값 검증도 첫 worker 연결을 열기 전에 끝낸다.
                _validate_raw_metadata(record)
                records.append(record)
            # Source7의 payload 검증·분류 정책은 기존 store/kernel이 그대로 담당한다.
            if connection is None:
                connection = connection_factory()
            stage_stream_records(connection, store, batch_id=batch_id, records=records)
    finally:
        if connection is not None:
            connection.close()


def make_stream_foreach_batch(*, connection_factory, store: StreamStore,
                             stage_batch_size=1024):
    """각 executor 연결을 닫은 뒤 driver의 독립 연결로 최종 dict를 반환한다.

    factory는 호출할 때마다 새 idle psycopg.Connection을 반환해야 한다.
    실패는 재시도·삼킴 없이 전파하며 이미 남은 stage나 미확정 COMMIT을
    임의 정리하지 않는다. next_offset/replay/F_prev 검사는 store에 맡긴다.
    """
    if not callable(connection_factory):
        raise ValueError('connection_factory must be callable')
    _integer(stage_batch_size, 'stage_batch_size', minimum=1)
    _integer(store.partition, 'store partition')
    if store.partition != 0 or not isinstance(store.topic, str) or not store.topic:
        raise ValueError('invalid store Kafka scope')

    def callback(batch_df, batch_id):
        from ingest.stream_store import commit_stream_batch

        _integer(batch_id, 'batch_id')
        raw_columns = _validate_schema(batch_df)
        lo, hi, count = _driver_bounds(batch_df, store)
        if count:
            def stage_partition(rows):
                _stage_partition(
                    rows, connection_factory=connection_factory, store=store,
                    batch_id=batch_id, stage_batch_size=stage_batch_size,
                    driver_min=lo, driver_max=hi, raw_columns=raw_columns,
                )

            batch_df.select(*(_COLUMNS + raw_columns)).foreachPartition(stage_partition)
        # foreachPartition의 동기 완료 뒤에만 최종 원자 트랜잭션에 진입한다.
        connection = connection_factory()
        try:
            return commit_stream_batch(
                connection, store, batch_id=batch_id,
                driver_min=lo, driver_max=hi, driver_count=count,
            )
        finally:
            connection.close()

    return callback

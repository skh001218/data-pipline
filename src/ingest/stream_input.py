"""Kafka runtime 입력과 static microbatch 정규화의 지연 실행 경계.

호출자는 정규화 실행·세대 판정 전에 모든 원문을 bronze_stream에 먼저
게시해야 한다. 이 모듈은 lake 게시를 수행하거나 그 완료를 보장하지 않는다.
import는 Spark/JVM/네트워크를 시작하지 않는다.
"""
import base64
import json
import re

from ingest.stream_wire import parse_kafka_record


RAW_COLUMNS = ('raw_key_b64', 'raw_value_b64', 'kafka_timestamp_ms',
               'wire_payload_json', 'event_type', 'data_origin')
_COLUMNS = ('topic', 'partition', 'offset', 'eid', 't_us', 'kafka_ts_us',
            'cat', 'bad', 'gen') + RAW_COLUMNS


def _topic(run_generation):
    if not isinstance(run_generation, str) or not run_generation:
        raise ValueError('invalid Kafka generation')
    topic = 'shop.events.replay.' + run_generation
    if len(topic) > 249 or re.fullmatch(r'[a-zA-Z0-9._-]+', topic) is None:
        raise ValueError('invalid Kafka topic configuration')
    return topic


def build_kafka_stream_source(spark, *, bootstrap_servers, run_generation, start_offset,
                              max_offsets_per_trigger=None):
    """검증 뒤 runtime builder를 실행한다. load()는 네트워크 가능한 경계다.

    스트림 시작·checkpoint·게시·브로커 관리는 호출자가 별도로 담당한다.
    """
    topic = _topic(run_generation)
    if (not isinstance(bootstrap_servers, str)
            or re.fullmatch(r'127\.0\.0\.1:[0-9]{1,5}', bootstrap_servers) is None
            or not 1 <= int(bootstrap_servers.rsplit(':', 1)[1]) <= 65535):
        raise ValueError('expected explicit single loopback Kafka broker')
    if type(start_offset) is not int or start_offset < 0:
        raise ValueError('invalid captured Kafka start offset')
    if (max_offsets_per_trigger is not None
            and (type(max_offsets_per_trigger) is not int
                 or not 1 <= max_offsets_per_trigger <= (1 << 63) - 1)):
        raise ValueError('invalid max_offsets_per_trigger')
    builder = (spark.readStream.format('kafka')
            .option('kafka.bootstrap.servers', bootstrap_servers)
            .option('assign', json.dumps({topic: [0]}))
            .option('startingOffsets', json.dumps({topic: {'0': start_offset}}))
            .option('failOnDataLoss', 'true')
            # 비트랜잭션 재생 producer의 저장 레코드를 그대로 읽는다.
            .option('kafka.isolation.level', 'read_uncommitted'))
    # 생략하면 기존 호출자의 builder 옵션을 바꾸지 않는다.
    if max_offsets_per_trigger is not None:
        builder = builder.option('maxOffsetsPerTrigger', str(max_offsets_per_trigger))
    return builder.load()


def _normalize_record(topic, partition, offset, key, value, timestamp_ms,
                      timestamp_type, *, run_generation):
    # 객체 메타데이터 오류는 malformed로 바꾸지 않고 배치를 실패시킨다.
    if (type(timestamp_type) is not int or timestamp_type != 1
            or type(timestamp_ms) is not int or timestamp_ms < 0):
        raise ValueError('expected nonnull Kafka LogAppendTime metadata')
    record = parse_kafka_record(
        topic=topic, partition=partition, offset=offset, key=key, value=value,
        kafka_timestamp_ms=timestamp_ms, expected_generation=run_generation)
    payload = record.payload
    good = not record.bad
    category = payload['category_id'] if good else None
    if good and category is None:
        category = '__missing_category_id__'

    def b64(raw):
        return None if raw is None else base64.b64encode(raw).decode('ascii')

    return (record.topic, record.partition, record.offset,
            payload['event_id'] if good else None, record.event_ts_us,
            record.kafka_ts_us, category, record.bad, record.run_generation,
            b64(record.raw_key), b64(record.raw_value), record.kafka_timestamp_ms,
            json.dumps(payload, ensure_ascii=True) if payload is not None else None,
            payload['event_type'] if good else None, 'replay')


def normalize_kafka_batch(batch_df, *, run_generation):
    """static Kafka형 DF를 반환한다. 행 검증은 Spark action 때 실행된다.

    streaming DF는 foreachBatch에서 static microbatch로 받은 뒤 전달한다.
    원문 선게시는 호출자 의무이며 세대 예외는 UDF에서 그대로 전파한다.
    """
    _topic(run_generation)
    from pyspark.sql import functions as F
    from pyspark.sql.types import (BinaryType, BooleanType, IntegerType, LongType,
                                   StringType, StructField, StructType, TimestampType)

    expected = {
        'topic': (StringType,), 'partition': (IntegerType, LongType),
        'offset': (IntegerType, LongType), 'key': (BinaryType,),
        'value': (BinaryType,), 'timestamp': (TimestampType,),
        'timestampType': (IntegerType, LongType),
    }
    fields = batch_df.schema.fields
    names = [field.name for field in fields]
    if (len({name.casefold() for name in names}) != len(names)
            or not set(expected).issubset(names)):
        raise ValueError('missing or ambiguous raw Kafka columns')
    if any(type(field.dataType) not in expected[field.name]
           for field in fields if field.name in expected):
        raise ValueError('invalid raw Kafka column type')
    if batch_df.isStreaming:
        raise ValueError('expected a static Kafka microbatch DataFrame')
    types = (StringType, LongType, LongType, StringType, LongType, LongType,
             StringType, BooleanType, StringType, StringType, StringType,
             LongType, StringType, StringType, StringType)
    output = StructType([StructField(name, kind(), True)
                         for name, kind in zip(_COLUMNS, types)])

    def normalize(topic, partition, offset, key, value, timestamp_ms, timestamp_type):
        return _normalize_record(topic, partition, offset, key, value, timestamp_ms,
                                 timestamp_type, run_generation=run_generation)

    # timestamp를 Python datetime으로 넘기지 않고 Spark에서 ms 정수로 추출한다.
    decode = F.udf(normalize, output, useArrow=False)
    return batch_df.select(decode(
        F.col('topic'), F.col('partition'), F.col('offset'), F.col('key'),
        F.col('value'), F.unix_millis(F.col('timestamp')), F.col('timestampType'),
    ).alias('_normalized')).select('_normalized.*')

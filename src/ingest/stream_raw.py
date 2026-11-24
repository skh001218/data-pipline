"""Kafka 원문 선게시와 동등 재사용 경계. import/생성 시 외부 자원을 열지 않는다."""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from pathlib import Path


_DATASET = 'bronze_stream'
_MAX_LONG = (1 << 63) - 1
_RAW_COLUMNS = ('topic', 'kafka_partition', 'offset', 'key_bytes', 'value_bytes',
                'log_append_time_ms', 'kafka_ts_us', 'data_origin', 'query_name',
                'batch_id', 'run_generation')


class RawBatchConflictError(ValueError):
    """기존 원문과 다른 재처리: 기존 버전을 보존하고 HOLD해야 한다."""


def _integer(value, name, maximum=_MAX_LONG):
    if type(value) is not int or not 0 <= value <= maximum:
        raise ValueError('invalid ' + name)
    return value


def raw_partition_name(run_generation, batch_id, kafka_partition):
    """논리 tuple을 축약 없이 flat 물리키로 옮기고 길이를 닫힌 방식으로 검사한다."""
    if (type(run_generation) is not str
            or re.fullmatch(r'[A-Za-z0-9_-]+', run_generation) is None):
        raise ValueError('invalid run_generation')
    _integer(batch_id, 'batch_id')
    _integer(kafka_partition, 'kafka_partition', (1 << 31) - 1)
    physical = f'rg={run_generation}.b={batch_id}.kp={kafka_partition}'
    # Kafka topic 249자, 파일 component 255바이트. 공개 publish의
    # 임시 포인터 .<physical>.json.<UUID32>.tmp까지 길이 43을 예약한다.
    if (len('shop.events.replay.' + run_generation) > 249
            or len(physical.encode('ascii')) + 43 > 255):
        raise ValueError('raw identity exceeds component length limit')
    return physical


def _query(query_name):
    if type(query_name) is not str or not query_name or '\x00' in query_name:
        raise ValueError('invalid query_name')


def _held(lock, physical):
    from lake_io.lock import lock_key
    from lake_io.local import LockRequiredError

    if (getattr(lock, 'held', False) is not True
            or getattr(lock, 'key', None) != lock_key(_DATASET, physical)
            or not callable(getattr(lock, 'assert_held', None))):
        raise LockRequiredError('raw publication requires its exact partition lock')
    lock.assert_held()


def _schema(batch_df):
    from pyspark.sql.types import (BinaryType, IntegerType, LongType,
                                   StringType, TimestampType)

    expected = {'topic': (StringType,), 'partition': (IntegerType, LongType),
                'offset': (IntegerType, LongType), 'key': (BinaryType,),
                'value': (BinaryType,), 'timestamp': (TimestampType,),
                'timestampType': (IntegerType, LongType)}
    fields = batch_df.schema.fields
    names = [field.name for field in fields]
    if (len({name.casefold() for name in names}) != len(names)
            or not set(expected).issubset(names)):
        raise ValueError('missing or ambiguous raw Kafka columns')
    if any(type(field.dataType) not in expected[field.name]
           for field in fields if field.name in expected):
        raise ValueError('invalid raw Kafka column type')
    if batch_df.isStreaming:
        raise ValueError('expected static Kafka microbatch')


def _metadata(row, kafka_partition):
    topic = row['topic']
    if (type(topic) is not str or not topic or len(topic) > 249
            or topic in ('.', '..') or re.fullmatch(r'[A-Za-z0-9._-]+', topic) is None):
        raise ValueError('invalid Kafka topic metadata')
    _integer(row['kafka_partition'], 'Kafka partition', (1 << 31) - 1)
    if row['kafka_partition'] != kafka_partition:
        raise ValueError('unexpected Kafka partition')
    offset = _integer(row['offset'], 'Kafka offset')
    ms = _integer(row['log_append_time_ms'], 'Kafka LogAppendTime', _MAX_LONG // 1000)
    us = _integer(row['kafka_ts_us'], 'Kafka microseconds')
    if us != ms * 1000:
        raise ValueError('inexact Kafka microseconds')
    return offset, topic, ms, us


def _digest_value(null, digest):
    if type(null) is not bool:
        raise ValueError('invalid raw null marker')
    if null:
        if digest is not None:
            raise ValueError('invalid null raw digest')
    elif type(digest) is not str or re.fullmatch(r'[0-9a-f]{64}', digest) is None:
        raise ValueError('invalid raw digest')
    return null, digest


def _incoming(batch_df, *, run_generation, query_name, batch_id, kafka_partition):
    from pyspark.sql import functions as F

    _schema(batch_df)
    ms = F.unix_millis(F.col('timestamp'))
    # 원문 바이트 대신 digest·null 표식·정수 메타데이터만 driver로 전달한다.
    metadata = batch_df.select(
        F.col('topic'), F.col('partition').alias('kafka_partition'), F.col('offset'),
        F.col('timestampType'), ms.alias('log_append_time_ms'),
        (ms * F.lit(1000)).alias('kafka_ts_us'),
        F.col('key').isNull().alias('key_null'), F.sha2(F.col('key'), 256).alias('key_sha'),
        F.col('value').isNull().alias('value_null'), F.sha2(F.col('value'), 256).alias('value_sha'))
    digests = {}
    for row in metadata.toLocalIterator(prefetchPartitions=False):
        if type(row['timestampType']) is not int or row['timestampType'] != 1:
            raise ValueError('expected Kafka LogAppendTime timestampType')
        offset, topic, millis, micros = _metadata(row, kafka_partition)
        if offset in digests:
            raise ValueError('duplicate Kafka offset')
        digests[offset] = (topic, millis, micros,
                           _digest_value(row['key_null'], row['key_sha']),
                           _digest_value(row['value_null'], row['value_sha']))
    raw = batch_df.select(
        F.col('topic'), F.col('partition').cast('long').alias('kafka_partition'),
        F.col('offset').cast('long').alias('offset'),
        F.col('key').alias('key_bytes'), F.col('value').alias('value_bytes'),
        ms.alias('log_append_time_ms'), (ms * F.lit(1000)).alias('kafka_ts_us'),
        F.lit('replay').alias('data_origin'), F.lit(query_name).alias('query_name'),
        F.lit(batch_id).cast('long').alias('batch_id'),
        F.lit(run_generation).alias('run_generation'))
    return raw, digests


def _canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(',', ':'))


def _unique_json(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise RawBatchConflictError('HOLD: duplicate raw identity field')
    return value


def _bytes_digest(value):
    if value is None:
        return True, None
    if type(value) is not bytes:
        raise RawBatchConflictError('HOLD: nonbinary raw bytes')
    return False, hashlib.sha256(value).hexdigest()


def _verify(backend, physical, identity, incoming, lock, expected_version):
    import pyarrow as pa
    import pyarrow.parquet as pq

    _held(lock, physical)
    # pin과 verify가 준 파일 목록만 사용하며 row 대조가 끝날 때까지 pin을 유지한다.
    with backend.reading('raw-read-' + uuid.uuid4().hex, _DATASET, physical,
                         verify=True) as (manifest, files):
        _held(lock, physical)
        if ((manifest.dataset, manifest.partition, manifest.version)
                != (_DATASET, physical, expected_version)):
            raise RawBatchConflictError('HOLD: raw manifest changed')
        paths = [Path(path) for path in files]
        identities = [path for path in paths if path.name == 'identity.json']
        if len(identities) != 1:
            raise RawBatchConflictError('HOLD: expected exactly one raw identity')
        with identities[0].open('r', encoding='utf-8') as stream:
            saved_identity = json.load(stream, object_pairs_hook=_unique_json)
        if _canonical(saved_identity) != _canonical(identity):
            raise RawBatchConflictError('HOLD: raw identity mismatch')
        parquet = [path for path in paths if path.suffix == '.parquet']
        if not parquet:
            raise RawBatchConflictError('HOLD: missing schema-bearing raw Parquet')
        seen = set()
        for path in parquet:
            _held(lock, physical)
            reader = pq.ParquetFile(path)
            try:
                schema = reader.schema_arrow
                expected_types = {
                    'topic': pa.string(), 'kafka_partition': pa.int64(), 'offset': pa.int64(),
                    'key_bytes': pa.binary(), 'value_bytes': pa.binary(),
                    'log_append_time_ms': pa.int64(), 'kafka_ts_us': pa.int64(),
                    'data_origin': pa.string(), 'query_name': pa.string(),
                    'batch_id': pa.int64(), 'run_generation': pa.string()}
                if (schema.names != list(_RAW_COLUMNS)
                        or any(schema.field(name).type != kind for name, kind in expected_types.items())):
                    raise RawBatchConflictError('HOLD: invalid raw Parquet schema')
                for batch in reader.iter_batches(batch_size=1000, columns=list(_RAW_COLUMNS)):
                    _held(lock, physical)
                    # 제한된 Arrow batch의 원문은 해시 직후 버리고 digest 사전만 대조한다.
                    for row in batch.to_pylist():
                        if any(type(row[name]) is not type(identity[name]) or row[name] != identity[name]
                               for name in ('kafka_partition', 'data_origin', 'query_name',
                                            'batch_id', 'run_generation')):
                            raise RawBatchConflictError('HOLD: raw row identity mismatch')
                        try:
                            offset, topic, ms, us = _metadata(row, identity['kafka_partition'])
                        except ValueError as error:
                            raise RawBatchConflictError('HOLD: invalid saved raw metadata') from error
                        digest = (topic, ms, us, _bytes_digest(row['key_bytes']),
                                  _bytes_digest(row['value_bytes']))
                        if offset in seen or incoming.get(offset) != digest:
                            raise RawBatchConflictError('HOLD: raw offset or digest mismatch')
                        seen.add(offset)
            finally:
                reader.close()
        if seen != incoming.keys():
            raise RawBatchConflictError('HOLD: raw offset set mismatch')
        _held(lock, physical)
        return manifest.version


def publish_raw_kafka_batch(backend, batch_df, *, run_generation, query_name,
                            batch_id, kafka_partition, lock_factory):
    """원문 게시/재사용 전체를 정확한 파티션 잠금 아래 수행하고 영수증을 반환한다."""
    physical = raw_partition_name(run_generation, batch_id, kafka_partition)
    _query(query_name)
    if not callable(lock_factory):
        raise ValueError('lock_factory must be callable')
    identity = dict(dataset=_DATASET, partition=physical, run_generation=run_generation,
                    query_name=query_name, batch_id=batch_id,
                    kafka_partition=kafka_partition, data_origin='replay')
    with lock_factory(_DATASET, physical) as lock:
        _held(lock, physical)
        manifest = backend.manifest(_DATASET, physical)
        raw, digests = _incoming(batch_df, run_generation=run_generation,
                                 query_name=query_name, batch_id=batch_id,
                                 kafka_partition=kafka_partition)
        _held(lock, physical)
        if manifest is None:
            run_id = 'raw-' + uuid.uuid4().hex
            stage = Path(backend.staging_dir(_DATASET, physical, run_id, exclusive=True))
            # 독점 sidecar 생성: 실패한 stage는 증거로 남기며 정리하지 않는다.
            with (stage / 'identity.json').open('x', encoding='utf-8') as stream:
                stream.write(_canonical(identity))
            _held(lock, physical)
            raw.write.mode('errorifexists').parquet(str(stage / 'records'))
            _held(lock, physical)
            manifest = backend.publish(_DATASET, physical, run_id, lock=lock)
            status = 'published'
        else:
            status = 'reused'
        version = _verify(backend, physical, identity, digests, lock, manifest.version)
        _held(lock, physical)
        return dict(status=status, dataset=_DATASET, partition=physical, version=version,
                    run_generation=run_generation, batch_id=batch_id,
                    kafka_partition=kafka_partition, query_name=query_name,
                    row_count=len(digests))


def make_raw_preserving_foreach_batch(*, backend, lock_factory, connection_factory,
                                      store, stage_batch_size=1000):
    """연결은 주입 factory만 소유한다. 원문 성공 이후 기존 입력/PG 접점을 실행한다."""
    from ingest.stream_foreach import make_stream_foreach_batch
    from ingest.stream_input import normalize_kafka_batch

    raw_partition_name(store.run_generation, 0, store.partition)
    _query(store.query_name)
    if store.partition != 0 or store.topic != 'shop.events.replay.' + store.run_generation:
        raise ValueError('inconsistent raw query/store configuration')
    if not callable(lock_factory):
        raise ValueError('lock_factory must be callable')
    sink = make_stream_foreach_batch(connection_factory=connection_factory, store=store,
                                     stage_batch_size=stage_batch_size)

    def callback(raw_static_df, batch_id):
        receipt = publish_raw_kafka_batch(
            backend, raw_static_df, run_generation=store.run_generation,
            query_name=store.query_name, batch_id=batch_id,
            kafka_partition=store.partition, lock_factory=lock_factory)
        normalized = normalize_kafka_batch(raw_static_df, run_generation=store.run_generation)
        return {'raw': receipt, 'sink': sink(normalized, batch_id)}

    return callback

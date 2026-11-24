"""검증된 세대 파일과 원문 선게시 callback을 Kafka query 시작에 연결한다.

import와 callback 생성은 PG 환경·JVM·네트워크를 참조하지 않는다.
실제 load/start 및 파일·DB 접근은 명시 호출의 외부 경계다.
"""
import re

from ingest.stream_checkpoint import CheckpointHoldError, _identity_valid, _int64
from ingest.stream_checkpoint_io import (
    _path_parts, observe_checkpoint_files, start_from_checkpoint_files,
)
from ingest.stream_input import build_kafka_stream_source
from ingest.stream_raw import make_raw_preserving_foreach_batch


def start_kafka_query(spark, connection, store, *, bootstrap_servers,
                      generation_dir, backend, lock_factory, connection_factory,
                      now_us, trigger_interval_ms, max_offsets_per_trigger,
                      stage_batch_size=1000):
    """파일 검증 → builder 준비 → 기존 intent COMMIT guard → start 한 번.

    캡처 오프셋은 불변 manifest에서 얻는다. DB와의 최종 대조는 기존 guard가
    수행하며, 실패를 수선·재시도하지 않는다. query 수명은 호출자가 소유한다.
    """
    for name, value in (('trigger_interval_ms', trigger_interval_ms),
                        ('max_offsets_per_trigger', max_offsets_per_trigger)):
        if not _int64(value) or value == 0:
            raise ValueError('invalid ' + name)
    if not _int64(now_us):
        raise ValueError('invalid now_us')
    if (not isinstance(bootstrap_servers, str)
            or re.fullmatch(r'127\.0\.0\.1:[0-9]{1,5}', bootstrap_servers) is None
            or not 1 <= int(bootstrap_servers.rsplit(':', 1)[1]) <= 65535):
        raise ValueError('expected explicit single loopback Kafka broker')
    # 기존 파일 경계와 같은 경로 표기를 사용한다. 생성·정규화·수선은 없다.
    generation_dir, _parts = _path_parts(generation_dir)
    observed = observe_checkpoint_files(generation_dir)
    identity = observed['manifest_identity']
    if (not _identity_valid(identity)
            or identity != observed['checkpoint_identity']
            or type(store.partition) is not int or store.partition != 0
            or type(store.schema_oid) is not int
            or identity['serving_schema_oid'] != store.schema_oid
            or identity['run_generation'] != store.run_generation
            or identity['topic'] != store.topic
            or identity['query_name'] != store.query_name):
        raise CheckpointHoldError('checkpoint query identity HOLD')
    # active 목록 조회만 한다. 기존 query를 중지하거나 프로세스를 종료하지 않는다.
    if any(query.name == store.query_name for query in spark.streams.active):
        raise ValueError('query name already active')
    # 기존 factory가 stage chunk 허용 범위와 factory 형식도 load 전에 검사한다.
    callback = make_raw_preserving_foreach_batch(
        backend=backend, lock_factory=lock_factory,
        connection_factory=connection_factory, store=store,
        stage_batch_size=stage_batch_size)
    source = build_kafka_stream_source(
        spark, bootstrap_servers=bootstrap_servers,
        run_generation=store.run_generation, start_offset=identity['start_offset'],
        max_offsets_per_trigger=max_offsets_per_trigger)
    if source.isStreaming is not True:
        raise ValueError('expected streaming Kafka source')
    writer = (source.writeStream.queryName(store.query_name)
              .option('checkpointLocation', generation_dir + '/checkpoint')
              .foreachBatch(callback)
              .trigger(processingTime=f'{trigger_interval_ms} milliseconds'))
    # 파일 재관측과 실 DB intent COMMIT이 반환한 뒤에만 writer.start가 호출된다.
    # start 예외를 그대로 전파하므로 이미 COMMIT된 intent도 그대로 보존된다.
    return start_from_checkpoint_files(
        connection, store, generation_dir=generation_dir,
        start_query=writer.start, now_us=now_us)

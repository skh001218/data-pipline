"""외부에서 명시적으로 얻은 세대·체크포인트 스냅샷의 시작 판정.

파일 관측·Spark 로드·접속·자동 복구는 수행하지 않는다.
"""
import re


class CheckpointHoldError(ValueError):
    """세대 짝이나 진행 상태를 확정할 수 없어 시작을 보류한다."""


_IDENTITY_KEYS = frozenset(("run_generation", "query_name", "topic", "start_offset",
                            "serving_schema_oid", "checkpoint_generation"))
_INT64_MAX = (1 << 63) - 1


def _hold():
    # 외부 identity·원문·접속값을 오류에 포함하지 않는다.
    raise CheckpointHoldError("checkpoint start HOLD")


def _int64(value):
    return type(value) is int and 0 <= value <= _INT64_MAX


def _identity_valid(identity):
    if type(identity) is not dict or identity.keys() != _IDENTITY_KEYS:
        return False
    gen = identity['run_generation']
    query = identity['query_name']
    return (type(gen) is str and re.fullmatch(r'[A-Za-z0-9_-]+', gen) is not None
            and type(query) is str and query.endswith('-' + gen)
            and len(query) > len(gen) + 1 and '\x00' not in query
            and type(identity['topic']) is str
            and identity['topic'] == 'shop.events.replay.' + gen
            and type(identity['checkpoint_generation']) is str
            and identity['checkpoint_generation'] == gen
            and type(identity['serving_schema_oid']) is int
            and identity['serving_schema_oid'] > 0
            and _int64(identity['start_offset']))


def evaluate_checkpoint_start(*, manifest_identity, serving_identity,
                              checkpoint_identity, start_intent,
                              spark_metadata_present, ledger_last_batch,
                              checkpoint_last_batch, ledger_empty,
                              stream_events_empty, finalized=False,
                              checkpoint_offsets_batch0_present=False):
    """확정된 상태만 허용하며 불명 상태를 빈값으로 수선하지 않는다."""
    identities = (manifest_identity, serving_identity, checkpoint_identity)
    if (not all(_identity_valid(value) for value in identities)
            or manifest_identity != serving_identity
            or manifest_identity != checkpoint_identity):
        _hold()
    if any(type(flag) is not bool for flag in
           (start_intent, spark_metadata_present, ledger_empty,
            stream_events_empty, finalized, checkpoint_offsets_batch0_present)):
        _hold()
    L, C = ledger_last_batch, checkpoint_last_batch
    if any(value is not None and not _int64(value) for value in (L, C)):
        _hold()
    if (finalized or ledger_empty != (L is None)
            or (checkpoint_offsets_batch0_present and not spark_metadata_present)):
        _hold()
    if ledger_empty and not stream_events_empty:
        _hold()
    if not start_intent:
        if (not spark_metadata_present and ledger_empty and stream_events_empty
                and L is None and C is None):
            return 'initial'
        _hold()
    if not spark_metadata_present:
        _hold()
    if L is None and C is None:
        return 'resume'
    # r2의 -1은 내부 비교에만 사용한다. 외부 None 스냅샷은 보존한다.
    effective_l = -1 if L is None else L
    effective_c = -1 if C is None else C
    if L == 0 and C is None and not checkpoint_offsets_batch0_present:
        _hold()
    if effective_l == effective_c or effective_l == effective_c + 1:
        return 'resume'
    _hold()


def start_guarded_query(connection, store, *, manifest_identity,
                        checkpoint_identity, spark_metadata_present,
                        checkpoint_last_batch, start_query, now_us,
                        checkpoint_offsets_batch0_present=False):
    """intent의 실제 COMMIT 반환 이후에만 명시한 start를 정확히 한 번 호출한다."""
    if not callable(start_query):
        _hold()
    # 순수 판정 import에는 PostgreSQL 패키지도 필요하지 않다.
    from ingest.stream_store import begin_stream_start
    begin_stream_start(connection, store, manifest_identity=manifest_identity,
                       checkpoint_identity=checkpoint_identity,
                       spark_metadata_present=spark_metadata_present,
                       checkpoint_last_batch=checkpoint_last_batch, now_us=now_us,
                       checkpoint_offsets_batch0_present=checkpoint_offsets_batch0_present)
    # start 예외는 그대로 전파한다. 이미 기록한 intent를 취소하거나 재시도하지 않는다.
    return start_query()

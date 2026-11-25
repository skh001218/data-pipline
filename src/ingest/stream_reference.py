"""주입된 원문·Admin 구간·PG 스냅샷의 작은 독립 참조 어댑터.

분류는 SHA로 고정한 sim.reference만 수행한다. wire decoder는 생산 입력과
공유하므로 decoder 자체의 독립 검증은 아니다. 접속/SQL/clock/재시도는 없고,
PASS도 실제 PG·Kafka·checkpoint 복구 성공이나 거부 실행의 증명이 아니다.
모델 파일은 함수 호출 때만 읽으며 검사한 동일 bytes를 격리 실행한다.
"""
import base64
import hashlib
import json
from pathlib import Path

from ingest.stream_wire import parse_kafka_record


class StreamReferenceError(ValueError):
    """입력 내용이 노출되지 않는 고정 오류 코드."""


_MODEL_SHA = '011241ae7b349e32f127ef1462beb2e13711cb36ea08f7befbbd72a10119b17a'
_I64 = (1 << 63) - 1
_CLASSES = ('malformed', 'future', 'duplicate', 'late', 'accepted')


def _fail(code):
    raise StreamReferenceError(code) from None


def _int(value, *, minimum=0, nullable=False):
    if nullable and value is None:
        return
    if type(value) is not int or not minimum <= value <= _I64:
        _fail('INTEGER_RANGE')


def _time(value):
    _int(value, minimum=-(1 << 63), nullable=True)


def _dict(row, fields):
    if type(row) is not dict or not set(fields.split()).issubset(row):
        _fail('REQUIRED_COLUMNS')


def _bytes(value):
    if value is None:
        return None
    if not isinstance(value, (bytes, bytearray, memoryview)):
        _fail('RAW_BYTES')
    try:
        return bytes(value)
    except (TypeError, ValueError):
        _fail('RAW_BYTES')


def _equal(actual, expected):
    # bool/float가 정수와 동등 비교되어 통과하지 않게 한다.
    if type(actual) is not type(expected):
        return False
    if type(expected) is dict:
        return (actual.keys() == expected.keys()
                and all(_equal(actual[k], v) for k, v in expected.items()))
    if type(expected) is list:
        return (len(actual) == len(expected)
                and all(_equal(a, b) for a, b in zip(actual, expected)))
    return actual == expected


def _match(row, expected, code):
    if any(k not in row or not _equal(row[k], v) for k, v in expected.items()):
        _fail(code)


def _reference(window_us, horizon_us, future_tolerance_us):
    try:
        source = (Path(__file__).resolve().parents[2] / 'sim' / 'stream_sink_sim_v6.py').read_bytes()
    except OSError:
        _fail('MODEL_READ')
    if hashlib.sha256(source).hexdigest() != _MODEL_SHA:
        _fail('MODEL_PIN')
    namespace = {'__name__': '_stream_reference_pinned_'}
    exec(compile(source, '<고정독립모델>', 'exec'), namespace)
    namespace.update(WIN=window_us, H=horizon_us, FUT=future_tolerance_us)
    return namespace['reference']


def audit_stream_snapshot(*, raw_records, progress, received_records,
                          stream_events, stream_metrics, batch_ledger,
                          finalized_history, start_offset, end_offset_exclusive,
                          query_name, run_generation, window_us, horizon_us,
                          future_tolerance_us, post_finalize_refused,
                          max_records, max_batches) -> dict:
    """독립 캡처 구간과 완성된 스냅샷만 검사한다. 모든 입력은 변경하지 않는다.

    finalized_history는 커밋 1..N마다 당시 finalized=True인 metric 행 전체다.
    post_finalize_refused=True는 호출자가 별도 실제 거부 시도를 기록했다는
    진술이며 여기서 실행하거나 진위를 증명하지 않는다.
    """
    for v in (max_records, max_batches, window_us):
        _int(v, minimum=1)
    for v in (horizon_us, future_tolerance_us, start_offset, end_offset_exclusive):
        _int(v)
    if end_offset_exclusive < start_offset or end_offset_exclusive - start_offset > max_records:
        _fail('RANGE_CAP')
    if (type(query_name) is not str or type(run_generation) is not str
            or not run_generation or not query_name.endswith('-' + run_generation)):
        _fail('GENERATION')
    if post_finalize_refused is not True:
        _fail('POST_FINALIZE_EVIDENCE')
    for rows, cap in ((raw_records, max_records), (received_records, max_records),
                      (stream_events, max_records), (stream_metrics, 2 * max_records),
                      (batch_ledger, max_batches), (finalized_history, max_batches)):
        if type(rows) is not list or len(rows) > cap:
            _fail('INPUT_CAP')
    topic = 'shop.events.replay.' + run_generation
    scope = dict(query_name=query_name, topic=topic, partition=0)

    def optional_scope(row):
        # 실열 이외의 추가 명시 scope도 충돌하면 거부한다.
        for k, v in dict(**scope, run_generation=run_generation, gen=run_generation,
                         time_unit='us', data_origin='replay', window_us=window_us,
                         horizon_us=horizon_us, future_tolerance_us=future_tolerance_us).items():
            if k in row:
                _match(row, {k: v}, 'SNAPSHOT_SCOPE')

    def scoped(row):
        _match(row, scope, 'SNAPSHOT_SCOPE')
        optional_scope(row)

    _dict(progress, 'query_name run_generation checkpoint_generation start_intent_us topic partition start_offset next_offset max_event_time_us boundary_us time_unit commit_seq status end_offset_exclusive window_us horizon_us future_tolerance_us')
    scoped(progress)
    _match(progress, dict(run_generation=run_generation, checkpoint_generation=run_generation,
                         start_offset=start_offset, next_offset=end_offset_exclusive,
                         end_offset_exclusive=end_offset_exclusive, status='finalized',
                         commit_seq=len(batch_ledger), time_unit='us', window_us=window_us,
                         horizon_us=horizon_us, future_tolerance_us=future_tolerance_us), 'PROGRESS_STATE')
    _time(progress['max_event_time_us'])
    _time(progress['boundary_us'])
    if 'start_intent_us' in progress:
        _int(progress['start_intent_us'], nullable=True)

    raw, normalized, raw_batches = {}, {}, {}
    for row in raw_records:
        _dict(row, 'topic kafka_partition offset key_bytes value_bytes log_append_time_ms kafka_ts_us data_origin query_name batch_id run_generation')
        _match(row, dict(topic=topic, kafka_partition=0, data_origin='replay',
                         query_name=query_name, run_generation=run_generation), 'RAW_SCOPE')
        off = row['offset']
        _int(off)
        _int(row['batch_id'])
        _int(row['log_append_time_ms'])
        _int(row['kafka_ts_us'])
        if not start_offset <= off < end_offset_exclusive or off in raw:
            _fail('RAW_COVERAGE')
        if row['log_append_time_ms'] * 1000 != row['kafka_ts_us']:
            _fail('RAW_TIMESTAMP')
        key, value = _bytes(row['key_bytes']), _bytes(row['value_bytes'])
        try:
            decoded = parse_kafka_record(topic=topic, partition=0, offset=off,
                key=key, value=value, kafka_timestamp_ms=row['log_append_time_ms'],
                expected_generation=run_generation)
        except ValueError:
            _fail('WIRE_GENERATION')
        payload, good = decoded.payload, not decoded.bad
        t = decoded.event_ts_us
        _time(t)
        eid = payload['event_id'] if good else None
        cat = payload['category_id'] if good else None
        if good and cat is None:
            cat = '__missing_category_id__'
        raw[off] = dict(offset=off, eid=eid, t=t, kafka_ts=decoded.kafka_ts_us,
                        cat=cat, bad=decoded.bad)
        normalized[off] = dict(offset=off, eid=eid,
            t_us=t, kafka_ts_us=decoded.kafka_ts_us, cat=cat, bad=decoded.bad,
            gen=run_generation,
            raw_key_b64=None if key is None else base64.b64encode(key).decode('ascii'),
            raw_value_b64=None if value is None else base64.b64encode(value).decode('ascii'),
            kafka_timestamp_ms=decoded.kafka_timestamp_ms,
            wire_payload_json=json.dumps(payload, ensure_ascii=True) if payload is not None else None,
            event_type=payload['event_type'] if good else None, data_origin='replay')
        raw_batches[off] = row['batch_id']
    if len(raw) != end_offset_exclusive - start_offset:
        _fail('RAW_COVERAGE')

    ledger, seen_seq = {}, set()
    for row in batch_ledger:
        _dict(row, 'query_name batch_id commit_seq topic partition lo hi count empty f_prev_us f_new_us')
        scoped(row)
        _int(row['batch_id'])
        _int(row['commit_seq'], minimum=1)
        _int(row['count'])
        _time(row['f_prev_us'])
        _time(row['f_new_us'])
        if type(row['empty']) is not bool:
            _fail('LEDGER_SHAPE')
        if row['batch_id'] in ledger or row['commit_seq'] in seen_seq:
            _fail('LEDGER_DUPLICATE')
        ledger[row['batch_id']] = row
        seen_seq.add(row['commit_seq'])
    ordered = sorted(ledger.values(), key=lambda r: r['commit_seq'])
    model_ledger, cursor = {}, start_offset
    for seq, row in enumerate(ordered, 1):
        if row['commit_seq'] != seq:
            _fail('LEDGER_SEQUENCE')
        if row['empty']:
            if row['lo'] is not None or row['hi'] is not None or row['count'] != 0:
                _fail('EMPTY_LEDGER')
            lo, hi = cursor, cursor - 1
        else:
            lo, hi = row['lo'], row['hi']
            _int(lo)
            _int(hi)
            if lo != cursor or hi < lo or hi >= end_offset_exclusive or row['count'] != hi - lo + 1:
                _fail('LEDGER_RANGE')
            if any(raw_batches[o] != row['batch_id'] for o in range(lo, hi + 1)):
                _fail('RAW_BATCH')
            cursor = hi + 1
        model_ledger[row['batch_id']] = dict(lo=lo, hi=hi, seq=seq, empty=row['empty'])
    if cursor != end_offset_exclusive:
        _fail('LEDGER_COVERAGE')

    ref = _reference(window_us, horizon_us, future_tolerance_us)
    cls, accepted_ids, metrics, boundaries, final_boundary, final_windows = ref(list(raw.values()), model_ledger)
    _time(final_boundary)
    for previous, current in boundaries.values():
        _time(previous)
        _time(current)
    for row in ordered:
        if (row['f_prev_us'], row['f_new_us']) != boundaries[row['batch_id']]:
            _fail('LEDGER_BOUNDARY')
    if progress['boundary_us'] != final_boundary:
        _fail('FINAL_BOUNDARY')
    max_t = max((raw[o]['t'] for o, c in cls.items() if c == 'accepted'), default=None)
    if progress['max_event_time_us'] != max_t:
        _fail('MAX_EVENT_TIME')

    def record_match(record, off):
        _dict(record, 'offset eid t_us kafka_ts_us cat bad gen')
        optional_scope(record)
        _match(record, normalized[off], 'NORMALIZED_RAW')

    received = set()
    for row in received_records:
        _dict(row, 'query_name topic partition offset classification record t_us kafka_ts_us raw_key raw_value')
        scoped(row)
        off = row['offset']
        _int(off)
        if off not in raw or off in received:
            _fail('RECEIVED_COVERAGE')
        received.add(off)
        _match(row, dict(classification=cls[off], t_us=raw[off]['t'], kafka_ts_us=raw[off]['kafka_ts']), 'RECEIVED_CLASS_TIME')
        record_match(row['record'], off)
        for column, encoded in (('raw_key', 'raw_key_b64'), ('raw_value', 'raw_value_b64')):
            actual = _bytes(row[column])
            expected = normalized[off][encoded]
            if (None if actual is None else base64.b64encode(actual).decode('ascii')) != expected:
                _fail('RECEIVED_RAW_BYTES')
    if received != raw.keys():
        _fail('RECEIVED_COVERAGE')

    accepted = set()
    for row in stream_events:
        _dict(row, 'query_name event_id event_time_us category topic partition offset record')
        scoped(row)
        off = row['offset']
        _int(off)
        if off not in raw or cls[off] != 'accepted':
            _fail('ACCEPTED_REPRESENTATIVE')
        r = raw[off]
        _match(row, dict(event_id=r['eid'], event_time_us=r['t'], category=r['cat']), 'ACCEPTED_PAYLOAD')
        if row['event_id'] in accepted:
            _fail('ACCEPTED_DUPLICATE')
        accepted.add(row['event_id'])
        record_match(row['record'], off)
    if accepted != accepted_ids:
        _fail('ACCEPTED_IDS')

    def metric_map(rows, *, final_only):
        result = {}
        for row in rows:
            _dict(row, 'query_name window_start_us window_end_us metric dim value finalized')
            _match(row, dict(query_name=query_name), 'METRIC_SCOPE')
            optional_scope(row)
            start = row['window_start_us']
            _time(start)
            _time(row['window_end_us'])
            _int(row['value'])
            if (start is None or row['window_end_us'] is None
                    or start % window_us or row['window_end_us'] != start + window_us
                    or type(row['metric']) is not str or type(row['dim']) is not str
                    or row['metric'] not in ('events', 'events_by_cat')
                    or (row['metric'] == 'events' and row['dim'] != '')
                    or type(row['finalized']) is not bool
                    or (final_only and not row['finalized'])):
                _fail('METRIC_SHAPE')
            key = (start, row['metric'], row['dim'])
            if key in result:
                _fail('METRIC_DUPLICATE')
            result[key] = row['value']
        return result

    observed_metrics = metric_map(stream_metrics, final_only=True)
    if observed_metrics != metrics:
        _fail('METRIC_VALUES')
    if {k[0] for k in observed_metrics} != final_windows:
        _fail('FINALIZED_WINDOWS')
    if len(finalized_history) != len(ordered):
        _fail('HISTORY_COVERAGE')
    history = {}
    for snapshot in finalized_history:
        _dict(snapshot, 'commit_seq metrics')
        seq = snapshot['commit_seq']
        _int(seq, minimum=1)
        if seq > len(ordered) or seq in history:
            _fail('HISTORY_SEQUENCE')
        rows = snapshot['metrics']
        if type(rows) is not list or len(rows) > 2 * max_records:
            _fail('INPUT_CAP')
        history[seq] = metric_map(rows, final_only=True)
    fixed = {}
    for seq, row in enumerate(ordered, 1):
        boundary = boundaries[row['batch_id']][1]
        expected = {k: v for k, v in metrics.items() if boundary is not None and k[0] + window_us <= boundary}
        observed = history[seq]
        if observed != expected or any(observed.get(k) != v for k, v in fixed.items()):
            _fail('FINALIZED_IMMUTABILITY')
        fixed = observed
    return dict(status='PASS_REFERENCE_SNAPSHOT_ONLY',
                counts={c: sum(v == c for v in cls.values()) for c in _CLASSES},
                raw_count=len(raw), received_count=len(received),
                accepted_count=len(accepted), ledger_batches=len(ledger),
                final_boundary_us=final_boundary, finalized_windows_us=sorted(final_windows))

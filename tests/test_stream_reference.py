"""S5-REF 연결 전용 고정 정답. 서비스·생산 분류기·모델 fixture 실행 없음.

아래 분류, 경계, 집계는 사람이 적은 값이다. wire decoder를 공유한다는
어댑터의 한계는 남으며, 이 시험은 실제 PG/Kafka/복구 성공을 주장하지 않는다.
"""
import base64
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import inspect
from pathlib import Path
import re
import sys

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / 'src'))
from ingest.stream_reference import StreamReferenceError, audit_stream_snapshot

import json

US = 1_000_000
GEN = 'ref-fixed'
QUERY = 'q-ref-fixed'
TOPIC = 'shop.events.replay.' + GEN
COUNTS = {'malformed': 1, 'future': 1, 'duplicate': 1, 'late': 1, 'accepted': 3}
LABELS = ('accepted', 'accepted', 'late', 'duplicate', 'future', 'malformed', 'accepted')


def _stamp(us):
    # float timestamp를 거치지 않고 정수 마이크로초로 fixture를 인코딩한다.
    return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


def _metric(window, metric, dim, value=1):
    return dict(query_name=QUERY, window_start_us=window,
                window_end_us=window + 60 * US, metric=metric, dim=dim,
                value=value, finalized=True)


def _golden():
    # 기존 7행 사례의 수치를 명시적으로 µs로 올린다. duplicate가 late보다 우선.
    specs = [(0, 'a', 100 * US, 100_000), (1, 'b', 1000 * US, 1_000_000),
             (2, 'c', 120 * US, 1_010_000), (3, 'a', 100 * US, 1_020_000),
             (4, 'd', 9000 * US, 1_030_000), (5, None, None, 0),
             (6, 'f', 1100 * US, 1_100_000)]
    raw, received, events = [], [], []
    for off, letter, t_us, ms in specs:
        payload = None if letter is None else dict(
            event_id=letter * 64, run_generation=GEN, event_ts=_stamp(t_us),
            original_event_ts='1970-01-01 00:00:00 UTC', sent_at=_stamp(ms * 1000),
            replay_batch_id='fixed', event_type='view', category_id='A', price=None)
        key = None if off == 5 else b'\x00\xff' + bytes([off])
        value = None if payload is None else json.dumps(payload, ensure_ascii=True).encode()
        batch_id = 0 if off < 2 else 2 if off < 4 else 3
        raw.append(dict(topic=TOPIC, kafka_partition=0, offset=off, key_bytes=key,
                        value_bytes=value, log_append_time_ms=ms, kafka_ts_us=ms * 1000,
                        data_origin='replay', query_name=QUERY, batch_id=batch_id,
                        run_generation=GEN))
        record = dict(offset=off, eid=None if letter is None else letter * 64,
                      t_us=t_us, kafka_ts_us=ms * 1000, cat=None if letter is None else 'A',
                      bad=letter is None, gen=GEN,
                      raw_key_b64=None if key is None else base64.b64encode(key).decode('ascii'),
                      raw_value_b64=None if value is None else base64.b64encode(value).decode('ascii'),
                      kafka_timestamp_ms=ms,
                      wire_payload_json=None if payload is None else json.dumps(payload, ensure_ascii=True),
                      event_type=None if letter is None else 'view', data_origin='replay')
        received.append(dict(query_name=QUERY, topic=TOPIC, partition=0, offset=off,
                             classification=LABELS[off], record=record,
                             t_us=t_us, kafka_ts_us=ms * 1000, raw_key=key, raw_value=value))
        if off in (0, 1, 6):
            events.append(dict(query_name=QUERY, event_id=letter * 64,
                               event_time_us=t_us, category='A', topic=TOPIC,
                               partition=0, offset=off, record=deepcopy(record)))
    ledger = []
    # 빈 배치는 PG 실제 표현인 None/None/count=0을 쓴다.
    for bid, lo, hi, count, prev, new in [
            (0, 0, 1, 2, None, 400 * US),
            (1, None, None, 0, 400 * US, 400 * US),
            (2, 2, 3, 2, 400 * US, 400 * US),
            (3, 4, 6, 3, 400 * US, 500 * US)]:
        ledger.append(dict(query_name=QUERY, topic=TOPIC, partition=0, batch_id=bid,
                           commit_seq=bid + 1, lo=lo, hi=hi, count=count, empty=count == 0,
                           f_prev_us=prev, f_new_us=new))
    metrics = [_metric(w, m, d) for w in (60 * US, 960 * US, 1080 * US)
               for m, d in (('events', ''), ('events_by_cat', 'A'))]
    # 처음 확정된 [60,120) 두 행은 모든 후속 커밋에도 그대로다.
    history = [dict(commit_seq=seq, metrics=deepcopy(metrics[:2])) for seq in (1, 2, 3, 4)]
    progress = dict(query_name=QUERY, run_generation=GEN, checkpoint_generation=GEN,
                    start_intent_us=None, topic=TOPIC, partition=0,
                    start_offset=0, next_offset=7, max_event_time_us=1100 * US,
                    boundary_us=1140 * US, time_unit='us', commit_seq=4,
                    status='finalized', end_offset_exclusive=7,
                    window_us=60 * US, horizon_us=600 * US, future_tolerance_us=300 * US)
    return dict(raw_records=raw, progress=progress, received_records=received,
                stream_events=events, stream_metrics=metrics, batch_ledger=ledger,
                finalized_history=history, start_offset=0, end_offset_exclusive=7,
                query_name=QUERY, run_generation=GEN, window_us=60 * US,
                horizon_us=600 * US, future_tolerance_us=300 * US,
                post_finalize_refused=True, max_records=7, max_batches=4)


def _reject(args):
    before = deepcopy(args)
    with pytest.raises(StreamReferenceError) as caught:
        audit_stream_snapshot(**args)
    assert isinstance(caught.value, ValueError)
    # 실패 메시지에는 payload·연결값이 들어갈 수 없다.
    message = str(caught.value)
    assert re.fullmatch(r'[A-Z가-힣][A-Z0-9_가-힣]{0,79}', message), '짧은 enum 오류 필요'
    assert args == before, '실패 시 입력 변경'


def test_fixed_api_has_only_required_keyword_arguments():
    sig = inspect.signature(audit_stream_snapshot)
    assert set(sig.parameters) == set(_golden())
    assert all(p.kind == inspect.Parameter.KEYWORD_ONLY and p.default is inspect.Parameter.empty
               for p in sig.parameters.values())


def test_seven_records_five_classes_empty_batch_fixed_golden():
    args = _golden()
    before = deepcopy(args)
    result = audit_stream_snapshot(**args)
    assert result['status'] == 'PASS_REFERENCE_SNAPSHOT_ONLY'
    assert result['counts'] == COUNTS
    assert result['raw_count'] == result['received_count'] == 7
    assert result['accepted_count'] == 3
    assert result['ledger_batches'] == 4
    assert result['final_boundary_us'] == 1_140_000_000
    assert type(result['final_boundary_us']) is int
    assert result['finalized_windows_us'] == [60_000_000, 960_000_000, 1_080_000_000]
    assert all(type(w) is int for w in result['finalized_windows_us'])
    assert args == before, '정상 시 입력 변경'


@pytest.mark.parametrize('table,action', [
    ('raw_records', 'missing'), ('raw_records', 'duplicate'), ('raw_records', 'extra'),
    ('received_records', 'missing'), ('received_records', 'duplicate'),
    ('stream_events', 'missing'), ('stream_events', 'duplicate'),
    ('stream_metrics', 'missing'), ('stream_metrics', 'duplicate'),
    ('batch_ledger', 'duplicate'),
])
def test_missing_extra_duplicate_rows_rejected_before_key_collapse(table, action):
    args = _golden()
    rows = args[table]
    if action == 'missing':
        rows.pop()
    elif action == 'duplicate':
        rows.append(deepcopy(rows[0]))
    else:
        rows.append(dict(rows[0], offset=7))
    _reject(args)


@pytest.mark.parametrize('table,index,field,value', [
    ('batch_ledger', 2, 'lo', 3),             # 틈
    ('batch_ledger', 2, 'lo', 1),             # 겹침
    ('batch_ledger', 1, 'lo', 2),             # 빈 배치 표현 훼손
    ('batch_ledger', 2, 'commit_seq', 2),     # 순번 중복
    ('batch_ledger', 2, 'commit_seq', 8),     # 순번 누락
    ('batch_ledger', 2, 'batch_id', 0),       # batch ID 중복
    ('batch_ledger', 0, 'f_new_us', 400_000_001),
    ('stream_events', 0, 'category', '변조'),
    ('stream_events', 0, 'event_time_us', 100_000_001),
    ('stream_events', 0, 'offset', 3),
    ('stream_metrics', 0, 'value', 2),
    ('stream_metrics', 0, 'window_end_us', 120_000_001),
    ('stream_metrics', 0, 'finalized', False),
    ('received_records', 3, 'classification', 'late'), # duplicate가 late보다 우선
    ('received_records', 4, 'classification', 'accepted'),
    ('received_records', 0, 'raw_value', '변조'.encode()),
    ('received_records', 0, 'raw_key', '변조'.encode()),
    ('received_records', 0, 'kafka_ts_us', 100_000_001),
    ('raw_records', 0, 'kafka_ts_us', 100_000_001),
    ('raw_records', 0, 'data_origin', 'real'),
    ('raw_records', 0, 'run_generation', 'foreign'),
    ('raw_records', 0, 'topic', 'shop.events.replay.foreign'),
    ('raw_records', 0, 'kafka_partition', 1),
    ('raw_records', 0, 'batch_id', 3),
    ('received_records', 0, 'query_name', 'foreign'),
])
def test_snapshot_tampering_fails_closed(table, index, field, value):
    args = _golden()
    args[table][index][field] = value
    _reject(args)


@pytest.mark.parametrize('field,value', [
    ('boundary_us', 1_140_000_001), ('commit_seq', 3), ('next_offset', 6),
    ('end_offset_exclusive', 8), ('start_offset', 1), ('status', 'running'),
    ('run_generation', 'foreign'), ('checkpoint_generation', 'foreign'),
    ('time_unit', 's'), ('window_us', 60), ('horizon_us', 600),
    ('future_tolerance_us', 300),
])
def test_progress_identity_configuration_and_finalization(field, value):
    args = _golden()
    args['progress'][field] = value
    _reject(args)


@pytest.mark.parametrize('target', ['later_history', 'final', 'missing_later', 'history_duplicate'])
def test_once_finalized_window_is_immutable(target):
    args = _golden()
    if target == 'later_history':
        args['finalized_history'][2]['metrics'][0]['value'] = 2
    elif target == 'final':
        args['stream_metrics'][0]['value'] = 2
    elif target == 'missing_later':
        args['finalized_history'][2]['metrics'].pop(0)
    else:
        args['finalized_history'][0]['metrics'].append(deepcopy(args['stream_metrics'][0]))
    _reject(args)


@pytest.mark.parametrize('field,value', [
    ('post_finalize_refused', False), ('post_finalize_refused', 1),
    ('window_us', True), ('window_us', 0), ('horizon_us', -1),
    ('future_tolerance_us', 300_000_000.0), ('horizon_us', 1 << 63),
    ('max_records', True), ('max_records', 0), ('max_records', 6),
    ('max_batches', True), ('max_batches', 0), ('max_batches', 3),
    ('start_offset', False), ('end_offset_exclusive', 1 << 63),
])
def test_integer_microseconds_bool_and_caps(field, value):
    args = _golden()
    args[field] = value
    _reject(args)


@pytest.mark.parametrize('table,index,field', [
    ('raw_records', 0, 'key_bytes'), ('raw_records', 0, 'run_generation'),
    ('received_records', 0, 'raw_value'), ('stream_events', 0, 'record'),
    ('stream_metrics', 0, 'finalized'), ('batch_ledger', 1, 'lo'),
])
def test_required_columns_must_not_be_synthesized(table, index, field):
    args = _golden()
    del args[table][index][field]
    _reject(args)


def test_normalized_record_must_match_original_wire():
    args = _golden()
    args['received_records'][0]['record']['cat'] = '변조'
    _reject(args)


def test_readable_foreign_wire_generation_precedes_bad_payload():
    args = _golden()
    args['raw_records'][5]['value_bytes'] = b'{"run_generation":"foreign","event_ts":3}'
    _reject(args)


def test_appropriate_extra_columns_are_allowed():
    args = _golden()
    args['progress']['표시용'] = '고정'
    args['received_records'][0]['표시용'] = '고정'
    assert audit_stream_snapshot(**args)['counts'] == COUNTS


@pytest.mark.parametrize('container', [bytearray, memoryview])
def test_byte_containers_preserve_original_bytes(container):
    args = _golden()
    for row in args['raw_records']:
        for key in ('key_bytes', 'value_bytes'):
            if row[key] is not None:
                row[key] = container(row[key])
    # memoryview는 deepcopy 불가: bytes 스냅샷으로 호출 전후 값을 비교한다.
    before = [(None if r['key_bytes'] is None else bytes(r['key_bytes']),
               None if r['value_bytes'] is None else bytes(r['value_bytes']))
              for r in args['raw_records']]
    assert audit_stream_snapshot(**args)['counts'] == COUNTS
    assert before == [(None if r['key_bytes'] is None else bytes(r['key_bytes']),
                       None if r['value_bytes'] is None else bytes(r['value_bytes']))
                      for r in args['raw_records']]


def test_subsecond_microseconds_are_not_rounded():
    args = _golden()
    # 첫 수용과 그 중복 원문의 1µs를 보존해도 창과 최종 경계는 그대로다.
    for off in (0, 3):
        payload = json.loads(args['raw_records'][off]['value_bytes'])
        payload['event_ts'] = '1970-01-01T00:01:40.000001Z'
        value = json.dumps(payload, ensure_ascii=True).encode()
        args['raw_records'][off]['value_bytes'] = value
        row = args['received_records'][off]
        row['raw_value'] = value
        row['t_us'] = 100_000_001
        row['record'].update(t_us=100_000_001,
                             raw_value_b64=base64.b64encode(value).decode('ascii'),
                             wire_payload_json=json.dumps(payload, ensure_ascii=True))
    args['stream_events'][0].update(event_time_us=100_000_001,
                                   record=deepcopy(args['received_records'][0]['record']))
    result = audit_stream_snapshot(**args)
    assert result['counts'] == COUNTS
    assert result['final_boundary_us'] == 1_140_000_000
    assert result['finalized_windows_us'] == [60_000_000, 960_000_000, 1_080_000_000]

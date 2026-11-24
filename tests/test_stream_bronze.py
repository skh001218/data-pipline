"""합성 bronze 접점 시험: actualFS=true, nativeServices=false."""
import copy
from datetime import date, datetime
import inspect
import os
from pathlib import Path
import tempfile

import pytest

from ingest.bronze_output import _BRONZE_SCHEMA
from ingest.identity import source_event_id
from ingest.silver import _enrich
from ingest.stream_capture import validate_captured_offsets
from ingest.stream_controller import run_interval_producer
from ingest.stream_manifest import read_producer_manifest
from ingest.stream_wire import _EVENT_TYPES, parse_kafka_record
from test_stream_producer import StrictJVM, GEN, TOPIC

SOURCE = 'a' * 64
# production identity와 독립적으로 계산한 SHA-256 고정 기대값이다.
IDS = ('b275cc3e1fd59369adf26b216d0196140480d9a5c0ec5b25151a8c1bef346cf7',
       '67a259725e511dbbd2ae2de7a4c4244448ebcc88b38e8bb88669eb1e07b25f03',
       '619ebc53dd3bede34d0b1580fe77456b39d059e459d5d45a1a1e7bf1d0bab64e')
SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
DTO_KEYS = {'event_id', 'session_key', 'original_event_ts', 'original_us',
            'event_type', 'category_id', 'price'}


def api():
    from ingest.stream_bronze import iter_bronze_replay_rows
    return iter_bronze_replay_rows


def raw(number=1, **changes):
    row = dict(event_time=f'1970-01-01 00:00:0{number - 1} UTC', event_type='view',
               product_id=' 007 ', category_id=' 001 ', category_code='', brand='',
               price='0001.20', user_id=' 사용자 ', user_session=' 세션 ',
               source_file_id=SOURCE, source_record_no=number,
               source_event_id=IDS[number - 1], event_date=date(1970, 1, 1))
    row.update(changes)
    return row


class Tracked:
    def __init__(self, rows):
        self.rows, self.pulled = iter(rows), 0

    def __iter__(self):
        return self

    def __next__(self):
        value = next(self.rows)
        self.pulled += 1
        return value


def adapt(rows, **changes):
    options = dict(source_file_id=SOURCE, time_range_original_us=[0, 2_000_000])
    options.update(changes)
    return api()(rows, **options)


@pytest.fixture
def owned():
    assert Path(os.environ['TMPDIR']) == SCRATCH
    root = Path(tempfile.mkdtemp(prefix='s5-bronzedto-B-', dir=os.environ['TMPDIR']))
    print('OWNED_FIXTURE', root, 'actualFS=true nativeServices=false')
    # 실패 fixture도 보존하며 외부 디렉터리를 정리하지 않는다.
    return root


def test_two_raw_rows_real_controller_wire_sender_journal_capture(owned):
    originals = [raw(), raw(2, price='', category_id=' \t ', event_date='1970-01-01')]
    before = copy.deepcopy(originals)
    assert set(originals[0]) == set(_BRONZE_SCHEMA.names) and len(originals[0]) == 13
    assert [source_event_id(SOURCE, n) for n in (1, 2)] == list(IDS[:2])
    expected_keys = []
    for row in originals:
        enriched, reason = _enrich(row.copy(), date(1970, 1, 1), _EVENT_TYPES)
        assert reason is None
        expected_keys.append(enriched['session_key'])
    path = owned / 'producer_manifest.jsonl'
    manifest_rows = [['bronze_real', 'event_date=1970-01-01', 'Version_A',
                      'part-00000.parquet', 'b' * 64]]
    selected = [dict(source_event_id=IDS[0], original_us=0),
                dict(source_event_id=IDS[1], original_us=1_000_000)]
    header = dict(kind='header', version=1, run_generation=GEN, topic=TOPIC,
                  partition=0, start_offset=41, mode='interval', T0_us=10_000_001,
                  t0_us=0, num=3, den=1, fault_config={}, source_range=dict(
                      source_file_id=SOURCE, bronze_run_id='synthetic-bronze',
                      dataset='bronze_real', partitions=[dict(
                          partition='event_date=1970-01-01', version='Version_A', rows=2)],
                      input_fingerprint='627be2c6dab04341f76792cf90251ae19d4ca7a4ffa2d685c8e051ac2f3d5334',
                      time_range_original_us=[0, 2_000_000],
                      order='original_us,source_event_id', selected_count=2,
                      selected_ids_sha256='6517eba4ff555e928a971f6d9abe4465bff8979a053effacfb4793201cd6c9c9'))
    jvm, waits, captures = StrictJVM(), [], []
    jvm.expected_ack_timeout, jvm.expected_close_timeout = 37, 43
    source = Tracked(originals)
    dtos = adapt(source)
    assert source.pulled == 0

    def checked_rows():
        # metadata header가 영속화된 뒤 DTO를 한 행씩만 소비한다.
        assert path.read_bytes().startswith(b'{')
        for seq, dto in enumerate(dtos):
            assert source.pulled == seq + 1 and dto.keys() == DTO_KEYS
            assert dto == dict(event_id=IDS[seq], session_key=expected_keys[seq],
                               original_event_ts=originals[seq]['event_time'],
                               original_us=seq * 1_000_000, event_type='view',
                               category_id=' 001 ' if seq == 0 else None,
                               price='0001.20' if seq == 0 else '')
            yield dto

    def capture():
        assert jvm.trace[-1] == ('close',)
        summary = read_producer_manifest(str(path))
        assert summary['ack_offsets'] == [41, 42] and summary['end'] is None
        captures.append(True)
        return dict(end_offset_exclusive=43, captured_by='injected observation',
                    captured_at_us=20_000_007)

    result = run_interval_producer(
        jvm, manifest_path=str(path), header=header, manifest_rows=manifest_rows,
        selected_events=iter(selected), rows=checked_rows(), replay_batch_id='bronze-B',
        attempt_metadata=lambda seq: dict(event_id=IDS[seq], fault_kind='none'),
        wait_until_us=waits.append, clock_us=lambda: waits[-1] + 7,
        producer_options=dict(bootstrap_servers='127.0.0.1:19092', request_timeout_ms=17,
                              delivery_timeout_ms=29, ack_timeout_ms=37, close_timeout_ms=43),
        capture_end=capture)
    assert result['sender'] == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    assert waits == [10_000_001, 10_333_334] and captures == [True]
    for seq, record in enumerate(jvm.sent):
        assert bytes(record[2]) == expected_keys[seq].encode('utf-8')
        parsed = parse_kafka_record(topic=TOPIC, partition=0, offset=41 + seq,
                                    key=record[2], value=record[3], kafka_timestamp_ms=10_000,
                                    expected_generation=GEN)
        assert not parsed.bad
        assert parsed.payload['original_event_ts'] == originals[seq]['event_time']
        assert parsed.payload['price'] == ('0001.20' if seq == 0 else '')
        assert parsed.payload['category_id'] == (' 001 ' if seq == 0 else None)
        assert parsed.event_ts_us == waits[seq] and parsed.sent_at_us == waits[seq] + 7
    summary = read_producer_manifest(str(path))
    assert result['manifest'] == summary and summary['capture_complete']
    gate = validate_captured_offsets(start_offset=41, end_offset_exclusive=43,
                                    classified_offsets=iter((41, 42)),
                                    acknowledged_offsets=iter(summary['ack_offsets']))
    assert gate['acked_record_count'] == 2 and gate['stored_without_ack'] == 0
    assert originals == before and source.pulled == 2


def test_api_and_stop_without_consuming_next_row():
    params = inspect.signature(api()).parameters
    assert list(params) == ['rows', 'source_file_id', 'time_range_original_us']
    assert all(params[n].kind == inspect.Parameter.KEYWORD_ONLY
               and params[n].default is inspect.Parameter.empty for n in list(params)[1:])
    source = Tracked([raw(), raw(2)])
    result = adapt(source)
    assert iter(result) is result and source.pulled == 0
    assert next(result)['original_us'] == 0 and source.pulled == 1
    # 소비자가 중단하면 다음 원문은 읽히지 않는다.
    del result
    assert source.pulled == 1


@pytest.mark.parametrize('changes', [
    {'source_file_id': 'A' * 64}, {'source_file_id': 'a' * 63},
    {'time_range_original_us': [False, 1]}, {'time_range_original_us': [0, True]},
    {'time_range_original_us': [-1, 1]}, {'time_range_original_us': [0, 1 << 63]},
    {'time_range_original_us': [1, 1]}, {'time_range_original_us': [2, 1]},
    {'time_range_original_us': [0, 1.0]}, {'time_range_original_us': [0]},
])
def test_common_arguments_fail_at_call_before_row_consumption(changes):
    source = Tracked([raw()])
    with pytest.raises(ValueError):
        adapt(source, **changes)
    assert source.pulled == 0


@pytest.mark.parametrize('changes', [
    {'source_event_id': SOURCE + ':1'}, {'source_event_id': IDS[0].upper()},
    {'source_event_id': IDS[1]}, {'source_file_id': 'b' * 64},
    {'source_record_no': True}, {'source_record_no': 0},
    {'event_date': '1970-1-01'}, {'event_date': '1970-01-02'},
    {'event_date': datetime(1970, 1, 1)}, {'event_date': '1970-02-30'},
    {'event_time': '1970-01-01T00:00:00Z'}, {'event_time': '1970-02-30 00:00:00 UTC'},
    {'user_id': ' \t '}, {'user_session': ''}, {'product_id': ''},
    {'event_type': 'VIEW'}, {'price': None}, {'category_id': None},
])
def test_invalid_raw_row_failclosed_without_yield_or_next_pull(changes):
    rows = [raw(**changes), raw(2)]
    before = copy.deepcopy(rows)
    source = Tracked(rows)
    result = adapt(source)
    with pytest.raises(ValueError):
        next(result)
    assert source.pulled == 1 and rows == before


@pytest.mark.parametrize('field', _BRONZE_SCHEMA.names)
def test_missing_bronze_column_is_not_invented(field):
    row = raw()
    del row[field]
    source = Tracked([row, raw(2)])
    with pytest.raises(ValueError):
        next(adapt(source))
    assert source.pulled == 1 and field not in row


@pytest.mark.parametrize('kind', ['end', 'before_start', 'reverse', 'duplicate', 'same_time_reverse'])
def test_range_order_unique_id_stop_at_offending_row(kind):
    first, second = raw(), raw(2)
    bounds = [0, 2_000_000]
    if kind == 'end': bounds = [0, 1_000_000]
    elif kind == 'before_start': bounds = [1, 2_000_000]
    elif kind == 'reverse': first, second = second, first
    elif kind == 'duplicate': second = raw(event_time='1970-01-01 00:00:01 UTC')
    elif kind == 'same_time_reverse': second['event_time'] = first['event_time']
    rows = [first, second, raw(3)]
    before = copy.deepcopy(rows)
    source = Tracked(rows)
    result = adapt(source, time_range_original_us=bounds)
    if kind != 'before_start':
        assert next(result)['event_id'] == first['source_event_id']
    with pytest.raises(ValueError):
        next(result)
    assert source.pulled == (1 if kind == 'before_start' else 2)
    assert rows == before


def test_equal_time_ascending_ids_and_exact_integer_calendar_conversion():
    low = raw(2, event_time='1970-01-01 00:00:00 UTC')
    result = adapt(iter((low, raw())), time_range_original_us=[0, 1])
    assert [r['event_id'] for r in result] == [IDS[1], IDS[0]]
    # 큰 epoch의 정수 정확성과 UTC 구간 시작 포함/끝 제외를 확인한다.
    row = raw(event_time='9999-12-31 23:59:59 UTC', event_date=date(9999, 12, 31))
    result = adapt(iter((row,)), time_range_original_us=[253402300799000000, 253402300799000001])
    assert next(result)['original_us'] == 253402300799000000
    with pytest.raises(StopIteration):
        next(result)

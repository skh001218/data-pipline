"""Owned metadata fixtures only: real JSONL/fsync, no native service or source lake."""
import copy
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import stat
import tempfile

import pytest

from ingest.fault_identity import input_fingerprint
from ingest.identity import source_event_id
from ingest.stream_capture import validate_captured_offsets
from ingest.stream_producer import send_prepared_replay
from ingest.stream_replay import replay_event_us
from ingest.stream_schedule import iter_interval_replay
from ingest.stream_wire import parse_kafka_record
from test_stream_producer import StrictJVM

GEN = "Replay_5-A"
TOPIC = "shop.events.replay." + GEN
SOURCE = "a" * 64
IDS = [source_event_id(SOURCE, i) for i in (1, 2)]
SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
REJECT = (ValueError, TypeError, OSError, RuntimeError)


def api():
    from ingest.stream_manifest import create_producer_manifest, read_producer_manifest
    return create_producer_manifest, read_producer_manifest


@pytest.fixture
def owned(request):
    # Explicit dir only; never pytest tmp_path or cleanup. Preserve failed artifacts.
    configured = Path(os.environ['TMPDIR'])
    assert configured.is_absolute() and configured.resolve().is_relative_to(SCRATCH.resolve())
    root = Path(tempfile.mkdtemp(prefix='s5-manifest-B-' + request.node.name[:48] + '-',
                                 dir=str(configured)))
    print('OWNED_FIXTURE', str(root), 'physicalFS=true nativeServices=false')
    return root


def fixture_data():
    rows = [['bronze_real', 'event_date=1970-01-01', 'Version_A',
             'part-00000.parquet', 'b' * 64]]
    selected = [dict(source_event_id=IDS[0], original_us=0),
                dict(source_event_id=IDS[1], original_us=1_000_000)]
    header = dict(kind='header', version=1, run_generation=GEN, topic=TOPIC,
                  partition=0, start_offset=41, mode='interval', T0_us=10_000_000,
                  t0_us=0, num=2, den=1, fault_config={}, source_range=dict(
                      source_file_id=SOURCE, bronze_run_id='stage1-oct-full-001',
                      dataset='bronze_real', partitions=[dict(
                          partition='event_date=1970-01-01', version='Version_A', rows=2)],
                      input_fingerprint=input_fingerprint(rows),
                      time_range_original_us=[0, 2_000_000],
                      order='original_us,source_event_id', selected_count=2,
                      selected_ids_sha256=hashlib.sha256(
                          '\n'.join(sorted(IDS)).encode('utf8')).hexdigest()))
    return header, rows, selected


class Once:
    def __init__(self, values):
        self.values, self.iterations, self.consumed = values, 0, 0

    def __iter__(self):
        self.iterations += 1
        assert self.iterations == 1, 'metadata iterable consumed more than once'
        for value in self.values:
            self.consumed += 1
            yield value


def create(path, *, header=None, rows=None, selected=None, metadata=None):
    h, r, s = fixture_data()
    return api()[0](str(path), header=h if header is None else header,
                    manifest_rows=r if rows is None else rows,
                    selected_events=s if selected is None else selected,
                    attempt_metadata=(lambda seq: dict(event_id=IDS[seq], fault_kind='none'))
                    if metadata is None else metadata)


def physical_rows(path):
    raw = path.read_bytes()
    assert raw.endswith(b'\n')
    return [json.loads(line) for line in raw.splitlines()]


def sender(jvm, records, callback):
    jvm.expected_ack_timeout = 37
    jvm.expected_close_timeout = 43
    return send_prepared_replay(jvm, bootstrap_servers='127.0.0.1:19092',
                               run_generation=GEN, start_offset=41, records=records,
                               on_event=callback, request_timeout_ms=17,
                               delivery_timeout_ms=29, ack_timeout_ms=37,
                               close_timeout_ms=43)


def two_records(pulled):
    for seq in range(2):
        pulled.append(seq)
        yield b'key', b'raw'


def end(writer, **changes):
    arguments = dict(end_offset_exclusive=43, captured_by=' caller Admin snapshot ',
                     captured_at_us=20_000_000, producer_stopped=True)
    arguments.update(changes)
    writer.record_end(**arguments)


def test_manifest_entrypoint():
    assert importlib.util.find_spec('ingest.stream_manifest') is not None, 'durable producer manifest missing'
    make, read = api()
    assert list(inspect.signature(make).parameters) == [
        'path', 'header', 'manifest_rows', 'selected_events', 'attempt_metadata']
    assert list(inspect.signature(read).parameters) == ['path']
    for name, parameter in inspect.signature(make).parameters.items():
        assert parameter.default is inspect.Parameter.empty
        if name != 'path':
            assert parameter.kind is inspect.Parameter.KEYWORD_ONLY


def test_valid_fixture_new_file_before_implementation_red(owned):
    path = owned / 'producer_manifest.jsonl'
    writer = create(path)
    writer.close()
    result = api()[1](str(path))
    assert result['header'] == fixture_data()[0]
    assert result['attempts'] == result['acks'] == result['errors'] == result['unacked'] == 0
    assert result['end'] is None and result['capture_complete'] is False


def test_two_event_real_schedule_wire_sender_parser_capture_and_fsync(owned, monkeypatch):
    path = owned / 'producer_manifest.jsonl'
    h, rows, selected = fixture_data()
    original = copy.deepcopy(h)
    synced, callback_calls, metadata_calls = [], [], []
    actual_fsync = os.fsync

    def fsync(fd):
        mode = os.fstat(fd).st_mode
        if stat.S_ISREG(mode):
            # A visible complete JSON line proves flush precedes actual fsync.
            synced.append(('file', [r['kind'] for r in physical_rows(path)]))
        else:
            assert stat.S_ISDIR(mode)
            synced.append(('dir', None))
        return actual_fsync(fd)

    monkeypatch.setattr(os, 'fsync', fsync)

    def metadata(seq):
        metadata_calls.append(seq)
        return dict(event_id=IDS[seq], fault_kind='none')

    selected_once, rows_once = Once(selected), Once(rows)
    writer = create(path, header=h, rows=rows_once, selected=selected_once, metadata=metadata)
    assert synced == [('file', ['header']), ('dir', None)]
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert selected_once.iterations == rows_once.iterations == 1
    assert selected_once.consumed == 2 and rows_once.consumed == 1
    h['source_range']['partitions'][0]['version'] = 'caller-mutated'
    assert physical_rows(path)[0] == original
    pulled, waits, clocks = [], [], []

    def source_rows():
        for seq in range(2):
            pulled.append(seq)
            yield dict(event_id=IDS[seq], session_key=' 사용자|세션 ',
                       original_event_ts=f'1970-01-01 00:00:0{seq} UTC',
                       original_us=seq * 1_000_000, event_type='view',
                       category_id=' 001 ', price=' +001.2300 ')

    def wait(deadline):
        waits.append(deadline)

    def clock():
        clocks.append(waits[-1] + 7)
        return clocks[-1]

    records = iter_interval_replay(source_rows(), run_generation=GEN,
                                  T0_us=original['T0_us'], t0_us=0, num=2, den=1,
                                  replay_batch_id='batch_Original',
                                  wait_until_us=wait, clock_us=clock)
    jvm = StrictJVM()

    def callback(event):
        before = len(synced)
        writer.on_event(event)
        assert len(synced) == before + 1
        assert synced[-1][0] == 'file'
        assert physical_rows(path)[-1]['kind'] == event['kind']
        callback_calls.append(event.copy())

    result = sender(jvm, records, callback)
    assert result == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    assert pulled == metadata_calls == [0, 1]
    assert waits == [replay_event_us(T0_us=10_000_000, t0_us=0,
                                   original_us=i * 1_000_000, num=2, den=1) for i in range(2)]
    classified = []
    for seq, record in enumerate(jvm.sent):
        decoded = parse_kafka_record(topic=TOPIC, partition=0, offset=41 + seq,
                                     key=record[2], value=record[3],
                                     kafka_timestamp_ms=10_000, expected_generation=GEN)
        assert not decoded.bad
        assert decoded.payload['event_id'] == IDS[seq]
        assert decoded.payload['price'] == ' +001.2300 '
        assert decoded.event_ts_us == waits[seq] and decoded.sent_at_us == clocks[seq]
        classified.append(decoded.offset)
    end(writer)
    assert synced[-1] == ('file', ['header', 'attempt', 'ack', 'attempt', 'ack', 'end'])
    writer.close()
    summary = api()[1](str(path))
    assert summary['header'] == original
    assert {k: summary[k] for k in ('attempts', 'acks', 'errors', 'unacked')} == dict(
        attempts=2, acks=2, errors=0, unacked=0)
    assert summary['ack_offsets'] == [41, 42] and summary['capture_complete'] is True
    assert summary['end']['captured_by'] == ' caller Admin snapshot '
    assert not {'PASS', 'pass', 'cause', 'recovery_status'} & summary.keys()
    gate = validate_captured_offsets(start_offset=41, end_offset_exclusive=43,
                                    classified_offsets=iter(classified),
                                    acknowledged_offsets=iter(summary['ack_offsets']))
    assert gate['acked_record_count'] == 2 and gate['stored_without_ack'] == 0


@pytest.mark.parametrize('fail_at', ['send', 'get'])
def test_sdk_error_and_close_error_keep_original_unacked_and_end(owned, fail_at):
    path = owned / 'producer_manifest.jsonl'
    primary, cleanup = TimeoutError('original SDK failure'), OSError('close failure')
    jvm = StrictJVM(failure=primary, close_failure=cleanup, fail_at=fail_at)
    writer, pulled = create(path), []
    with pytest.raises(TimeoutError) as caught:
        sender(jvm, two_records(pulled), writer.on_event)
    assert caught.value is primary
    assert pulled == [0] and len(jvm.sent) == 1
    records = physical_rows(path)
    assert [r['kind'] for r in records] == ['header', 'attempt', 'error', 'error']
    assert records[-2] == dict(kind='error', seq=0, error_type='TimeoutError', ack_state='unknown')
    assert records[-1] == dict(kind='error', seq=1, error_type='OSError', ack_state='unknown', phase='close')
    end(writer, end_offset_exclusive=42)
    writer.close()
    summary = api()[1](str(path))
    assert {k: summary[k] for k in ('attempts', 'acks', 'errors', 'unacked')} == dict(
        attempts=1, acks=0, errors=2, unacked=1)
    assert summary['ack_offsets'] == [] and summary['capture_complete'] is True
    assert summary['end']['end_offset_exclusive'] == 42


@pytest.mark.parametrize('failed_kind', ['attempt', 'ack'])
def test_event_fsync_failure_sticky_preserves_bytes_and_stops_sender(owned, monkeypatch, failed_kind):
    path = owned / 'producer_manifest.jsonl'
    writer, pulled = create(path), []
    failure = OSError('injected ' + failed_kind + ' fsync failure')
    jvm = StrictJVM(close_failure=RuntimeError('secondary close'))
    real_fsync = os.fsync

    def fsync(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode) and physical_rows(path)[-1]['kind'] == failed_kind:
            raise failure
        return real_fsync(fd)

    monkeypatch.setattr(os, 'fsync', fsync)
    with pytest.raises(OSError) as caught:
        sender(jvm, two_records(pulled), writer.on_event)
    assert caught.value is failure
    assert pulled == [0] and len(jvm.sent) == (0 if failed_kind == 'attempt' else 1)
    partial = path.read_bytes()
    assert physical_rows(path)[-1]['kind'] == failed_kind
    with pytest.raises(REJECT):
        writer.on_event(dict(kind='attempt', seq=1))
    with pytest.raises(REJECT):
        end(writer)
    writer.close()
    assert path.read_bytes() == partial


@pytest.mark.parametrize('failure_index', [1, 2])
def test_header_file_or_directory_fsync_failure_keeps_partial_and_original(owned, monkeypatch, failure_index):
    path = owned / 'producer_manifest.jsonl'
    real_fsync, calls = os.fsync, []
    failure = OSError('header fsync failure')

    def fsync(fd):
        calls.append(fd)
        if len(calls) == failure_index:
            raise failure
        return real_fsync(fd)

    monkeypatch.setattr(os, 'fsync', fsync)
    with pytest.raises(OSError) as caught:
        create(path)
    assert caught.value is failure and path.is_file()
    assert physical_rows(path) == [fixture_data()[0]]
    assert all(not _fd_open(fd) for fd in calls)


def _fd_open(fd):
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


@pytest.mark.parametrize('case', [
    't0_min', 'partition_number', 'missing_field', 'fingerprint', 'ids_digest',
    'source_hash_uppercase', 'empty_run', 'bool_offset', 'bool_speed', 'bool_version',
    'zero_count', 'too_many', 'date_missing', 'date_extra', 'date_duplicate',
    'bool_rows', 'empty_version', 'end_equal_start', 'bool_time', 'order',
    'manifest_version', 'manifest_path', 'manifest_hash', 'selected_unsorted',
    'selected_duplicate', 'selected_outside', 'selected_empty', 'selected_count',
    'selected_colon_id', 'selected_uppercase_id', 'fault_seed_bool', 'fault_float',
])
def test_invalid_metadata_rejected_before_file_creation(owned, monkeypatch, case):
    h, rows, selected = fixture_data()
    source = h['source_range']
    if case == 't0_min': h['t0_us'] = 1
    elif case == 'partition_number': h['partition'] = 1
    elif case == 'missing_field': del h['fault_config']
    elif case == 'fingerprint': source['input_fingerprint'] = 'c' * 64
    elif case == 'ids_digest': source['selected_ids_sha256'] = 'c' * 64
    elif case == 'source_hash_uppercase': source['source_file_id'] = SOURCE.upper()
    elif case == 'empty_run': source['bronze_run_id'] = ''
    elif case == 'bool_offset': h['start_offset'] = True
    elif case == 'bool_speed': h['num'] = True
    elif case == 'bool_version': h['version'] = True
    elif case == 'zero_count': source['selected_count'] = 0
    elif case == 'too_many': source['selected_count'] = 3
    elif case == 'date_missing': source['partitions'] = []
    elif case == 'date_extra': source['partitions'].append(dict(partition='event_date=1970-01-02', version='v2', rows=0))
    elif case == 'date_duplicate': source['partitions'] *= 2
    elif case == 'bool_rows': source['partitions'][0]['rows'] = True
    elif case == 'empty_version': source['partitions'][0]['version'] = ''
    elif case == 'end_equal_start': source['time_range_original_us'] = [0, 0]
    elif case == 'bool_time': source['time_range_original_us'][0] = False
    elif case == 'order': source['order'] = 'source_event_id,original_us'
    elif case == 'manifest_version': rows[0][2] = 'other'
    elif case == 'manifest_path': rows[0][3] = '../outside.parquet'
    elif case == 'manifest_hash': rows[0][4] = 'B' * 64
    elif case == 'selected_unsorted': selected.reverse()
    elif case == 'selected_duplicate': selected[1]['source_event_id'] = IDS[0]
    elif case == 'selected_outside': selected[1]['original_us'] = 2_000_000
    elif case == 'selected_empty': selected = []
    elif case == 'selected_count': selected.pop()
    elif case == 'selected_colon_id': selected[0]['source_event_id'] = SOURCE + ':1'
    elif case == 'selected_uppercase_id': selected[0]['source_event_id'] = IDS[0].upper()
    elif case == 'fault_seed_bool': h['fault_config'] = dict(seed=True, ratios={})
    elif case == 'fault_float': h['fault_config'] = dict(seed=1, ratios={'delay': 0.5})
    path, creates = owned / 'producer_manifest.jsonl', []
    actual_open = os.open

    def tracked_open(name, flags, *args, **kwargs):
        if flags & os.O_CREAT:
            creates.append(str(name))
        return actual_open(name, flags, *args, **kwargs)

    monkeypatch.setattr(os, 'open', tracked_open)
    with pytest.raises(REJECT):
        create(path, header=h, rows=rows, selected=Once(selected))
    assert creates == [] and list(owned.iterdir()) == []


@pytest.mark.parametrize('extra_us', [0, 1])
def test_exact_utc_end_exclusive_date_coverage(owned, extra_us):
    h, rows, selected = fixture_data()
    h['source_range']['time_range_original_us'] = [0, 86_400_000_000 + extra_us]
    if extra_us:
        h['source_range']['partitions'].append(dict(
            partition='event_date=1970-01-02', version='V2', rows=0))
        rows.append(['bronze_real', 'event_date=1970-01-02', 'V2',
                     'part-00000.parquet', 'c' * 64])
        h['source_range']['input_fingerprint'] = input_fingerprint(rows)
    path = owned / 'producer_manifest.jsonl'
    writer = create(path, header=h, rows=rows, selected=selected)
    writer.close()
    assert api()[1](str(path))['header'] == h


def test_selected_equal_times_sorted_by_id_and_fault_values_preserved(owned):
    h, rows, selected = fixture_data()
    selected = sorted([dict(e, original_us=0) for e in selected], key=lambda e: e['source_event_id'])
    h['fault_config'] = dict(seed=-7, ratios={'delay': {'num': 1, 'den': 3}, 'literal': ' 001/003 '})
    path = owned / 'producer_manifest.jsonl'
    called = []

    def metadata(seq):
        called.append(seq)
        return dict(event_id=IDS[0], fault_kind='resend')

    writer = create(path, header=h, rows=rows, selected=Once(selected), metadata=metadata)
    writer.on_event(dict(kind='attempt', seq=0))
    end(writer, end_offset_exclusive=41)
    writer.close()
    result = api()[1](str(path))
    assert result['header'] == h and called == [0]
    assert result['unacked'] == 1 and result['capture_complete'] is True
    assert physical_rows(path)[1]['event_id'] == IDS[0]


@pytest.mark.parametrize('case', ['foreign_id', 'colon_id', 'null_none', 'fault_without_config', 'unknown_fault', 'missing_fault', 'raises'])
def test_invalid_callback_metadata_is_sticky_and_preserves_original(owned, case):
    values = dict(event_id=IDS[0], fault_kind='none')
    if case == 'foreign_id': values['event_id'] = source_event_id(SOURCE, 3)
    elif case == 'colon_id': values['event_id'] = SOURCE + ':1'
    elif case == 'null_none': values['event_id'] = None
    elif case == 'fault_without_config': values['fault_kind'] = 'delay'
    elif case == 'unknown_fault': values['fault_kind'] = 'retry'
    elif case == 'missing_fault': del values['fault_kind']
    calls, failure = [], RuntimeError('original metadata callback')

    def metadata(seq):
        calls.append(seq)
        if case == 'raises': raise failure
        return values

    path = owned / 'producer_manifest.jsonl'
    writer = create(path, metadata=metadata)
    original = path.read_bytes()
    with pytest.raises(REJECT) as caught:
        writer.on_event(dict(kind='attempt', seq=0))
    if case == 'raises': assert caught.value is failure
    with pytest.raises(REJECT): writer.on_event(dict(kind='attempt', seq=0))
    with pytest.raises(REJECT): end(writer)
    writer.close()
    assert calls == [0] and path.read_bytes() == original


def test_explicit_malformed_null_id_is_preserved(owned):
    h, rows, selected = fixture_data()
    h['fault_config'] = dict(seed=9, ratios={'malformed': {'num': 1, 'den': 4}})
    path = owned / 'producer_manifest.jsonl'
    writer = create(path, header=h, rows=rows, selected=selected,
                    metadata=lambda seq: dict(event_id=None, fault_kind='malformed'))
    writer.on_event(dict(kind='attempt', seq=0))
    writer.on_event(dict(kind='error', seq=0, error_type='CallerError', ack_state='unknown', phase=' get '))
    end(writer, end_offset_exclusive=41)
    writer.close()
    assert physical_rows(path)[1] == dict(kind='attempt', seq=0, event_id=None, fault_kind='malformed')
    assert physical_rows(path)[2]['phase'] == ' get '
    assert api()[1](str(path))['unacked'] == 1


@pytest.mark.parametrize('case', ['ack_without_attempt', 'bad_seq', 'pending_attempt', 'ack_topic', 'ack_partition', 'ack_offset', 'after_error'])
def test_protocol_error_sticky_no_extra_bytes(owned, case):
    path = owned / 'producer_manifest.jsonl'
    writer = create(path)
    if case in ('pending_attempt', 'ack_topic', 'ack_partition', 'ack_offset', 'after_error'):
        writer.on_event(dict(kind='attempt', seq=0))
    if case == 'after_error':
        writer.on_event(dict(kind='error', seq=0, error_type='Error', ack_state='unknown'))
    invalid = dict(kind='attempt', seq=1)
    if case == 'bad_seq': invalid['seq'] = 2
    elif case.startswith('ack_'):
        invalid = dict(kind='ack', seq=0, topic=TOPIC, partition=0, offset=41)
        if case == 'ack_topic': invalid['topic'] = 'foreign'
        elif case == 'ack_partition': invalid['partition'] = True
        elif case == 'ack_offset': invalid['offset'] = 42
    original = path.read_bytes()
    with pytest.raises(REJECT): writer.on_event(invalid)
    with pytest.raises(REJECT): writer.on_event(dict(kind='attempt', seq=0))
    writer.close()
    assert path.read_bytes() == original


@pytest.mark.parametrize('case', ['existing', 'parent_symlink', 'leaf_symlink', 'dotdot', 'missing_parent', 'relative', 'directory'])
def test_writer_and_reader_path_safety_preserve_owned_targets(owned, case):
    path = owned / 'producer_manifest.jsonl'
    target = owned / 'target'
    target.write_bytes(b'owned target remains unchanged\n')
    if case == 'existing': path.write_bytes(b'original bytes\n')
    elif case == 'parent_symlink':
        actual = owned / 'actual'
        actual.mkdir()
        (owned / 'link').symlink_to(actual, target_is_directory=True)
        path = owned / 'link' / 'producer_manifest.jsonl'
    elif case == 'leaf_symlink': path.symlink_to(target)
    elif case == 'dotdot':
        (owned / 'child').mkdir()
        path = str(owned / 'child') + '/../producer_manifest.jsonl'
    elif case == 'missing_parent': path = owned / 'missing' / 'producer_manifest.jsonl'
    elif case == 'relative': path = 'producer_manifest.jsonl'
    elif case == 'directory': path.mkdir()
    before = {str(p): p.read_bytes() for p in (target, Path(path)) if p.is_file()}
    with pytest.raises(REJECT): create(path)
    with pytest.raises(REJECT): api()[1](str(path))
    assert target.read_bytes() == b'owned target remains unchanged\n'
    for name, raw in before.items(): assert Path(name).read_bytes() == raw
    if case == 'parent_symlink': assert list(actual.iterdir()) == []
    if case == 'missing_parent': assert not (owned / 'missing').exists()


@pytest.mark.parametrize('changes', [dict(producer_stopped=False), dict(producer_stopped=1),
    dict(captured_by=''), dict(captured_at_us=True), dict(end_offset_exclusive=40)])
def test_end_requires_explicit_valid_shutdown_observation(owned, changes):
    path = owned / 'producer_manifest.jsonl'
    writer = create(path)
    original = path.read_bytes()
    with pytest.raises(REJECT): end(writer, **changes)
    writer.close()
    assert path.read_bytes() == original


def test_end_covers_acks_and_rejects_any_further_record(owned):
    path = owned / 'producer_manifest.jsonl'
    writer = create(path)
    writer.on_event(dict(kind='attempt', seq=0))
    writer.on_event(dict(kind='ack', seq=0, topic=TOPIC, partition=0, offset=41))
    end(writer, end_offset_exclusive=42)
    original = path.read_bytes()
    with pytest.raises(REJECT): end(writer, end_offset_exclusive=42)
    with pytest.raises(REJECT): writer.on_event(dict(kind='attempt', seq=1))
    writer.close()
    assert path.read_bytes() == original


def test_end_cannot_exclude_recorded_ack(owned):
    path = owned / 'producer_manifest.jsonl'
    writer = create(path)
    writer.on_event(dict(kind='attempt', seq=0))
    writer.on_event(dict(kind='ack', seq=0, topic=TOPIC, partition=0, offset=41))
    original = path.read_bytes()
    with pytest.raises(REJECT): end(writer, end_offset_exclusive=41)
    writer.close()
    assert path.read_bytes() == original


@pytest.mark.parametrize('case', ['partial_tail', 'bad_json', 'unknown', 'duplicate_header',
    'invalid_header', 'bad_seq', 'ack_without_attempt', 'bad_ack', 'duplicate_end', 'after_end', 'duplicate_key', 'empty'])
def test_reader_rejects_invalid_physical_jsonl_without_modification(owned, case):
    header = fixture_data()[0]
    attempt = dict(kind='attempt', seq=0, event_id=IDS[0], fault_kind='none')
    ack = dict(kind='ack', seq=0, topic=TOPIC, partition=0, offset=41)
    finish = dict(kind='end', end_offset_exclusive=42, captured_by='caller',
                  captured_at_us=20_000_000, producer_stopped=True)
    records = [header]
    tail = b''
    if case == 'partial_tail': tail = b'{"kind":"attempt"'
    elif case == 'bad_json': tail = b'{broken}\n'
    elif case == 'unknown': records.append(dict(kind='surprise'))
    elif case == 'duplicate_header': records.append(header)
    elif case == 'invalid_header': header['t0_us'] = 2_000_000
    elif case == 'bad_seq': records.append(dict(attempt, seq=1))
    elif case == 'ack_without_attempt': records.append(ack)
    elif case == 'bad_ack': records.extend([attempt, dict(ack, offset=42)])
    elif case == 'duplicate_end': records.extend([finish, finish])
    elif case == 'after_end': records.extend([finish, attempt])
    elif case == 'duplicate_key': tail = b'{"kind":"attempt","kind":"attempt","seq":0}\n'
    elif case == 'empty': records = []
    raw = b''.join((json.dumps(record) + '\n').encode('utf8') for record in records) + tail
    path = owned / 'producer_manifest.jsonl'
    with path.open('xb') as stream: stream.write(raw)
    with pytest.raises(REJECT): api()[1](str(path))
    assert path.read_bytes() == raw


def test_valid_noend_keeps_pending_and_forbids_adoption(owned):
    path = owned / 'producer_manifest.jsonl'
    writer = create(path)
    writer.on_event(dict(kind='attempt', seq=0))
    writer.close()
    original = path.read_bytes()
    result = api()[1](str(path))
    assert result['capture_complete'] is False and result['end'] is None
    assert result['attempts'] == result['unacked'] == 1 and result['acks'] == 0
    with pytest.raises(FileExistsError): create(path)
    assert path.read_bytes() == original and len(physical_rows(path)) == 2

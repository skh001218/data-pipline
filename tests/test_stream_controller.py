"""Owned metadata FS and injected SDK/clock/Admin doubles; no native services."""
import inspect
import json
import os
from pathlib import Path
import stat
import tempfile

import pytest

from ingest.stream_capture import validate_captured_offsets
from ingest.stream_manifest import read_producer_manifest
from ingest.stream_wire import parse_kafka_record
from test_stream_manifest import fixture_data, IDS, physical_rows
from test_stream_producer import StrictJVM, TOPIC

SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')


def entrypoint():
    from ingest.stream_controller import run_interval_producer
    return run_interval_producer


@pytest.fixture
def owned(request):
    configured = Path(os.environ['TMPDIR'])
    assert configured == SCRATCH
    root = Path(tempfile.mkdtemp(prefix='s5-controller-B-', dir=str(configured)))
    request.node.user_properties.append(('preserved_fixture', str(root)))
    return root


class Case:
    def __init__(self, owned, **sdk):
        self.path = owned / 'producer_manifest.jsonl'
        self.header, self.manifest_rows, self.selected = fixture_data()
        self.jvm = StrictJVM(**sdk)
        self.jvm.expected_ack_timeout = 37
        self.jvm.expected_close_timeout = 43
        self.pulled, self.waits, self.clocks, self.metadata_calls = [], [], [], []
        self.captures = []

    def rows(self):
        # Check header persistence before the first lazy source row is consumed.
        assert physical_rows(self.path)[0] == self.header
        for seq in range(2):
            self.pulled.append(seq)
            yield dict(event_id=IDS[seq], session_key=' 사용자|세션 ',
                       original_event_ts=f'1970-01-01 00:00:0{seq} UTC',
                       original_us=seq * 1_000_000, event_type='view',
                       category_id=' 001 ', price=' +001.2300 ')

    def metadata(self, seq):
        self.metadata_calls.append(seq)
        return dict(event_id=IDS[seq], fault_kind='none')

    def wait(self, deadline):
        self.waits.append(deadline)

    def clock(self):
        value = self.waits[-1] + 7
        self.clocks.append(value)
        return value

    def capture(self):
        # Sender's successful return proves its owned producer.close returned.
        assert self.jvm.trace[-1] == ('close',)
        assert [r['kind'] for r in physical_rows(self.path)] == [
            'header', 'attempt', 'ack', 'attempt', 'ack']
        self.captures.append('injected Admin observation')
        self.jvm.trace.append(('capture',))
        return dict(end_offset_exclusive=43, captured_by='synthetic Admin double',
                    captured_at_us=20_000_000)

    def arguments(self):
        return dict(manifest_path=str(self.path), header=self.header,
                    manifest_rows=self.manifest_rows, selected_events=self.selected,
                    rows=self.rows(), replay_batch_id='batch_Original',
                    attempt_metadata=self.metadata, wait_until_us=self.wait,
                    clock_us=self.clock, producer_options=dict(
                        bootstrap_servers='127.0.0.1:19092', request_timeout_ms=17,
                        delivery_timeout_ms=29, ack_timeout_ms=37, close_timeout_ms=43),
                    capture_end=self.capture)

    def run(self, **changes):
        arguments = self.arguments()
        arguments.update(changes)
        return entrypoint()(self.jvm, **arguments)


def test_exact_required_api():
    parameters = inspect.signature(entrypoint()).parameters
    assert list(parameters) == ('jvm manifest_path header manifest_rows selected_events '
                                'rows replay_batch_id attempt_metadata wait_until_us '
                                'clock_us producer_options capture_end').split()
    assert all(p.default is inspect.Parameter.empty for p in parameters.values())
    assert all(p.kind == inspect.Parameter.KEYWORD_ONLY
               for name, p in parameters.items() if name != 'jvm')


def test_two_records_real_schedule_sender_journal_parser_capture(owned, monkeypatch):
    case = Case(owned)
    real_fsync, durable = os.fsync, []

    def fsync(fd):
        result = real_fsync(fd)
        if stat.S_ISREG(os.fstat(fd).st_mode):
            durable.append(physical_rows(case.path)[-1]['kind'])
        return result

    monkeypatch.setattr(os, 'fsync', fsync)
    result = case.run()
    assert result.keys() == {'sender', 'manifest'}
    assert result['sender'] == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    assert result['manifest'] == read_producer_manifest(str(case.path))
    summary = result['manifest']
    assert case.pulled == case.metadata_calls == [0, 1]
    assert case.waits == [10_000_000, 10_500_000]
    assert case.clocks == [10_000_007, 10_500_007]
    assert case.captures == ['injected Admin observation']
    assert durable == ['header', 'attempt', 'ack', 'attempt', 'ack', 'end']
    assert summary['attempts'] == summary['acks'] == 2
    assert summary['errors'] == summary['unacked'] == 0
    assert summary['ack_offsets'] == [41, 42]
    assert summary['capture_complete'] is True
    assert summary['end'] == dict(kind='end', end_offset_exclusive=43,
                                   captured_by='synthetic Admin double',
                                   captured_at_us=20_000_000, producer_stopped=True)
    offsets = []
    for seq, record in enumerate(case.jvm.sent):
        parsed = parse_kafka_record(topic=TOPIC, partition=0, offset=41 + seq,
                                    key=record[2], value=record[3],
                                    kafka_timestamp_ms=10_000,
                                    expected_generation=case.header['run_generation'])
        assert not parsed.bad
        assert parsed.payload['event_id'] == IDS[seq]
        assert len(IDS[seq]) == 64 and ':' not in IDS[seq]
        assert parsed.payload['replay_batch_id'] == 'batch_Original'
        assert parsed.payload['price'] == ' +001.2300 '
        assert parsed.event_ts_us == case.waits[seq]
        assert parsed.sent_at_us == case.clocks[seq]
        offsets.append(parsed.offset)
    gate = validate_captured_offsets(start_offset=41, end_offset_exclusive=43,
                                    classified_offsets=iter(offsets),
                                    acknowledged_offsets=iter(summary['ack_offsets']))
    assert gate['acked_record_count'] == 2 and gate['stored_without_ack'] == 0


@pytest.mark.parametrize('fail_at', ['send', 'get', 'close', 'get_and_close'])
def test_sdk_failure_original_no_capture_no_end_no_retry(owned, fail_at):
    primary = TimeoutError('original SDK failure')
    cleanup = OSError('secondary close failure')
    options = dict(close_failure=primary) if fail_at == 'close' else dict(
        failure=primary, fail_at='get' if fail_at == 'get_and_close' else fail_at,
        close_failure=cleanup if fail_at == 'get_and_close' else None)
    case = Case(owned, **options)
    with pytest.raises(TimeoutError) as caught:
        case.run()
    assert caught.value is primary
    assert case.captures == []
    assert case.pulled == ([0, 1] if fail_at == 'close' else [0])
    assert len(case.jvm.sent) == (2 if fail_at == 'close' else 1)
    assert [t[0] for t in case.jvm.trace].count('close') == 1
    summary = read_producer_manifest(str(case.path))
    assert summary['end'] is None and summary['capture_complete'] is False
    assert summary['errors'] == (2 if fail_at == 'get_and_close' else 1)
    assert summary['unacked'] == (0 if fail_at == 'close' else 1)
    assert summary['ack_offsets'] == ([41, 42] if fail_at == 'close' else [])
    assert all(r.get('ack_state') == 'unknown' for r in physical_rows(case.path)
               if r['kind'] == 'error')


@pytest.mark.parametrize('kind', ['attempt', 'ack'])
def test_fsync_failure_original_stops_before_next_row(owned, monkeypatch, kind):
    case = Case(owned, close_failure=RuntimeError('secondary SDK close'))
    failure = OSError('injected ' + kind + ' fsync failure')
    real_fsync, failed_bytes = os.fsync, []

    def fsync(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode) and physical_rows(case.path)[-1]['kind'] == kind:
            failed_bytes.append(case.path.read_bytes())
            raise failure
        return real_fsync(fd)

    monkeypatch.setattr(os, 'fsync', fsync)
    with pytest.raises(OSError) as caught:
        case.run()
    assert caught.value is failure
    assert case.pulled == [0] and case.metadata_calls == [0]
    assert len(case.jvm.sent) == (0 if kind == 'attempt' else 1)
    assert case.captures == []
    assert case.path.read_bytes() == failed_bytes[0]
    assert physical_rows(case.path)[-1]['kind'] == kind
    assert not any(r['kind'] == 'end' for r in physical_rows(case.path))


@pytest.mark.parametrize('observation', ['raises', 'not_dict', 'extra', 'missing', 'invalid'])
def test_capture_failure_no_end_preserves_bytes_and_never_retries(owned, observation):
    case = Case(owned)
    original, calls = [], []
    failure = RuntimeError('original observation failure')

    def capture():
        calls.append(1)
        assert case.jvm.trace[-1] == ('close',)
        original.append(case.path.read_bytes())
        if observation == 'raises':
            raise failure
        value = dict(end_offset_exclusive=43, captured_by='synthetic Admin double',
                     captured_at_us=20_000_000)
        if observation == 'not_dict': return list(value.values())
        if observation == 'extra': value['producer_stopped'] = True
        if observation == 'missing': del value['captured_at_us']
        if observation == 'invalid': value['end_offset_exclusive'] = 41
        return value

    with pytest.raises((ValueError, TypeError, RuntimeError)) as caught:
        case.run(capture_end=capture)
    if observation == 'raises': assert caught.value is failure
    assert calls == [1] and len(case.jvm.sent) == 2 and case.pulled == [0, 1]
    assert case.path.read_bytes() == original[0]
    assert read_producer_manifest(str(case.path))['end'] is None


def test_existing_file_collision_preserves_original_before_sdk_or_rows(owned):
    case = Case(owned)
    original = b'owned original bytes\n'
    case.path.write_bytes(original)
    with pytest.raises(FileExistsError):
        case.run()
    assert case.jvm.trace == case.pulled == case.metadata_calls == case.captures == []
    assert case.path.read_bytes() == original


@pytest.mark.parametrize('invalid', ['mode', 'faults', 'missing_option', 'unknown_option',
                                     'options_type', 'capture', 'wait', 'clock', 'batch'])
def test_common_configuration_rejected_before_file_sdk_or_rows(owned, invalid):
    case = Case(owned)
    arguments = case.arguments()
    if invalid == 'mode': case.header['mode'] = 'other'
    elif invalid == 'faults': case.header['fault_config'] = dict(seed=1, ratios={})
    elif invalid == 'missing_option': del arguments['producer_options']['ack_timeout_ms']
    elif invalid == 'unknown_option': arguments['producer_options']['unknown'] = 1
    elif invalid == 'options_type': arguments['producer_options'] = []
    elif invalid == 'capture': arguments['capture_end'] = None
    elif invalid == 'wait': arguments['wait_until_us'] = None
    elif invalid == 'clock': arguments['clock_us'] = None
    elif invalid == 'batch': arguments['replay_batch_id'] = ''
    with pytest.raises((ValueError, TypeError)):
        entrypoint()(case.jvm, **arguments)
    assert not case.path.exists()
    assert case.jvm.trace == case.pulled == case.metadata_calls == case.captures == []


def test_selected_iterator_header_mutation_keeps_entry_snapshot(owned):
    case = Case(owned)
    snapshot, _, _ = fixture_data()
    mutations = []

    def selected_events():
        case.header.update(run_generation='Mutated_generation',
                           topic='shop.events.replay.Mutated_generation',
                           start_offset=141, T0_us=99_000_000)
        mutations.append('caller header changed during metadata consumption')
        yield from case.selected

    def rows():
        assert physical_rows(case.path)[0] == snapshot
        for seq in range(2):
            case.pulled.append(seq)
            yield dict(event_id=IDS[seq], session_key=' 사용자|세션 ',
                       original_event_ts=f'1970-01-01 00:00:0{seq} UTC',
                       original_us=seq * 1_000_000, event_type='view',
                       category_id=' 001 ', price=' +001.2300 ')

    result = case.run(selected_events=selected_events(), rows=rows())
    assert mutations == ['caller header changed during metadata consumption']
    assert case.header['run_generation'] == 'Mutated_generation'
    assert case.header['topic'] == 'shop.events.replay.Mutated_generation'
    assert case.header['start_offset'] == 141 and case.header['T0_us'] == 99_000_000
    assert result['sender'] == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    summary = read_producer_manifest(str(case.path))
    assert result['manifest'] == summary and summary['header'] == snapshot
    assert summary['ack_offsets'] == [41, 42]
    assert summary['end']['end_offset_exclusive'] == 43
    assert case.pulled == case.metadata_calls == [0, 1]
    assert case.waits == [10_000_000, 10_500_000]
    assert case.captures == ['injected Admin observation']
    for seq, record in enumerate(case.jvm.sent):
        assert record[0] == snapshot['topic'] and record[1] == 0
        parsed = parse_kafka_record(topic=record[0], partition=record[1], offset=41 + seq,
                                    key=record[2], value=record[3],
                                    kafka_timestamp_ms=10_000,
                                    expected_generation=snapshot['run_generation'])
        assert not parsed.bad
        assert parsed.payload['run_generation'] == snapshot['run_generation']
        assert parsed.event_ts_us == case.waits[seq]
        assert parsed.sent_at_us == case.clocks[seq]
    gate = validate_captured_offsets(start_offset=snapshot['start_offset'],
                                    end_offset_exclusive=summary['end']['end_offset_exclusive'],
                                    classified_offsets=iter((41, 42)),
                                    acknowledged_offsets=iter(summary['ack_offsets']))
    assert gate['acked_record_count'] == 2 and gate['stored_without_ack'] == 0

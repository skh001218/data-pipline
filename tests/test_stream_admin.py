"""Strict Kafka 3.9.2 ABI doubles only; no JVM or native service access."""
import inspect
from pathlib import Path
import tempfile
from types import SimpleNamespace as NS

import pytest

from test_stream_producer import StrictJVM, GEN, TOPIC, I64_MAX
from test_stream_controller import Case
from test_stream_manifest import physical_rows, IDS
from ingest.stream_manifest import read_producer_manifest
from ingest.stream_wire import parse_kafka_record

SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
INT_MAX = (1 << 31) - 1


def entrypoint():
    from ingest.stream_admin import capture_replay_end
    return capture_replay_end


class TopicPartition:
    def __init__(self, topic, partition):
        self.topic, self.partition = topic, partition

    def __hash__(self):
        return hash((self.topic, self.partition))

    def __eq__(self, other):
        return (type(other) is TopicPartition and
                (self.topic, self.partition) == (other.topic, other.partition))


class StrictMap:
    """Only the Java Map methods required by this adapter are exposed."""
    def __init__(self, owner, entries=()):
        self.owner, self.entries = owner, dict(entries)

    def put(self, key, value):
        assert type(key) is TopicPartition and value is self.owner.latest
        assert not self.entries
        self.owner.trace.append(('put', key, value))
        self.entries[key] = value

    def size(self):
        self.owner.trace.append(('size',))
        return len(self.entries)

    def get(self, key):
        assert key is self.owner.tp
        self.owner.trace.append(('map.get', key))
        return self.entries.get(key)


class AdminJVM(StrictJVM):
    """Add only Admin, TopicPartition and HashMap to the existing strict SDK."""
    def __init__(self, *, stage=None, failure=None, cleanup=None,
                 offset=43, map_kind='valid', clock_value=20_000_000):
        super().__init__()
        self.stage, self.admin_failure, self.cleanup = stage, failure, cleanup
        self.end_offset, self.map_kind, self.clock_value = offset, map_kind, clock_value
        self.latest = object()
        self.expected_close_timeout = 47
        self.expected_capture_timeout = 41
        self.org.apache.kafka.clients.admin = NS(
            AdminClient=NS(create=self.create_admin), OffsetSpec=NS(latest=self.offset_spec))
        self.org.apache.kafka.common = NS(TopicPartition=self.topic_partition)
        self.java.util.HashMap = self.hash_map

    def call(self, stage, *args):
        self.trace.append((stage, *args))
        if self.stage == stage:
            raise self.admin_failure

    def create_admin(self, props):
        assert props is self.props
        self.call('AdminClient.create')
        return NS(listOffsets=self.list_offsets, close=self.admin_close)

    def topic_partition(self, topic, partition):
        assert topic == TOPIC and type(partition) is int and partition == 0
        self.call('TopicPartition', topic, partition)
        self.tp = TopicPartition(topic, partition)
        return self.tp

    def hash_map(self):
        self.call('HashMap')
        self.request_map = StrictMap(self)
        return self.request_map

    def offset_spec(self):
        self.call('OffsetSpec.latest')
        return self.latest

    def list_offsets(self, mapping):
        assert mapping is self.request_map
        assert mapping.entries == {self.tp: self.latest}
        self.call('listOffsets')
        return NS(all=self.all_offsets)

    def all_offsets(self):
        self.call('all')
        return NS(get=self.get_offsets)

    def get_offsets(self, timeout, unit):
        assert type(timeout) is int and timeout == self.expected_capture_timeout
        assert unit is self.milliseconds
        self.call('admin.get', timeout, unit)
        info = NS(offset=self.offset)
        entries = [(self.tp, info)]
        if self.map_kind == 'empty': entries = []
        elif self.map_kind == 'missing': entries = [(TopicPartition('foreign', 0), info)]
        elif self.map_kind == 'partition': entries = [(TopicPartition(TOPIC, 1), info)]
        elif self.map_kind == 'extra': entries.append((TopicPartition(TOPIC, 1), info))
        elif self.map_kind == 'null': entries = [(self.tp, None)]
        return StrictMap(self, entries)

    def offset(self):
        self.call('offset')
        return self.end_offset

    def clock(self):
        self.call('clock')
        return self.clock_value

    def admin_close(self, duration):
        assert duration is self.duration
        self.trace.append(('admin.close',))
        if self.cleanup is not None:
            raise self.cleanup


def invoke(jvm, **changes):
    arguments = dict(bootstrap_servers='127.0.0.1:19092', run_generation=GEN,
                     request_timeout_ms=17, api_timeout_ms=29,
                     capture_timeout_ms=41, close_timeout_ms=47,
                     captured_by='  synthetic Admin 관측  ', clock_us=jvm.clock)
    arguments.update(changes)
    jvm.expected_capture_timeout = arguments['capture_timeout_ms']
    jvm.expected_close_timeout = arguments['close_timeout_ms']
    return entrypoint()(jvm, **arguments)


def names(jvm):
    return [call[0] for call in jvm.trace]


def test_exact_required_api():
    parameters = inspect.signature(entrypoint()).parameters
    assert list(parameters) == ('jvm bootstrap_servers run_generation request_timeout_ms '
                                'api_timeout_ms capture_timeout_ms close_timeout_ms '
                                'captured_by clock_us').split()
    assert all(p.default is inspect.Parameter.empty for p in parameters.values())
    assert all(p.kind == inspect.Parameter.KEYWORD_ONLY
               for name, p in parameters.items() if name != 'jvm')


def test_sdk_chain_exact_config_timeouts_clock_and_close():
    jvm = AdminJVM()
    assert jvm.trace == []
    result = invoke(jvm)
    assert type(result) is dict
    assert result == dict(end_offset_exclusive=43, captured_by='  synthetic Admin 관측  ',
                          captured_at_us=20_000_000)
    assert jvm.properties == {'bootstrap.servers': '127.0.0.1:19092',
                              'request.timeout.ms': '17', 'default.api.timeout.ms': '29',
                              'retries': '0'}
    calls = names(jvm)
    assert calls[:6] == ['Properties'] + ['setProperty'] * 4 + ['AdminClient.create']
    assert calls.count('TopicPartition') == calls.count('HashMap') == 1
    assert calls.index('TopicPartition') < calls.index('put')
    assert calls.index('HashMap') < calls.index('put')
    assert calls.index('OffsetSpec.latest') < calls.index('put')
    assert calls[calls.index('put'):] == [
        'put', 'listOffsets', 'all', 'admin.get', 'size', 'map.get', 'offset',
        'clock', 'Duration.ofMillis', 'admin.close']


@pytest.mark.parametrize('field,value', [
    ('bootstrap_servers', v) for v in (None, 'localhost:9092', '127.0.0.1:0',
        '127.0.0.1:65536', '127.0.0.1:1,127.0.0.1:2', '127.0.0.1:1\n')
] + [('run_generation', v) for v in (None, '', '한글', 'x.y', 'a\n', 'a' * 232)]
  + [(field, v) for field in ('request_timeout_ms', 'api_timeout_ms')
     for v in (True, 0, -1, 1.5, INT_MAX + 1)]
  + [(field, v) for field in ('capture_timeout_ms', 'close_timeout_ms')
     for v in (True, 0, -1, 1.5, I64_MAX + 1)]
  + [('api_timeout_ms', 16), ('captured_by', ''), ('captured_by', None),
     ('captured_by', True), ('clock_us', None)])
def test_common_invalid_before_properties_admin_or_clock(field, value):
    jvm = AdminJVM()
    with pytest.raises((TypeError, ValueError, OverflowError)):
        invoke(jvm, **{field: value})
    assert jvm.trace == []


@pytest.mark.parametrize('offset', [0, I64_MAX])
def test_long_boundaries_and_timeout_width(offset):
    jvm = AdminJVM(offset=offset, clock_value=I64_MAX)
    result = invoke(jvm, request_timeout_ms=INT_MAX, api_timeout_ms=INT_MAX,
                    capture_timeout_ms=I64_MAX, close_timeout_ms=I64_MAX)
    assert result['end_offset_exclusive'] == offset
    assert result['captured_at_us'] == I64_MAX
    assert jvm.properties['default.api.timeout.ms'] == str(INT_MAX)


@pytest.mark.parametrize('stage', ['AdminClient.create', 'listOffsets', 'all',
                                    'admin.get', 'offset', 'clock'])
@pytest.mark.parametrize('secondary_close', [False, True])
def test_primary_identity_no_retry_and_close_ownership(stage, secondary_close):
    failure = TimeoutError('original synthetic ' + stage)
    jvm = AdminJVM(stage=stage, failure=failure,
                   cleanup=OSError('secondary close') if secondary_close else None)
    with pytest.raises(TimeoutError) as caught:
        invoke(jvm)
    assert caught.value is failure
    calls = names(jvm)
    assert calls.count(stage) == 1
    assert calls.count('admin.close') == (0 if stage == 'AdminClient.create' else 1)
    assert calls.count('Duration.ofMillis') == calls.count('admin.close')
    assert calls.count('listOffsets') <= 1 and calls.count('admin.get') <= 1
    assert calls.count('clock') == (1 if stage == 'clock' else 0)


@pytest.mark.parametrize('kind', ['empty', 'missing', 'partition', 'extra', 'null'])
def test_invalid_java_map_is_not_repaired(kind):
    jvm = AdminJVM(map_kind=kind)
    with pytest.raises((TypeError, ValueError, OverflowError)):
        invoke(jvm)
    assert names(jvm).count('clock') == 0
    assert names(jvm).count('admin.close') == 1


@pytest.mark.parametrize('field,value', [(field, v) for field in ('offset', 'clock_value')
                                        for v in (None, True, -1, 1.0, I64_MAX + 1)])
def test_invalid_offset_and_capture_time(field, value):
    jvm = AdminJVM(**{field: value})
    with pytest.raises((TypeError, ValueError, OverflowError)):
        invoke(jvm)
    assert names(jvm).count('clock') == (0 if field == 'offset' else 1)
    assert names(jvm).count('admin.close') == 1


def test_close_failure_propagates_after_observation():
    failure = OSError('owned Admin close')
    jvm = AdminJVM(cleanup=failure)
    with pytest.raises(OSError) as caught:
        invoke(jvm)
    assert caught.value is failure
    assert names(jvm)[-3:] == ['clock', 'Duration.ofMillis', 'admin.close']


@pytest.fixture
def owned(request):
    root = Path(tempfile.mkdtemp(prefix='s5-admin-B-journal-', dir=str(SCRATCH)))
    request.node.user_properties.append(('preserved_fixture', str(root)))
    return root


def connect(case, admin, before):
    admin.trace = case.jvm.trace

    def clock():
        assert physical_rows(case.path)[-1]['kind'] == 'ack'
        return admin.clock()

    def capture():
        assert case.jvm.trace[-1] == ('close',)
        before.append(case.path.read_bytes())
        return invoke(admin, clock_us=clock)

    # Exact callback wiring: the real controller receives the real adapter via lambda.
    return lambda: capture()


def test_real_controller_schedule_wire_sender_journal_end_and_readback(owned):
    case, admin, before = Case(owned), AdminJVM(), []
    result = case.run(capture_end=connect(case, admin, before))
    summary = read_producer_manifest(str(case.path))
    assert result['manifest'] == summary
    assert result['sender'] == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    assert summary['ack_offsets'] == [41, 42]
    assert summary['capture_complete'] is True
    assert summary['end']['end_offset_exclusive'] == 43
    assert summary['end']['captured_by'] == '  synthetic Admin 관측  '
    assert summary['end']['captured_at_us'] == 20_000_000
    rows = physical_rows(case.path)
    assert [r['kind'] for r in rows] == ['header', 'attempt', 'ack', 'attempt', 'ack', 'end']
    assert len(before) == 1 and case.path.read_bytes().startswith(before[0])
    calls = names(admin)
    assert calls.count('close') == calls.count('admin.close') == 1
    assert calls.index('close') < calls.index('AdminClient.create') < calls.index('admin.close')
    assert case.pulled == case.metadata_calls == [0, 1]
    assert case.waits == [10_000_000, 10_500_000]
    for seq, record in enumerate(case.jvm.sent):
        parsed = parse_kafka_record(topic=record[0], partition=record[1], offset=41 + seq,
            key=record[2], value=record[3], kafka_timestamp_ms=10_000,
            expected_generation=case.header['run_generation'])
        assert not parsed.bad and parsed.payload['event_id'] == IDS[seq]
        assert parsed.event_ts_us == case.waits[seq]
        assert parsed.sent_at_us == case.clocks[seq]


@pytest.mark.parametrize('stage', ['AdminClient.create', 'listOffsets', 'admin.get',
                                    'clock', 'close', 'invalid_map', 'invalid_offset'])
def test_real_controller_capture_failure_no_end_no_retry(owned, stage):
    failure = TimeoutError('synthetic capture failure')
    options = dict(cleanup=failure) if stage == 'close' else (
        dict(map_kind='partition') if stage == 'invalid_map' else (
            dict(offset=True) if stage == 'invalid_offset' else dict(stage=stage, failure=failure)))
    case, admin, before = Case(owned), AdminJVM(**options), []
    with pytest.raises((TimeoutError, ValueError, TypeError, OverflowError)) as caught:
        case.run(capture_end=connect(case, admin, before))
    if stage not in ('invalid_map', 'invalid_offset'):
        assert caught.value is failure
    assert len(before) == 1 and case.path.read_bytes() == before[0]
    summary = read_producer_manifest(str(case.path))
    assert summary['end'] is None and summary['capture_complete'] is False
    assert summary['ack_offsets'] == [41, 42] and len(case.jvm.sent) == 2
    calls = names(admin)
    assert calls.count('AdminClient.create') == 1
    assert calls.count('listOffsets') <= 1 and calls.count('admin.get') <= 1
    assert calls.count('admin.close') == (0 if stage == 'AdminClient.create' else 1)

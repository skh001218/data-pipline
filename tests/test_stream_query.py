"""S5 QUERY: 실제 guard/factory와 외부 경계 더블만 사용하는 API 계약.

실제 StreamingQuery, PostgreSQL COMMIT, 물리 checkpoint, Kafka 성공 증거가 아니다.
"""
import builtins
from contextlib import contextmanager
from dataclasses import replace
import importlib
import importlib.util
import inspect
import json
import os
from types import SimpleNamespace

import pytest


ROOT = '/home/fixture/query-generation'
MAX = (1 << 63) - 1


def _query():
    return importlib.import_module('ingest.stream_query')


def test_kafka_query_entrypoint_exists():
    """부모 missing-module RED를 유지한다."""
    assert importlib.util.find_spec('ingest.stream_query') is not None
    assert callable(_query().start_kafka_query)


class _Writer:
    def __init__(self, case):
        self.case = case
        self.options = {}
        self.callback = None
        self.name = None
        self.trigger_args = None
        self.starts = 0
        self.result = object()

    def queryName(self, name):
        self.name = name
        return self

    def option(self, name, value):
        assert name not in self.options
        self.options[name] = value
        return self

    def foreachBatch(self, callback):
        assert self.callback is None
        self.callback = callback
        return self

    def trigger(self, **kwargs):
        self.trigger_args = kwargs
        return self

    def start(self):
        self.starts += 1
        assert self.case.events[-1] == 'commit-returned-double'
        assert self.case.connection.intent == 456
        self.case.events.append('start')
        if self.case.start_error:
            raise self.case.start_error
        return self.result


class _Reader:
    def __init__(self, case):
        self.case = case
        self.options = {}
        self.loads = 0
        self.formats = []

    def format(self, name):
        self.formats.append(name)
        return self

    def option(self, name, value):
        assert name not in self.options
        self.options[name] = value
        return self

    def load(self):
        self.loads += 1
        self.case.events.append('load')
        return SimpleNamespace(isStreaming=self.case.streaming, writeStream=self.case.writer)


class _Cursor:
    """SQL 호출에서만 고정 catalog/빈 장부를 돌려준다. guard는 대체하지 않는다."""
    def __init__(self, connection):
        self.connection = connection
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, statement, params=()):
        from psycopg import sql
        text = statement.as_string() if isinstance(statement, sql.Composable) else statement
        c, s = self.connection, self.connection.case.store
        c.case.events.append('sql')
        if 'FROM pg_catalog.pg_namespace' in text:
            self.rows = [dict(schema_oid=s.schema_oid, owner=s.owner, actor=s.owner, marker=s.marker)]
        elif 'FROM pg_catalog.pg_class' in text:
            self.rows = [dict(relname=n, oid=o, owner=s.owner, relkind='r')
                         for n, o in sorted(s.relation_oids.items())]
        elif text.startswith('LOCK TABLE'):
            self.rows = []
        elif 'FOR UPDATE' in text:
            self.rows = [dict(query_name=s.query_name, run_generation=s.run_generation,
                topic=s.topic, partition=s.partition, time_unit='us', window_us=s.window_us,
                horizon_us=s.horizon_us, future_tolerance_us=s.future_tolerance_us,
                checkpoint_generation=s.run_generation, start_offset=c.db_offset,
                next_offset=c.db_offset, start_intent_us=c.intent, commit_seq=0,
                boundary_us=None, status='running')]
        elif 'count(*) AS ledger_count' in text:
            self.rows = [dict(ledger_count=0, last_batch=None, first_seq=None, last_seq=None)]
        elif 'SELECT EXISTS' in text:
            self.rows = [dict(present=False)]
        elif 'ORDER BY commit_seq' in text:
            self.rows = []
        elif 'SET start_intent_us' in text:
            assert params == (456, s.query_name)
            c.pending = params[0]
            self.rows = []
        else:
            pytest.fail('예상하지 않은 SQL 경계: ' + text)
        return self

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class _Connection:
    autocommit = True

    def __init__(self, case):
        from psycopg.pq import TransactionStatus
        self.case = case
        self.info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)
        self.pending = None
        self.intent = None
        self.db_offset = 0

    def cursor(self, **kwargs):
        return _Cursor(self)

    @contextmanager
    def transaction(self):
        self.case.events.append('transaction')
        try:
            yield
            if self.case.commit_error:
                raise self.case.commit_error
            self.intent = self.pending
            self.case.events.append('commit-returned-double')
        except BaseException:
            self.pending = None
            raise


@pytest.fixture
def case(monkeypatch):
    from ingest import stream_checkpoint_io
    from ingest.stream_store import StreamStore, TABLES
    c = SimpleNamespace(events=[], streaming=True, start_error=None, commit_error=None,
                        observe_error=None, snapshots=None)
    c.store = StreamStore(schema='t2_query', schema_oid=123, owner='fixture', marker='owned',
        relation_oids={name: i + 200 for i, name in enumerate(TABLES)},
        query_name='fixture-query', run_generation='query', topic='shop.events.replay.query',
        partition=0, window_us=60_000_000, horizon_us=600_000_000,
        future_tolerance_us=300_000_000)
    c.identity = dict(run_generation='query', query_name='fixture-query',
        topic='shop.events.replay.query', start_offset=0, serving_schema_oid=123,
        checkpoint_generation='query')
    c.snapshot = dict(manifest_identity=dict(c.identity), checkpoint_identity=dict(c.identity),
        spark_metadata_present=False, checkpoint_last_batch=None,
        checkpoint_offsets_batch0_present=False)
    c.writer = _Writer(c)
    c.reader = _Reader(c)
    c.spark = SimpleNamespace(readStream=c.reader, streams=SimpleNamespace(active=[]))
    c.connection = _Connection(c)
    c.backend = object()

    def forbidden_factory(*args, **kwargs):
        pytest.fail('콜백 생성 중 외부 연결/lock factory 호출')

    c.lock_factory = c.connection_factory = forbidden_factory

    def observe(path):
        assert path == ROOT
        c.events.append('observe')
        if c.observe_error:
            raise c.observe_error
        return c.snapshots.pop(0) if c.snapshots is not None else c.snapshot

    # 실제 파일 observer만 교체하며 start_from_checkpoint_files/start_guarded_query는 실행한다.
    monkeypatch.setattr(stream_checkpoint_io, 'observe_checkpoint_files', observe)
    c.module = _query()
    # from-import 방식도 같은 외부 관측 경계를 가리키도록 한다.
    if hasattr(c.module, 'observe_checkpoint_files'):
        monkeypatch.setattr(c.module, 'observe_checkpoint_files', observe)
    c.args = dict(bootstrap_servers='127.0.0.1:9092', generation_dir=ROOT,
        backend=c.backend, lock_factory=c.lock_factory, connection_factory=c.connection_factory,
        now_us=456, trigger_interval_ms=100, max_offsets_per_trigger=7)
    return c


def _start(c, **changes):
    return c.module.start_kafka_query(c.spark, c.connection, c.store, **(c.args | changes))


@pytest.mark.parametrize('offset', [0, 17, MAX])
def test_query_exact_builder_real_guard_and_raw_factory(case, offset):
    c = case
    c.identity['start_offset'] = offset
    c.snapshot['manifest_identity']['start_offset'] = offset
    c.snapshot['checkpoint_identity']['start_offset'] = offset
    c.connection.db_offset = offset
    assert _start(c) is c.writer.result
    assert c.events.count('observe') == 2
    assert c.events.index('observe') < c.events.index('load') < c.events.index('transaction')
    assert c.events[-2:] == ['commit-returned-double', 'start']
    assert c.writer.starts == c.reader.loads == 1
    assert c.reader.formats == ['kafka']
    assert c.reader.options == {
        'kafka.bootstrap.servers': '127.0.0.1:9092',
        'assign': json.dumps({'shop.events.replay.query': [0]}),
        'startingOffsets': json.dumps({'shop.events.replay.query': {'0': offset}}),
        'failOnDataLoss': 'true', 'kafka.isolation.level': 'read_uncommitted',
        'maxOffsetsPerTrigger': '7'}
    assert c.writer.name == 'fixture-query'
    assert c.writer.options == {'checkpointLocation': ROOT + '/checkpoint'}
    assert c.writer.trigger_args == {'processingTime': '100 milliseconds'}
    # 실제 factory의 closure에 원문 선게시 callback 및 주입 객체가 그대로 묶인다.
    callback = c.writer.callback
    assert callback.__module__ == 'ingest.stream_raw'
    bound = inspect.getclosurevars(callback).nonlocals
    assert bound['store'] is c.store and bound['backend'] is c.backend
    assert bound['lock_factory'] is c.lock_factory
    sink = inspect.getclosurevars(bound['sink']).nonlocals
    assert sink['connection_factory'] is c.connection_factory
    assert sink['stage_batch_size'] == 1000


@pytest.mark.parametrize('name', ['trigger_interval_ms', 'max_offsets_per_trigger'])
@pytest.mark.parametrize('value', [None, True, False, 0, -1, 1.0, '1', MAX + 1])
def test_invalid_required_numbers_before_load_or_intent(case, name, value):
    with pytest.raises((ValueError, TypeError)):
        _start(case, **{name: value})
    assert case.reader.loads == case.writer.starts == 0
    assert 'transaction' not in case.events


@pytest.mark.parametrize('name', ['trigger_interval_ms', 'max_offsets_per_trigger'])
def test_required_numbers_have_no_invented_default(case, name):
    args = dict(case.args)
    del args[name]
    with pytest.raises(TypeError):
        case.module.start_kafka_query(case.spark, case.connection, case.store, **args)
    assert case.reader.loads == case.writer.starts == 0


@pytest.mark.parametrize('changes', [dict(now_us=True), dict(now_us=-1), dict(now_us=MAX+1),
    dict(bootstrap_servers='localhost:9092'), dict(bootstrap_servers='example.invalid:9092'),
    dict(bootstrap_servers='127.0.0.1:1,127.0.0.1:2'), dict(stage_batch_size=0),
    dict(stage_batch_size=True), dict(stage_batch_size=1.5)])
def test_invalid_input_fails_before_load(case, changes):
    with pytest.raises((ValueError, TypeError)):
        _start(case, **changes)
    assert case.reader.loads == case.writer.starts == 0
    assert 'transaction' not in case.events


@pytest.mark.parametrize('field,value', [('topic','other'), ('partition',1),
    ('partition',True), ('run_generation','other'), ('query_name','other-query'), ('schema_oid',124)])
def test_store_snapshot_identity_mismatch_before_build(case, field, value):
    case.store = replace(case.store, **{field: value})
    with pytest.raises(ValueError):
        _start(case)
    assert case.reader.loads == case.writer.starts == 0
    assert 'transaction' not in case.events


def test_file_hold_before_builder(case):
    from ingest.stream_checkpoint import CheckpointHoldError
    case.observe_error = CheckpointHoldError('synthetic file HOLD')
    with pytest.raises(CheckpointHoldError) as caught:
        _start(case)
    assert caught.value is case.observe_error
    assert case.reader.loads == case.writer.starts == 0
    assert 'transaction' not in case.events


def test_duplicate_active_name_does_not_stop_existing_query(case):
    def forbidden_stop():
        pytest.fail('기존 query stop 금지')
    case.spark.streams.active = [SimpleNamespace(name=case.store.query_name,
                                                isActive=True, stop=forbidden_stop)]
    with pytest.raises(ValueError):
        _start(case)
    assert case.reader.loads == case.writer.starts == 0
    assert 'transaction' not in case.events


@pytest.mark.parametrize('flag', [False, 1, None, 'true'])
def test_source_requires_exact_streaming_true(case, flag):
    case.streaming = flag
    with pytest.raises(ValueError):
        _start(case)
    assert case.writer.starts == 0 and 'transaction' not in case.events


@pytest.mark.parametrize('phase', ['commit', 'start'])
def test_exception_identity_and_no_automatic_retry(case, phase):
    failure = RuntimeError('synthetic ' + phase + ' failure')
    setattr(case, phase + '_error', failure)
    with pytest.raises(RuntimeError) as caught:
        _start(case)
    assert caught.value is failure
    assert case.reader.loads == 1
    assert case.writer.starts == (phase == 'start')
    assert case.connection.intent == (456 if phase == 'start' else None)


def test_reobservation_mismatch_uses_real_guard(case):
    changed = dict(case.snapshot, manifest_identity=dict(case.identity, start_offset=1),
                   checkpoint_identity=dict(case.identity, start_offset=1))
    case.snapshots = [case.snapshot, changed]
    with pytest.raises(ValueError):
        _start(case)
    assert case.events.count('observe') == 2
    assert case.writer.starts == 0 and case.connection.intent is None


@pytest.mark.parametrize('limit', [None, 1, MAX])
def test_source_optional_limit_preserves_old_default(case, limit):
    from ingest.stream_input import build_kafka_stream_source
    build_kafka_stream_source(case.spark, bootstrap_servers='127.0.0.1:9092',
        run_generation='query', start_offset=0, max_offsets_per_trigger=limit)
    assert case.reader.loads == 1
    if limit is None:
        assert 'maxOffsetsPerTrigger' not in case.reader.options
    else:
        assert case.reader.options['maxOffsetsPerTrigger'] == str(limit)


def test_import_and_callback_factory_are_lazy(case, monkeypatch):
    from ingest.stream_raw import make_raw_preserving_foreach_batch
    original = builtins.__import__

    def guarded(name, *args, **kwargs):
        assert name.split('.')[0] not in {'psycopg', 'pyspark', 'pyarrow', 'dotenv'}
        assert name not in {'ingest.config', 'ingest.settings', 'ingest.stream_store'}
        return original(name, *args, **kwargs)

    env_getitem = type(os.environ).__getitem__

    def guarded_environment(environment, key):
        assert not key.startswith(('PG', 'SPARK', 'JAVA', 'KAFKA'))
        return env_getitem(environment, key)

    with monkeypatch.context() as patch:
        patch.setattr(type(os.environ), '__getitem__', guarded_environment)
        patch.setattr(builtins, '__import__', guarded)
        importlib.reload(case.module)
        callback = make_raw_preserving_foreach_batch(backend=case.backend,
            lock_factory=case.lock_factory, connection_factory=case.connection_factory,
            store=case.store, stage_batch_size=1000)
        assert callable(callback)
    assert case.events == []


@pytest.mark.parametrize('value', [True, False, 0, -1, 1.0, '1', MAX + 1])
def test_source_limit_rejected_before_load(case, value):
    from ingest.stream_input import build_kafka_stream_source
    with pytest.raises(ValueError):
        build_kafka_stream_source(case.spark, bootstrap_servers='127.0.0.1:9092',
            run_generation='query', start_offset=0, max_offsets_per_trigger=value)
    assert case.reader.loads == 0


def test_initial_snapshot_identity_mismatch_before_load(case):
    case.snapshot['checkpoint_identity']['start_offset'] = 1
    with pytest.raises(ValueError):
        _start(case)
    assert case.reader.loads == case.writer.starts == 0
    assert 'transaction' not in case.events


def test_source_load_failure_does_not_commit_or_start(case, monkeypatch):
    failure = RuntimeError('synthetic load failure')

    def fail_load():
        case.reader.loads += 1
        raise failure

    monkeypatch.setattr(case.reader, 'load', fail_load)
    with pytest.raises(RuntimeError) as caught:
        _start(case)
    assert caught.value is failure
    assert case.reader.loads == 1 and case.writer.starts == 0
    assert 'transaction' not in case.events


def test_bound_raw_callback_propagates_publication_failure_first(case, monkeypatch):
    from ingest import stream_raw
    _start(case)
    failure = RuntimeError('synthetic external publication failure')
    batch = object()
    calls = []

    def publish(backend, frame, **kwargs):
        assert backend is case.backend and frame is batch
        assert kwargs == dict(run_generation='query', query_name='fixture-query',
            batch_id=0, kafka_partition=0, lock_factory=case.lock_factory)
        calls.append('publish')
        raise failure

    # 원문 게시라는 외부 IO 경계만 교체한다. 실제 callback의 실패 전파를 확인한다.
    monkeypatch.setattr(stream_raw, 'publish_raw_kafka_batch', publish)
    with pytest.raises(RuntimeError) as caught:
        case.writer.callback(batch, 0)
    assert caught.value is failure and calls == ['publish']
    assert case.writer.starts == 1

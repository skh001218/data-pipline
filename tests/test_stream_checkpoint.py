"""CKPT-001 r2 고정 판정과 COMMIT 이후 시작의 최소 접점을 검증한다.

기본 실행은 순수 판정과 외부 DB/start 더블뿐이다. 실제 PG 한 건은 부모가
명시한 opt-in에서만 실행하며 소유 스키마를 항상 보존한다. Spark/Kafka,
파일시스템 checkpoint 관측 완료를 뜻하지 않는다.
"""
import copy
import os
from uuid import uuid4

import pytest


def test_pure_initial():
    """정본 1: 독립된 세 리터럴과 비어 있는 양쪽으로 최초 시작한다."""
    from ingest.stream_checkpoint import evaluate_checkpoint_start
    assert evaluate_checkpoint_start(
        manifest_identity={'run_generation': 'g1', 'query_name': 'fixture-g1',
            'topic': 'shop.events.replay.g1', 'start_offset': 0,
            'serving_schema_oid': 317, 'checkpoint_generation': 'g1'},
        serving_identity={'run_generation': 'g1', 'query_name': 'fixture-g1',
            'topic': 'shop.events.replay.g1', 'start_offset': 0,
            'serving_schema_oid': 317, 'checkpoint_generation': 'g1'},
        checkpoint_identity={'run_generation': 'g1', 'query_name': 'fixture-g1',
            'topic': 'shop.events.replay.g1', 'start_offset': 0,
            'serving_schema_oid': 317, 'checkpoint_generation': 'g1'},
        start_intent=False, spark_metadata_present=False,
        ledger_last_batch=None, checkpoint_last_batch=None,
        ledger_empty=True, stream_events_empty=True) == 'initial'


def test_pure_intent_without_metadata_holds():
    """정본 2: 시작 실패와 checkpoint 유실을 구별할 수 없으면 보류한다."""
    from ingest.stream_checkpoint import CheckpointHoldError, evaluate_checkpoint_start
    with pytest.raises(CheckpointHoldError):
        evaluate_checkpoint_start(
            manifest_identity={'run_generation': 'g2', 'query_name': 'fixture-g2',
                'topic': 'shop.events.replay.g2', 'start_offset': 7,
                'serving_schema_oid': 318, 'checkpoint_generation': 'g2'},
            serving_identity={'run_generation': 'g2', 'query_name': 'fixture-g2',
                'topic': 'shop.events.replay.g2', 'start_offset': 7,
                'serving_schema_oid': 318, 'checkpoint_generation': 'g2'},
            checkpoint_identity={'run_generation': 'g2', 'query_name': 'fixture-g2',
                'topic': 'shop.events.replay.g2', 'start_offset': 7,
                'serving_schema_oid': 318, 'checkpoint_generation': 'g2'},
            start_intent=True, spark_metadata_present=False,
            ledger_last_batch=None, checkpoint_last_batch=None,
            ledger_empty=True, stream_events_empty=True)


def test_pure_identity_mismatch_holds():
    """정본 3: marker의 OID가 하나만 달라도 시작을 거부한다."""
    from ingest.stream_checkpoint import CheckpointHoldError, evaluate_checkpoint_start
    with pytest.raises(CheckpointHoldError):
        evaluate_checkpoint_start(
            manifest_identity={'run_generation': 'g3', 'query_name': 'fixture-g3',
                'topic': 'shop.events.replay.g3', 'start_offset': 0,
                'serving_schema_oid': 319, 'checkpoint_generation': 'g3'},
            serving_identity={'run_generation': 'g3', 'query_name': 'fixture-g3',
                'topic': 'shop.events.replay.g3', 'start_offset': 0,
                'serving_schema_oid': 319, 'checkpoint_generation': 'g3'},
            checkpoint_identity={'run_generation': 'g3', 'query_name': 'fixture-g3',
                'topic': 'shop.events.replay.g3', 'start_offset': 0,
                'serving_schema_oid': 999, 'checkpoint_generation': 'g3'},
            start_intent=False, spark_metadata_present=False,
            ledger_last_batch=None, checkpoint_last_batch=None,
            ledger_empty=True, stream_events_empty=True)


def test_pure_resume_one_batch_ahead():
    """정본 4와 r2: 첫 batch의 offsets 존재를 별도로 확인한다."""
    from ingest.stream_checkpoint import CheckpointHoldError, evaluate_checkpoint_start
    state = dict(
        manifest_identity={'run_generation': 'g4', 'query_name': 'fixture-g4',
            'topic': 'shop.events.replay.g4', 'start_offset': 0,
            'serving_schema_oid': 320, 'checkpoint_generation': 'g4'},
        serving_identity={'run_generation': 'g4', 'query_name': 'fixture-g4',
            'topic': 'shop.events.replay.g4', 'start_offset': 0,
            'serving_schema_oid': 320, 'checkpoint_generation': 'g4'},
        checkpoint_identity={'run_generation': 'g4', 'query_name': 'fixture-g4',
            'topic': 'shop.events.replay.g4', 'start_offset': 0,
            'serving_schema_oid': 320, 'checkpoint_generation': 'g4'},
        start_intent=True, spark_metadata_present=True,
        ledger_last_batch=8, checkpoint_last_batch=7,
        ledger_empty=False, stream_events_empty=False)
    assert evaluate_checkpoint_start(**state) == 'resume'
    assert evaluate_checkpoint_start(**dict(state, checkpoint_last_batch=8)) == 'resume'
    first = dict(state, ledger_last_batch=0, checkpoint_last_batch=None)
    before = copy.deepcopy(first)
    assert evaluate_checkpoint_start(
        **first, checkpoint_offsets_batch0_present=True) == 'resume'
    with pytest.raises(CheckpointHoldError):
        evaluate_checkpoint_start(**first, checkpoint_offsets_batch0_present=False)
    with pytest.raises(CheckpointHoldError):
        evaluate_checkpoint_start(**first)
    assert first == before  # 외부 None을 -1로 고쳐 저장하지 않는다.
    assert evaluate_checkpoint_start(**dict(state, ledger_last_batch=None,
        checkpoint_last_batch=None, ledger_empty=True,
        stream_events_empty=True)) == 'resume'


def test_pure_checkpoint_ahead_holds():
    """정본 5와 r2: DB가 뒤처지거나 첫 DB 커밋이 없으면 보류한다."""
    from ingest.stream_checkpoint import CheckpointHoldError, evaluate_checkpoint_start
    state = dict(
        manifest_identity={'run_generation': 'g5', 'query_name': 'fixture-g5',
            'topic': 'shop.events.replay.g5', 'start_offset': 0,
            'serving_schema_oid': 321, 'checkpoint_generation': 'g5'},
        serving_identity={'run_generation': 'g5', 'query_name': 'fixture-g5',
            'topic': 'shop.events.replay.g5', 'start_offset': 0,
            'serving_schema_oid': 321, 'checkpoint_generation': 'g5'},
        checkpoint_identity={'run_generation': 'g5', 'query_name': 'fixture-g5',
            'topic': 'shop.events.replay.g5', 'start_offset': 0,
            'serving_schema_oid': 321, 'checkpoint_generation': 'g5'},
        start_intent=True, spark_metadata_present=True,
        ledger_last_batch=6, checkpoint_last_batch=7,
        ledger_empty=False, stream_events_empty=False)
    with pytest.raises(CheckpointHoldError):
        evaluate_checkpoint_start(**state)
    with pytest.raises(CheckpointHoldError):
        evaluate_checkpoint_start(**dict(state, ledger_last_batch=None,
            checkpoint_last_batch=0, ledger_empty=True, stream_events_empty=True))


def _initial_state():
    """추가 경계 시험만 사용하는 합성 상태. 정본 5건은 각각 독립 리터럴이다."""
    return dict(
        manifest_identity={'run_generation': 'strict', 'query_name': 'fixture-strict',
            'topic': 'shop.events.replay.strict', 'start_offset': 0,
            'serving_schema_oid': 322, 'checkpoint_generation': 'strict'},
        serving_identity={'run_generation': 'strict', 'query_name': 'fixture-strict',
            'topic': 'shop.events.replay.strict', 'start_offset': 0,
            'serving_schema_oid': 322, 'checkpoint_generation': 'strict'},
        checkpoint_identity={'run_generation': 'strict', 'query_name': 'fixture-strict',
            'topic': 'shop.events.replay.strict', 'start_offset': 0,
            'serving_schema_oid': 322, 'checkpoint_generation': 'strict'},
        start_intent=False, spark_metadata_present=False,
        ledger_last_batch=None, checkpoint_last_batch=None,
        ledger_empty=True, stream_events_empty=True)


def test_strict_identity_and_state():
    """세 곳이 같은 잘못된 값이어도 거부하며 오류에 입력 원문을 싣지 않는다."""
    from ingest.stream_checkpoint import CheckpointHoldError, evaluate_checkpoint_start
    assert issubclass(CheckpointHoldError, ValueError)
    invalid = [None, [], {}, dict(_initial_state()['manifest_identity'], extra=1)]
    for key, value in [('run_generation', 'private/sentinel'),
                       ('run_generation', None), ('query_name', '-strict'),
                       ('topic', 'shop.events.replay.other'),
                       ('start_offset', True), ('start_offset', -1),
                       ('start_offset', 2**63), ('serving_schema_oid', True),
                       ('serving_schema_oid', 0), ('checkpoint_generation', 'other')]:
        invalid.append(dict(_initial_state()['manifest_identity'], **{key: value}))
    for identity in invalid:
        state = _initial_state()
        for key in ('manifest_identity', 'serving_identity', 'checkpoint_identity'):
            state[key] = copy.deepcopy(identity)
        with pytest.raises(CheckpointHoldError) as caught:
            evaluate_checkpoint_start(**state)
        assert 'private/sentinel' not in str(caught.value)
    for identity_key in ('manifest_identity', 'serving_identity', 'checkpoint_identity'):
        with pytest.raises(CheckpointHoldError):
            evaluate_checkpoint_start(**dict(_initial_state(), **{identity_key: None}))
    for key in ('start_intent', 'spark_metadata_present', 'ledger_empty',
                'stream_events_empty', 'finalized', 'checkpoint_offsets_batch0_present'):
        for value in (None, 0, 1, 'true'):
            with pytest.raises(CheckpointHoldError):
                evaluate_checkpoint_start(**dict(_initial_state(), **{key: value}))
    for key in ('ledger_last_batch', 'checkpoint_last_batch'):
        for value in (True, -1, 2**63, '0'):
            with pytest.raises(CheckpointHoldError):
                evaluate_checkpoint_start(**dict(_initial_state(), **{key: value}))
    for changes in ({'finalized': True}, {'spark_metadata_present': True},
                    {'ledger_empty': False}, {'stream_events_empty': False},
                    {'ledger_last_batch': 0},
                    {'start_intent': True, 'spark_metadata_present': True,
                     'ledger_last_batch': 3, 'checkpoint_last_batch': 0,
                     'ledger_empty': False}):
        with pytest.raises(CheckpointHoldError):
            evaluate_checkpoint_start(**dict(_initial_state(), **changes))


def test_start_wrapper_order_and_failures(monkeypatch):
    """외부 DB 더블은 public API 경계만 대체하며 COMMIT 반환 뒤 한 번 시작한다."""
    import ingest.stream_store as store_module
    from ingest.stream_checkpoint import start_guarded_query
    connection, store, query = object(), object(), object()
    state = _initial_state()
    kwargs = dict(manifest_identity=state['manifest_identity'],
                  checkpoint_identity=state['checkpoint_identity'],
                  spark_metadata_present=True, checkpoint_last_batch=None,
                  checkpoint_offsets_batch0_present=True, now_us=123)
    order = []

    def begin(conn, handle, **received):
        assert conn is connection and handle is store
        assert received == kwargs
        order.append('commit-returned')
        return {'decision': 'initial', 'start_intent_us': 123}

    def start():
        assert order == ['commit-returned']
        order.append('start')
        return query

    monkeypatch.setattr(store_module, 'begin_stream_start', begin)
    assert start_guarded_query(connection, store, start_query=start, **kwargs) is query
    assert order == ['commit-returned', 'start']
    order.clear()
    with pytest.raises((TypeError, ValueError)):
        start_guarded_query(connection, store, start_query=None, **kwargs)
    assert order == []
    failure = RuntimeError('synthetic commit failure')

    def failed_commit(*args, **kw):
        raise failure

    monkeypatch.setattr(store_module, 'begin_stream_start', failed_commit)
    with pytest.raises(RuntimeError) as caught:
        start_guarded_query(connection, store, start_query=start, **kwargs)
    assert caught.value is failure and order == []
    monkeypatch.setattr(store_module, 'begin_stream_start', begin)
    failure = RuntimeError('synthetic start failure')

    def failed_start():
        order.append('start')
        raise failure

    with pytest.raises(RuntimeError) as caught:
        start_guarded_query(connection, store, start_query=failed_start, **kwargs)
    assert caught.value is failure and order == ['commit-returned', 'start']


@pytest.fixture
def native_checkpoint_store():
    """부모 PG*만 소비하고 모든 종료 경로에서 스키마 증거를 보존한다."""
    if os.environ.get('PARENT_S5_CKPT_ONCE') != '1':
        pytest.skip('부모 전용 opt-in 필요: PARENT_S5_CKPT_ONCE=1')
    import psycopg
    from psycopg import sql
    from ingest.stream_store import create_stream_store
    names = {'PGHOST': 'host', 'PGPORT': 'port', 'PGDATABASE': 'dbname',
             'PGUSER': 'user', 'PGPASSWORD': 'password', 'PGSSLMODE': 'sslmode'}
    if not all(os.environ.get(k) for k in ('PGHOST', 'PGPORT', 'PGDATABASE', 'PGUSER')):
        pytest.fail('부모 runtime PG* 필요; 연결값 출력 생략', pytrace=False)
    # 접속값을 기본 인수나 closure에 묶지 않고, 실제 호출 시 runtime 환경만 읽는다.
    def factory():
        import os
        import psycopg
        names = {'PGHOST': 'host', 'PGPORT': 'port', 'PGDATABASE': 'dbname',
                 'PGUSER': 'user', 'PGPASSWORD': 'password', 'PGSSLMODE': 'sslmode'}
        try:
            return psycopg.connect(
                **{v: os.environ[k] for k, v in names.items() if k in os.environ},
                autocommit=True, connect_timeout=5)
        except psycopg.Error:
            raise RuntimeError('PG 연결 실패; 연결값 출력 생략') from None

    assert factory.__closure__ is None and factory.__defaults__ is None
    connection = None
    preserve = True
    try:
        try:
            connection = factory()
        except psycopg.Error:
            pytest.fail('부모 PG 연결 실패; 연결값 출력 생략', pytrace=False)
        schema, generation, token = 't2_' + uuid4().hex, uuid4().hex, str(uuid4())
        print('CKPT native 보존 스키마: ' + schema)
        store = create_stream_store(connection, schema=schema, owner_token=token,
            query_name='fixture-' + generation, run_generation=generation,
            topic='shop.events.replay.' + generation, start_offset=0,
            window_seconds=60, horizon_seconds=600, future_tolerance_seconds=300)
        identity = connection.execute(
            "SELECT n.oid, r.rolname, pg_catalog.obj_description(n.oid, 'pg_namespace'), "
            "current_user FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r "
            "ON r.oid=n.nspowner WHERE n.nspname=%s", (schema,)).fetchone()
        assert identity == (store.schema_oid, store.owner, 'elp-stage5-owned:' + token, store.owner)
        assert store.marker == identity[2]
        relations = connection.execute(
            "SELECT c.oid,c.relname,c.relkind,r.rolname FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_roles r ON r.oid=c.relowner "
            "WHERE c.relnamespace=%s ORDER BY c.oid", (store.schema_oid,)).fetchall()
        tables = {name: oid for oid, name, kind, owner in relations if kind == 'r'}
        assert set(tables) == {'progress', 'stage_batch', 'received_records',
                               'stream_events', 'stream_metrics', 'batch_ledger'}
        assert tables == store.relation_oids
        assert all(kind in ('r', 'i') and owner == store.owner
                   for oid, name, kind, owner in relations)
        indexes = connection.execute(
            "SELECT indexrelid,indrelid FROM pg_catalog.pg_index "
            "WHERE indexrelid=ANY(%s::oid[])",
            ([oid for oid, name, kind, owner in relations if kind == 'i'],)).fetchall()
        assert indexes and {i for i, t in indexes} == {
            oid for oid, name, kind, owner in relations if kind == 'i'}
        assert all(t in tables.values() for i, t in indexes)
        columns = connection.execute(
            "SELECT attname,format_type(atttypid,atttypmod),attnotnull "
            "FROM pg_catalog.pg_attribute WHERE attrelid=%s AND attnum>0 "
            "AND NOT attisdropped", (tables['progress'],)).fetchall()
        assert ('checkpoint_generation', 'text', True) in columns
        assert ('start_intent_us', 'bigint', False) in columns
        checks = connection.execute(
            "SELECT pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
            "WHERE conrelid=%s AND contype='c'", (tables['progress'],)).fetchall()
        assert any('checkpoint_generation' in c and 'run_generation' in c for c, in checks)
        assert any('start_intent_us' in c and '>= 0' in c for c, in checks)
        p = connection.execute(sql.SQL('SELECT checkpoint_generation,start_intent_us '
            'FROM {}').format(sql.Identifier(schema, 'progress'))).fetchone()
        assert p == (generation, None)
        yield connection, store, factory
    finally:
        # 예상 실패·예상 밖 실패·COMMIT 불명 모두 삭제 없이 증거를 남긴다.
        assert preserve is True
        if connection is not None:
            connection.close()


def test_native_start_intent_commit_visibility(native_checkpoint_store):
    """독립 PG 읽기에서 intent를 본 후 명시 callback만 호출한다. Kafka 시험 아님."""
    from psycopg import sql
    from ingest.stream_checkpoint import CheckpointHoldError, start_guarded_query
    connection, store, factory = native_checkpoint_store
    # 외부 snapshot을 명시적으로 준다. 실제 offsets 파일을 관측했다고 주장하지 않는다.
    manifest = {'run_generation': store.run_generation, 'query_name': store.query_name,
        'topic': store.topic, 'start_offset': 0, 'serving_schema_oid': store.schema_oid,
        'checkpoint_generation': store.run_generation}
    checkpoint = {'run_generation': store.run_generation, 'query_name': store.query_name,
        'topic': store.topic, 'start_offset': 0, 'serving_schema_oid': store.schema_oid,
        'checkpoint_generation': store.run_generation}
    read_sql = sql.SQL('SELECT start_intent_us FROM {} WHERE query_name=%s').format(
        sql.Identifier(store.schema, 'progress'))
    reader = factory()
    calls = []
    failure = RuntimeError('synthetic start callback failure')

    def start():
        assert reader.execute(read_sql, (store.query_name,)).fetchone() == (456,)
        calls.append('start')
        raise failure

    kwargs = dict(manifest_identity=manifest, checkpoint_identity=checkpoint,
        spark_metadata_present=False, checkpoint_last_batch=None,
        checkpoint_offsets_batch0_present=False, now_us=456, start_query=start)
    try:
        mismatch = dict(checkpoint, serving_schema_oid=store.schema_oid + 1)
        with pytest.raises(CheckpointHoldError):
            start_guarded_query(connection, store, **dict(kwargs, checkpoint_identity=mismatch))
        assert calls == []
        assert reader.execute(read_sql, (store.query_name,)).fetchone() == (None,)
        with pytest.raises(RuntimeError) as caught:
            start_guarded_query(connection, store, **kwargs)
        assert caught.value is failure and calls == ['start']
        assert reader.execute(read_sql, (store.query_name,)).fetchone() == (456,)
        with pytest.raises(CheckpointHoldError):
            start_guarded_query(connection, store, **dict(kwargs, now_us=789))
        assert calls == ['start']
        assert reader.execute(read_sql, (store.query_name,)).fetchone() == (456,)
    finally:
        reader.close()

"""Connection/dbt doubles only: no credentials, server, raw data or subprocess."""
from contextlib import contextmanager
from decimal import Decimal
from types import SimpleNamespace
import json

import pytest
from psycopg.pq import PipelineStatus, TransactionStatus

from generalization import demo_db as db
from generalization.demo_sequence import DemoMarts

TOKEN = 'a' * 32
SOURCE, CANDIDATE = 't2_' + TOKEN + '_src', 't2_' + TOKEN + '_mart'
CONTRACT = {'source_id': 'nasa_http', 'log_type': 'request', 'marts': ['daily']}


@pytest.mark.parametrize('mismatch', [False, True])
def test_retail_export_preserves_decimal_and_reconciles_before_bundle(tmp_path, monkeypatch, mismatch):
    # Use real Arrow output; double only server rows and their cursor metadata.
    from pyarrow.parquet import read_table

    value = Decimal('12345678.12345678901234567890')
    stage, project = tmp_path / 'stage', tmp_path / 'project'
    stage.mkdir()
    project.mkdir()
    for name in ('generation-manifest.json', 'metrics.yml'):
        (project / name).write_text('fixture')

    class ExportCursor:
        description = None

        def execute(self, statement):
            assert statement.as_string() == f'SELECT * FROM "{CANDIDATE}"."daily_revenue"'

        def fetchmany(self, size):
            if self.description:
                return []
            self.description = [SimpleNamespace(name=k, type_code=t) for k, t in
                                [('source_id', 25), ('data_origin', 25), ('net_amount', 1700), ('cancel_amount', 1700)]]
            return [('online_retail_ii', 'real', value, Decimal(0))]

    @contextmanager
    def reader(*args):
        from contextlib import nullcontext
        yield SimpleNamespace(cursor=lambda **kw: nullcontext(ExportCursor()))

    monkeypatch.setattr(db.OpenMarts, '_read', reader)
    adapter = object.__new__(db.OpenMarts)
    staged = dict(staging_dir=str(stage), source_id='online_retail_ii',
                  signed_amount_sum='0' if mismatch else str(value), signed_cancellation_amount_sum='0')
    args = ('tag', CANDIDATE, {'marts': ['daily_revenue']}, project, staged)
    if mismatch:
        with pytest.raises(db.DemoDBHold, match='reconcile'):
            adapter._export(*args)
        assert not (stage / 'generation-manifest.json').exists()
    else:
        adapter._export(*args)
        assert read_table(stage / 'marts/daily_revenue.parquet')['net_amount'][0].as_py() == value


class Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []
        self.statusmessage = ''

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, query, params=None, **kwargs):
        q = query if isinstance(query, str) else query.as_string()
        self.conn.trace.append((q, params))
        self.conn.info.transaction_status = TransactionStatus.INTRANS
        self.rows = []
        if q == 'COMMIT':
            self.conn.commits += 1
            if self.conn.server.get('unknown') == self.conn.commits:
                raise OSError('lost response')
            self.conn.snapshot = dict(self.conn.server['schemas'])
            self.conn.info.transaction_status = TransactionStatus.IDLE
            self.statusmessage = 'COMMIT'
        elif q == 'SELECT current_user':
            self.rows = [('owner',)]
        elif 'FROM pg_catalog.pg_roles' in q:
            self.rows = [('reader', self.conn.server.get('superuser', False), False, False, False, False)]
        elif q.startswith('SET LOCAL ROLE'):
            self.conn.role = 'reader'
        elif "current_setting('transaction_read_only')" in q:
            self.rows = [(self.conn.role, 'on', self.conn.server.get('database', 'elp'),
                          self.conn.server.get('database_oid', 42))]
        elif q.startswith('SELECT datname, oid FROM pg_catalog.pg_database'):
            self.rows = [(self.conn.server.get('database', 'elp'), self.conn.server.get('database_oid', 42))]
        elif q.startswith('SELECT pg_has_role'):
            self.rows = [(self.conn.server.get('broad', False),)]
        elif q.startswith('SELECT n.oid, c.oid'):
            schema, table = params
            oid = self.conn.server['schemas'].get(schema)
            for name, kind, relation_oid, _, persistence in self.conn.server.get('relations', {}).get(oid, []):
                if name == table:
                    self.rows = [(oid, relation_oid, kind, persistence, True, True,
                                  *self.conn.server.get('privileges', (True, False, False)))]
        elif q.startswith('SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class'):
            self.rows = [(self.conn.server.get('outside', False),)]
        elif q.startswith('CREATE SCHEMA'):
            name = q.split('"')[1]
            if name in self.conn.server['schemas']:
                raise ValueError('collision')
            self.conn.server['schemas'][name] = len(self.conn.server['schemas']) + 101
        elif q.startswith('SELECT oid FROM'):
            self.rows = [(self.conn.server['schemas'][params[0]],)]
        elif 'obj_description' in q:
            self.rows = [(n, oid, 'owner', self.conn.server.get('marker', 'elp-stage2-owned'))
                         for n, oid in self.conn.server['schemas'].items() if n in params[0]]
        elif 'SELECT relname::text' in q:
            self.rows = list(self.conn.server.get('relations', {}).get(params[0], []))
        elif q.startswith('SELECT indexrelid, indrelid'):
            self.rows = [row for row in self.conn.server.get('index_parents', []) if row[0] in params[0]]
        elif q.startswith('DROP SCHEMA'):
            del self.conn.server['schemas'][q.split('"')[1]]
        elif q.startswith('SELECT nspname FROM'):
            self.rows = [(n,) for n in params[0] if n in self.conn.server['schemas']]

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class Connection:
    def __init__(self, server, kwargs):
        self.server, self.kwargs = server, kwargs
        self.trace = []
        self.closed = False
        self.autocommit = kwargs['autocommit']
        self.info = SimpleNamespace(transaction_status=TransactionStatus.IDLE, pipeline_status=PipelineStatus.OFF)
        self.snapshot = dict(server['schemas'])
        self.commits = 0
        self.role = 'owner'

    def cursor(self, **kwargs):
        return Cursor(self)

    def rollback(self):
        if not self.kwargs['options'].endswith('default_transaction_read_only=on'):
            self.server['schemas'] = dict(self.snapshot)
        self.trace.append(('ROLLBACK', None))
        self.info.transaction_status = TransactionStatus.IDLE

    def close(self):
        self.closed = True


@pytest.fixture
def harness(tmp_path, monkeypatch):
    server = {'schemas': {}}
    connections, services = [], []

    def connect(**kwargs):
        c = Connection(server, kwargs)
        connections.append(c)
        return c

    def service_factory(**kwargs):
        services.append(kwargs)
        return SimpleNamespace(catalog={'source': kwargs['source_id']},
                               validate=lambda q: q, run=lambda q: {'result': q})

    def generate(contract, project, **kwargs):
        project.mkdir()
        return {'marts': contract['marts']}

    monkeypatch.setattr('generalization.generate.generate_project', generate)
    monkeypatch.setattr(db.OpenMarts, '_staging', staticmethod(lambda *a: None))
    monkeypatch.setattr(db.OpenMarts, '_copy', staticmethod(lambda *a: None))
    monkeypatch.setattr(db.OpenMarts, '_export', lambda *a: None)
    args = dict(settings={'dbname': 'elp'}, contracts={'nasa_http': CONTRACT}, baseline_dbt_dir=tmp_path,
                dbt_executable='/owned/dbt', query_factory=service_factory, read_only_role='reader',
                metricflow_bound=True, connect=connect, capture_dbt=lambda *a: None, id_factory=lambda: TOKEN)
    adapter = db.OpenMarts(**args)
    def build(*args, on_built=None):
        server.setdefault('relations', {})[102] = [('daily', 'r', 300, 'owner', 'p')]
        if on_built is not None:
            on_built()
        return [{'unique_id': 'test.exact', 'status': 'pass'}], ('test.exact',)
    monkeypatch.setattr(adapter, '_dbt', build)
    call = dict(source_id='nasa_http', output=tmp_path, backend=object(), staged={})
    return SimpleNamespace(server=server, connections=connections, services=services,
                           args=args, adapter=adapter, call=call, root=tmp_path)


def test_context_exact_result_role_service_and_closure(harness):
    h = harness
    with h.adapter(**h.call) as marts:
        assert isinstance(marts, DemoMarts)
        assert marts.test_nodes == [{'unique_id': 'test.exact', 'status': 'pass'}]
        assert marts.expected_test_ids == ('test.exact',)
        assert callable(marts.partition_lock)
        assert marts.query_service.catalog == {'source': 'nasa_http'}
        q = {'source_id': 'nasa_http'}
        assert marts.query_service.run(q) == {'result': q}
        with pytest.raises(ValueError):
            marts.query_service.run({'source_id': 'rees46'})
        binding = h.services[0]
        assert binding['read_only_role'] == 'reader' and binding['database'] == 'elp'
        assert binding['relations'] == {'daily': '"' + CANDIDATE + '"."daily"'}
        with binding['read_connection']() as reader:
            assert reader.role == 'reader'
    assert not h.server['schemas']
    assert all(c.closed for c in h.connections)
    assert all(any(q == 'ROLLBACK' for q, _ in c.trace) for c in h.connections)
    with pytest.raises(db.DemoDBHold, match='query context closed'):
        _ = marts.query_service.catalog
    with pytest.raises(db.DemoDBHold, match='query context closed'):
        with binding['read_connection']():
            pass
    sql = '\n'.join(q for c in h.connections for q, _ in c.trace)
    assert 'SET LOCAL ROLE "reader"' in sql
    assert 'CASCADE' not in sql and 'GRANT' not in sql and 'CREATE ROLE' not in sql


@pytest.mark.parametrize('key, value, message', [
    ('read_only_role', None, 'missing existing admissible read_only_role'),
    ('read_only_role', 'pg_read_all_data', 'missing existing admissible read_only_role'),
    ('query_factory', None, 'missing verified G3 MetricFlow'),
    ('metricflow_bound', False, 'missing verified G3 MetricFlow'),
])
def test_missing_query_prerequisites_hold_without_connections(harness, key, value, message):
    h = harness
    args = dict(h.args, **{key: value})
    with pytest.raises(db.DemoDBHold, match=message):
        with db.OpenMarts(**args)(**h.call):
            pytest.fail('must not yield')
    assert h.connections == []


def test_g0_missing_guard_is_explicit_hold(harness):
    h = harness
    with pytest.raises(db.DemoDBHold, match='G0 closure/PASS unverified'):
        with h.adapter(source_id='rees46', output=h.root, backend=None, staged=None):
            pytest.fail('must not yield')
    assert not h.connections


@pytest.mark.parametrize('fault', ['body', 'dbt', 'factory'])
def test_failures_cleanup_and_close(harness, fault, monkeypatch):
    h = harness
    def fail(*a, **kw):
        raise ValueError(fault)
    if fault == 'dbt':
        monkeypatch.setattr(h.adapter, '_dbt', fail)
    if fault == 'factory':
        h.adapter.query_factory = fail
    with pytest.raises(ValueError, match=fault):
        with h.adapter(**h.call):
            fail()
    assert not h.server['schemas']
    assert all(c.closed for c in h.connections)


@pytest.mark.parametrize('commit', [1, 2])
def test_unknown_commit_preserves_and_never_cleans_or_queries(harness, commit):
    h = harness
    h.server['unknown'] = commit
    with pytest.raises(db.DemoDBHold, match='unknown COMMIT outcome'):
        with h.adapter(**h.call):
            pytest.fail('must not yield')
    assert h.server['schemas']
    assert all(c.closed for c in h.connections)
    assert not any(q.startswith('DROP') for c in h.connections for q, _ in c.trace)
    assert not h.services
    evidence = [json.loads(line) for line in (h.root / ('db-' + TOKEN) / 'ownership.jsonl').read_text().splitlines()]
    assert evidence[-1]['status'] == 'unknown' and evidence[-1]['phase'] == 'commit'
    assert evidence[-1]['pending_schemas'] == {SOURCE: 101, CANDIDATE: 102}
    assert not evidence[-1]['inventory'].get(SOURCE, [{}])[0]


def test_collision_does_not_adopt_or_drop(harness):
    h = harness
    h.server['schemas'][SOURCE] = 999
    with pytest.raises((ValueError, db.DemoDBHold)):
        with h.adapter(**h.call):
            pytest.fail('must not yield')
    assert h.server['schemas'] == {SOURCE: 999}
    assert not any(q.startswith('DROP') for c in h.connections for q, _ in c.trace)
    assert all(c.closed for c in h.connections)


@pytest.mark.parametrize('fault', ['marker', 'foreign_relation', 'superuser', 'write_privilege'])
def test_identity_and_role_fail_closed(harness, fault):
    h = harness
    if fault == 'marker':
        h.server['marker'] = 'someone-else'
    elif fault == 'foreign_relation':
        h.server['relations'] = {101: [('unowned', 'r', 888, 'other', 'p')]}
    elif fault == 'superuser':
        h.server['superuser'] = True
    else:
        h.server['privileges'] = (True, True, False)
    with pytest.raises((db.DemoDBHold, ValueError)):
        with h.adapter(**h.call):
            pass
    assert all(c.closed for c in h.connections)
    if fault == 'foreign_relation':
        # Foreign objects at the uncommitted creation boundary cause rollback.
        assert not h.server['schemas']
        assert not any(q.startswith('DROP') for c in h.connections for q, _ in c.trace)


def test_dbt_exact_sets_and_capture_closure(harness):
    h = harness
    h.adapter.settings = dict(port=5432, sslmode='require', host='double', dbname='double', user='double', password='double')
    calls, boundaries = [], []
    model_nodes = {'model.x.daily': {'resource_type': 'model', 'name': 'daily'},
                   'model.x.common': {'resource_type': 'model', 'name': 'request_common_events'}}
    manifest = dict(model_nodes, **{'test.exact': {'resource_type': 'test'}})
    mode = ['ok']
    def capture(argv, profiles, env, captured, evidence):
        calls.append(argv)
        assert env['ELP_STAGE3_DBT_CLIENT_TIMEOUT_SECONDS'] == '1800'
        assert env['ELP_STAGE3_DBT_APPLICATION_NAME'] == 'elp_s3_' + TOKEN[:16] + '_dbt'
        assert env['DBT_STAGE2_FIXTURE_SCHEMA'] == CANDIDATE
        command = argv[4]
        if command == 'test':
            assert boundaries == ['run']
        target = h.root / command
        target.mkdir(exist_ok=True)
        nodes = ([{'unique_id': k, 'status': 'success'} for k in model_nodes] if command == 'run'
                 else [{'unique_id': 'test.exact', 'status': 'pass'}])
        if command == 'test' and mode[0] == 'extra':
            nodes.append({'unique_id': 'test.extra', 'status': 'pass'})
        if command == 'test' and mode[0] == 'duplicate':
            nodes *= 2
        (target / 'run_results.json').write_text(json.dumps({'results': nodes}))
        (target / 'manifest.json').write_text(json.dumps({'nodes': manifest}))
        evidence['child_reaped'] = mode[0] != 'unreaped'
        evidence['owned_pg_sessions_absent'] = True
        return 1 if mode[0] == command + '_failure' else 0
    h.adapter.capture = capture
    for test_mode, message in [('ok', None), ('extra', 'exact test set'), ('duplicate', 'exact test set'),
                               ('unreaped', 'child closure'), ('run_failure', 'dbt failure'),
                               ('test_failure', 'dbt failure')]:
        mode[0] = test_mode
        boundaries.clear()
        profiles = h.root / 'profiles'
        if profiles.exists():
            (profiles / 'profiles.yml').unlink()
            profiles.rmdir()
        if message:
            from ingest.stage2_day_run import _Hold
            with pytest.raises((_Hold, db.DemoDBHold)):
                db.OpenMarts._dbt(h.adapter, h.root, h.root / 'project', SOURCE, CANDIDATE, 'elp_s3_' + TOKEN, CONTRACT,
                                  on_built=lambda: boundaries.append(calls[-1][4]))
        else:
            nodes, expected = db.OpenMarts._dbt(h.adapter, h.root, h.root / 'project', SOURCE, CANDIDATE, 'elp_s3_' + TOKEN, CONTRACT,
                                              on_built=lambda: boundaries.append(calls[-1][4]))
            assert expected == ('test.exact',) and nodes[0]['status'] == 'pass'
        assert boundaries == ([] if test_mode in ('unreaped', 'run_failure') else ['run'])
        evidence = [json.loads(line) for line in (h.root / 'ownership.jsonl').read_text().splitlines()]
        assert evidence[-1]['status'] == 'dbt_returned'
        assert evidence[-1]['child_reaped'] is (test_mode != 'unreaped')


def test_unknown_cleanup_commit_cannot_report_closed(harness):
    h = harness
    h.server['unknown'] = 3
    with pytest.raises(db.DemoDBHold, match='cleanup commit unverified'):
        with h.adapter(**h.call):
            pass
    assert all(c.closed for c in h.connections)
    assert not any('absence' in c.kwargs['application_name'] for c in h.connections)
    evidence = [json.loads(line) for line in (h.root / ('db-' + TOKEN) / 'ownership.jsonl').read_text().splitlines()]
    assert evidence[-1]['phase'] == 'cleanup_commit'


def test_absence_check_is_required(harness, monkeypatch):
    h = harness
    monkeypatch.setattr(h.adapter, '_cleanup', lambda *a: None)
    with pytest.raises(db.DemoDBHold, match='absence unverified'):
        with h.adapter(**h.call):
            pass
    assert h.server['schemas']
    assert all(c.closed for c in h.connections)


def test_dbt_unknown_reap_preserves_schemas(harness, monkeypatch):
    from ingest.stage2_day_run import _Hold
    h = harness
    def fail(*a, **kw):
        raise _Hold('dbt_reap', RuntimeError())
    monkeypatch.setattr(h.adapter, '_dbt', fail)
    with pytest.raises(db.DemoDBHold, match='dbt_reap closure unverified'):
        with h.adapter(**h.call):
            pytest.fail('must not yield')
    assert h.server['schemas']
    assert not any(q.startswith('DROP') for c in h.connections for q, _ in c.trace)
    assert all(c.closed for c in h.connections)


@pytest.mark.parametrize('fault', [None, 'source', 'count'])
def test_typed_copy_uses_explicit_columns_and_identity(monkeypatch, tmp_path, fault):
    from datetime import date
    from decimal import Decimal
    import pyarrow.parquet as pq
    row = dict(source_id='nasa_http', event_id='event', event_ts_utc=None,
               event_date=date(1995, 7, 1), actor_id='actor', session_key='session', action='404',
               object_id=None, amount=Decimal('1.250000'), quantity=None, attributes_json='{}',
               quality_flags=[], data_origin='real')
    # Reverse mapping order to catch the old positional row.values() COPY risk.
    row = dict(reversed(list(row.items())))
    if fault == 'source':
        row['source_id'] = 'other'
    seen = {}
    class Stream:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def set_types(self, types):
            seen['types'] = types
        def write_row(self, values):
            seen['values'] = values
    class CopyCursor(Cursor):
        def copy(self, query):
            seen['query'] = query.as_string()
            return Stream()
    class Parquet:
        def __init__(self, path):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            seen['parquet_closed'] = True
        def iter_batches(self, **kwargs):
            assert kwargs == dict(batch_size=4096, use_threads=False)
            yield SimpleNamespace(to_pylist=lambda: [row])
    monkeypatch.setattr(pq, 'ParquetFile', Parquet)
    conn = Connection({'schemas': {}}, dict(autocommit=False, options=''))
    conn.cursor = lambda: CopyCursor(conn)
    staged = dict(staging_dir=str(tmp_path), event_date_rows={'1995-07-01': 2 if fault == 'count' else 1})
    if fault:
        with pytest.raises(ValueError, match='COPY'):
            db.OpenMarts._copy(conn, SOURCE, 'nasa_http', staged)
    else:
        db.OpenMarts._copy(conn, SOURCE, 'nasa_http', staged)
        assert seen['values'][0:2] == ['nasa_http', 'event']
        assert seen['values'][8] == Decimal('1.250000')
        assert seen['types'][10] == 'jsonb'
        assert '"source_id","event_id"' in seen['query']
    assert seen['parquet_closed']


def test_lock_factory_binds_exact_partition_and_owns_connection(harness, monkeypatch):
    import lake_io
    h = harness
    bindings = []
    def lock(conn, dataset, partition, **kwargs):
        bindings.append((conn, dataset, partition, kwargs))
        conn.close()  # stand-in for lock context teardown
        return 'lock-double'
    monkeypatch.setattr(lake_io, 'PartitionLock', lock)
    with h.adapter(**h.call) as marts:
        assert marts.partition_lock() == 'lock-double'
    conn, dataset, partition, kwargs = bindings[0]
    assert conn.autocommit is True
    assert dataset == 'generalization_run' and partition == 'source_id=nasa_http'
    assert kwargs == {'_owns_conn': True}


def test_context_closes_reader_retained_by_injected_service(harness):
    h = harness
    with h.adapter(**h.call):
        opened = h.services[0]['read_connection']()
        reader = opened.__enter__()
        assert not reader.closed
    assert reader.closed
    opened.__exit__(None, None, None)


def test_g0_failed_comparison_never_yields(harness, monkeypatch):
    h = harness
    h.adapter.contracts = {'rees46': dict(CONTRACT, source_id='rees46', log_type='event')}
    h.adapter.existing_backend = object()
    h.adapter.g0_prepare = lambda **kwargs: True
    h.adapter.g0_compare = lambda **kwargs: False
    copies = []
    monkeypatch.setattr('generalization.existing_inputs.copy_existing_silver',
                        lambda *a, **kw: copies.append(kw))
    with pytest.raises(db.DemoDBHold, match='G0 full-row comparison/preservation unverified'):
        with h.adapter(source_id='rees46', output=h.root, backend=None, staged=None):
            pytest.fail('must not yield')
    assert copies[0]['schema'] == SOURCE
    assert not h.services and not h.server['schemas']
    assert all(c.closed for c in h.connections)


@pytest.mark.parametrize('foreign_parent', [False, True])
def test_cleanup_verifies_index_parent_and_only_locks_tables(harness, monkeypatch, foreign_parent):
    h = harness
    def copy(*args):
        h.server['relations'] = {101: [('events', 'r', 200, 'owner', 'p'),
                                     ('events_pkey', 'i', 201, 'owner', 'p')]}
        h.server['index_parents'] = [(201, 999 if foreign_parent else 200)]
    monkeypatch.setattr(h.adapter, '_copy', copy)
    if foreign_parent:
        with pytest.raises(db.DemoDBHold, match='index parent not owned'):
            with h.adapter(**h.call):
                pass
        assert h.server['schemas']
    else:
        with h.adapter(**h.call):
            pass
        assert not h.server['schemas']
        locks = [q for c in h.connections for q, _ in c.trace if q.startswith('LOCK TABLE')]
        assert any('"events"' in lock for lock in locks)
        assert any('ACCESS SHARE' in lock and '"daily"' in lock for lock in locks)
        assert 'request_common_events' not in locks[0]
    assert all(c.closed for c in h.connections)


@pytest.mark.parametrize('fault', ['source_oid', 'candidate_oid', 'index_parent', 'unknown',
                                 'partial', 'after_lock', 'test_failure', None])
def test_creation_boundary_inventory_continuity(harness, monkeypatch, fault):
    """External connection/dbt doubles replace objects after positive boundaries."""
    h = harness

    def copy(*args):
        h.server['relations'] = {101: [('events', 'r', 200, 'owner', 'p'),
                                     ('events_pkey', 'i', 201, 'owner', 'p')], 102: []}
        h.server['index_parents'] = [(201, 200)]

    def build(*args, **kwargs):
        if fault == 'source_oid':
            h.server['relations'][101][0] = ('events', 'r', 299, 'owner', 'p')
            h.server['index_parents'] = [(201, 299)]
        h.server['relations'][102] = [('daily', 'r', 300, 'owner', 'p')]
        if fault == 'index_parent':
            h.server['relations'][102] += [('request_common_events', 'r', 301, 'owner', 'p'),
                                         ('daily_index', 'i', 302, 'owner', 'p')]
            h.server['index_parents'].append((302, 300))
        if fault == 'partial':
            raise ValueError('failed build with unknown partial inventory')
        if 'on_built' in kwargs:
            kwargs['on_built']()
        if fault == 'test_failure':
            raise ValueError('test failure after confirmed build')
        return [{'unique_id': 'test.exact', 'status': 'pass'}], ('test.exact',)

    monkeypatch.setattr(h.adapter, '_copy', copy)
    monkeypatch.setattr(h.adapter, '_dbt', build)
    execute = Cursor.execute
    def execute_with_replacement(cur, query, params=None, **kwargs):
        execute(cur, query, params, **kwargs)
        q = query if isinstance(query, str) else query.as_string()
        if fault == 'after_lock' and q.startswith('LOCK TABLE') and 'ACCESS SHARE' not in q and CANDIDATE in q:
            h.server['relations'][101][0] = ('events', 'r', 299, 'owner', 'p')
            h.server['index_parents'][0] = (201, 299)
    monkeypatch.setattr(Cursor, 'execute', execute_with_replacement)
    if fault == 'test_failure':
        with pytest.raises(ValueError, match='test failure'):
            with h.adapter(**h.call):
                pytest.fail('must not yield')
        assert not h.server['schemas']
    elif fault:
        with pytest.raises(db.DemoDBHold, match='inventory|OIDs|parent'):
            with h.adapter(**h.call):
                if fault == 'candidate_oid':
                    h.server['relations'][102][0] = ('daily', 'r', 399, 'owner', 'p')
                elif fault == 'index_parent':
                    h.server['index_parents'][-1] = (302, 301)
                elif fault == 'unknown':
                    h.server['relations'][102].append(('request_common_events', 'v', 400, 'owner', 'p'))
        assert h.server['schemas']
        assert not any(q.startswith('DROP') for c in h.connections for q, _ in c.trace)
    else:
        with h.adapter(**h.call):
            pass
        assert not h.server['schemas']
    assert all(c.closed for c in h.connections)


@pytest.mark.parametrize('field,value,message', [
    ('database', 'wrong', 'current database'), ('database_oid', 43, 'current database'),
    ('outside', True, 'outside pinned'),
    ('broad', True, 'broad read'), ('mart_oid', 399, 'pinned mart OIDs'),
    ('schema_oid', 199, 'pinned mart OIDs'),
])
def test_query_open_rechecks_live_binding_before_yield(harness, field, value, message):
    # Change only the server-double's observed identity after the bundle is built.
    h = harness
    with h.adapter(**h.call):
        read = h.services[0]['read_connection']
        if field == 'mart_oid':
            h.server['relations'][102] = [('daily', 'r', value, 'owner', 'p')]
        elif field == 'schema_oid':
            h.server['schemas'][CANDIDATE] = value
            h.server['relations'][value] = h.server['relations'][102]
        else:
            h.server[field] = value
        try:
            with pytest.raises(db.DemoDBHold, match=message):
                with read():
                    pytest.fail('invalid reader was yielded')
            assert h.connections[-1].closed and ('ROLLBACK', None) in h.connections[-1].trace
        finally:
            # Restore the double for the independently verified cleanup path.
            h.server['schemas'][CANDIDATE] = 102
            h.server['relations'][102] = [('daily', 'r', 300, 'owner', 'p')]
            h.server.pop(field, None)

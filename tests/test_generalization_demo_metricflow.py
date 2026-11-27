"""Real pinned builder/QueryService, small compiler and connection doubles only.

No database, credentials, launcher, installation or network access. The parent
owns actual offline compiler verification and launch.
"""
from contextlib import contextmanager, nullcontext
from datetime import date
from decimal import Decimal
import builtins
import json
import sys
from types import SimpleNamespace

import pytest

from generalization import demo_metricflow as binding

SCHEMA = 't2_' + 'a' * 32 + '_mart'
ROLE = 'demo_reader'
pinned_loader = binding._load_g3


def relations(sid='nasa_http', schema=SCHEMA):
    return {table: f'"{schema}"."{table}"' for table in binding._SOURCES[sid][1]}


def query(sid='nasa_http', metric='action_ratio'):
    _, _, start, end = binding._SOURCES[sid]
    return dict(source_id=sid, metric=metric, grain='day',
                dimension_filters={'action': '404'} if metric == 'action_ratio' else {},
                **{'from': start, 'to': end})


def compiled(q, statement=None):
    table = {'action_ratio': 'action_ratio', 'event_count': 'daily_activity',
             'active_users': 'mart_daily_kpi', 'net_amount': 'daily_revenue'}[q['metric']]
    return dict(sql=statement or f'SELECT event_date, MAX(ratio) FROM "{SCHEMA}"."{table}" GROUP BY event_date',
                params=[], query=q.copy(), compiler='actual_metricflow_engine_explain',
                compile_only=True, network_attempts=0)


class Cursor:
    description = (object(), object())

    def __init__(self, owner):
        self.owner = owner

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, statement, params=None):
        text = statement if isinstance(statement, str) else statement.as_string()
        self.owner.statements.append(text)
        if text.startswith('SELECT event_date') and self.owner.query_error:
            raise RuntimeError('SECRET SQL/driver failure')

    def fetchone(self):
        return self.owner.identity

    def fetchmany(self, count):
        assert count == 1001
        return self.owner.rows


class Connection:
    def __init__(self, rows=None):
        self.closed = False
        self.statements = []
        self.rows = rows if rows is not None else [(date(1995, 7, 1), Decimal('0.125000'))]
        self.identity = (ROLE, 'on', False, False, False, False, False)
        self.query_error = False
        self.nested_transactions = 0

    def transaction(self):
        self.nested_transactions += 1
        return nullcontext()

    def cursor(self):
        return Cursor(self)


@pytest.fixture
def harness(tmp_path, monkeypatch):
    # Load hash-checked real modules; only MF's external compile boundary doubles.
    modules = binding._load_g3()
    calls, lifecycle = [], []
    conn = Connection()
    response = SimpleNamespace(statement=None, evidence=None)

    def compile_query(catalog, selected, **options):
        calls.append((catalog, selected, options))
        return response.evidence or compiled(selected, response.statement)

    monkeypatch.setattr(modules['metricflow_adapter'], 'compile_metricflow_query', compile_query)
    monkeypatch.setattr(binding, '_load_g3', lambda: modules)

    @contextmanager
    def read_connection():
        lifecycle.append('enter-role-bound-read-transaction')
        try:
            yield conn
        finally:
            lifecycle.extend(['rollback', 'close'])
            conn.closed = True

    def factory(sid='nasa_http', **overrides):
        args = dict(source_id=sid, database='elp', relations=relations(sid), read_connection=read_connection,
                    read_only_role=ROLE, output=tmp_path)
        args.update(overrides)
        return binding.query_factory(**args)

    return SimpleNamespace(factory=factory, calls=calls, lifecycle=lifecycle, conn=conn,
                           response=response, modules=modules, output=tmp_path)


@pytest.mark.parametrize('sid,metric', [('nasa_http', 'action_ratio'),
                                      ('rees46', 'active_users'),
                                      ('online_retail_ii', 'net_amount')])
def test_real_builder_and_service_construct_without_opening_connection(harness, sid, metric):
    service = harness.factory(sid)
    assert isinstance(service._service, harness.modules['query_service'].QueryService)
    assert harness.lifecycle == harness.calls == []
    assert set(service.catalog['sources']) == {sid}
    assert 'schema' not in service.catalog['sources'][sid]
    assert service.validate(query(sid, metric)) == query(sid, metric)
    assert (harness.output / 'g3-metricflow/semantic/models/semantic.yml').is_file()
    profile = (harness.output / 'g3-metricflow/profiles/profiles.yml').read_text()
    assert 'port: 1' in profile and 'password: offline-unused' in profile
    assert ROLE in profile and SCHEMA in profile


def test_real_service_executes_once_under_role_and_closes_injected_context(harness):
    service = harness.factory()
    result = service.run(query())
    assert len(harness.calls) == 1
    assert harness.calls[0][2]['executable'] == str(binding.G3_MF)
    assert harness.lifecycle == ['enter-role-bound-read-transaction', 'rollback', 'close']
    assert harness.conn.closed and harness.conn.nested_transactions == 1
    assert 'SET TRANSACTION READ ONLY' in harness.conn.statements
    assert f'SET LOCAL ROLE "{ROLE}"' in harness.conn.statements
    assert "SET LOCAL statement_timeout = '10s'" in harness.conn.statements
    assert result['rows'] == [{'event_date': '1995-07-01', 'value': Decimal('0.125000')}]
    assert result['data_origin'] == 'local'
    assert len(result['query_hash']) == 64
    assert set(result) == {'query', 'rows', 'metric_definition', 'query_hash', 'data_origin',
                           'data_from', 'data_to', 'contract_version'}
    assert SCHEMA not in repr(result) and 'sql' not in result
    catalog = service.catalog
    catalog['sources']['nasa_http']['metrics'].clear()
    assert service.validate(query()) == query()  # No mutable catalog escape.


@pytest.mark.parametrize('change', [
    {'source_id': 'rees46'}, {'metric': 'object_id'}, {'grain': 'month'},
    {'from': '1995-06-30'}, {'to': '1995-07-08'},
    {'dimension_filters': {'action': '500'}}, {'sql': 'SECRET'},
])
def test_query_scope_rejected_before_compile_or_connection(harness, change):
    service = harness.factory()
    with pytest.raises(binding.DemoMetricFlowHold, match='outside demo scope'):
        service.run(dict(query(), **change))
    assert harness.calls == harness.lifecycle == []


@pytest.mark.parametrize('bad', [
    {}, relations(schema='published'), relations(schema='t2_' + 'a' * 32 + '_src'),
    {**relations(), 'events': f'"{SCHEMA}"."events"'},
    {**relations(), 'action_ratio': f'"t2_{"b" * 32}_mart"."action_ratio"'},
    {**relations(), 'action_ratio': f'{SCHEMA}.action_ratio'},
    {**relations(), 'action_ratio': f'"{SCHEMA}"."daily_activity"'},
])
def test_exact_new_schema_allowlist(harness, bad):
    with pytest.raises(binding.DemoMetricFlowHold, match='allowlist'):
        harness.factory(relations=bad)
    assert not (harness.output / 'g3-metricflow').exists()
    assert harness.calls == harness.lifecycle == []


@pytest.mark.parametrize('role', [None, 'pg_read_all_data', 'reader; RESET ROLE', 'Upper', ''])
def test_no_missing_or_operator_role(harness, role):
    with pytest.raises(binding.DemoMetricFlowHold, match='read-only role'):
        harness.factory(read_only_role=role)
    assert harness.lifecycle == []


@pytest.mark.parametrize('statement', [
    f'SELECT event_date, ratio FROM "{SCHEMA}"."nasa_http_action_ratio"',
    'SELECT event_date, ratio FROM published.action_ratio',
    'SELECT event_date, ratio FROM action_ratio',
    f'SELECT event_date, ratio FROM other_db."{SCHEMA}".action_ratio',
    f'SELECT event_date, ratio FROM "{SCHEMA}".daily_activity',
    f'SELECT event_date, ratio FROM "{SCHEMA}".action_ratio; SELECT 1',
    f'SELECT event_date, ratio INTO stolen FROM "{SCHEMA}".action_ratio',
    f'WITH x AS (DELETE FROM "{SCHEMA}".action_ratio RETURNING *) SELECT * FROM x',
    f'SELECT pg_read_file(\'/SECRET\') FROM "{SCHEMA}".action_ratio',
    f'SELECT * FROM "{SCHEMA}".action_ratio FOR UPDATE',
    f'SELECT * FROM "{SCHEMA}".action_ratio UNION SELECT * FROM other.private',
    'WITH x AS (SELECT 1) SELECT * FROM x',
])
def test_bad_compile_never_opens_connection_or_falls_back(harness, statement):
    service = harness.factory()
    harness.response.statement = statement
    with pytest.raises(binding.DemoMetricFlowHold):
        service.run(query())
    assert len(harness.calls) == 1
    assert harness.lifecycle == []


def test_resolved_cte_uses_only_exact_target():
    sql = f'WITH safe AS (SELECT event_date, ratio FROM "{SCHEMA}".action_ratio) SELECT * FROM safe'
    evidence = compiled(query(), sql)
    assert binding._check_compiled(evidence, query(), database='elp', schema=SCHEMA, table='action_ratio') is evidence


@pytest.mark.parametrize('change', [{'compiler': 'direct_query'}, {'network_attempts': 1},
                                     {'network_attempts': False}, {'compile_only': False},
                                     {'params': ['secret']}, {'query': query('rees46', 'active_users')}])
def test_compile_evidence_required_before_connection(harness, change):
    service = harness.factory()
    harness.response.evidence = dict(compiled(query()), **change)
    with pytest.raises(binding.DemoMetricFlowHold, match='evidence'):
        service.run(query())
    assert harness.lifecycle == []


@pytest.mark.parametrize('failure', ['identity', 'privileges', 'query', 'rows', 'value', 'date'])
def test_failure_closes_once_and_scrubs_private_errors(harness, failure):
    service = harness.factory()
    if failure == 'identity':
        harness.conn.identity = ('owner', 'on', False, False, False, False, False)
    elif failure == 'privileges':
        harness.conn.identity = (ROLE, 'on', True, False, False, False, False)
    elif failure == 'query':
        harness.conn.query_error = True
    elif failure == 'rows':
        harness.conn.rows *= 1001
    elif failure == 'value':
        harness.conn.rows = [(date(1995, 7, 1), 'SECRET customer id')]
    else:
        harness.conn.rows = [(date(1995, 8, 1), Decimal('0.1'))]
    with pytest.raises(binding.DemoMetricFlowHold) as error:
        service.run(query())
    assert 'SECRET' not in str(error.value) and SCHEMA not in str(error.value)
    assert harness.lifecycle == ['enter-role-bound-read-transaction', 'rollback', 'close']
    assert harness.conn.closed and len(harness.calls) == 1


def test_unclosed_context_is_terminal(harness):
    @contextmanager
    def broken():
        yield harness.conn

    service = harness.factory(read_connection=broken)
    with pytest.raises(binding.DemoMetricFlowHold):
        service.run(query())
    assert len(harness.calls) == 1


def test_pin_change_refused_before_code_execution(monkeypatch):
    monkeypatch.setitem(binding.MODULE_SHA256, 'catalog', '0' * 64)
    with pytest.raises(binding.DemoMetricFlowHold, match='source identity'):
        binding._load_g3()


def test_no_old_launcher_or_local_copied_query_modules():
    modules = binding._load_g3()
    for name, module in modules.items():
        assert module.__file__ == str(binding.G3_ROOT / 'generalization' / (name + '.py'))
    assert binding.G3_HEAD == '7ce5c86203e5ff77a4a46768a0ec69e890716680'


def test_parse_only_alias_model_and_unbound_views_are_refused(harness):
    service = harness.factory()
    model = harness.output / 'g3-metricflow/semantic/models/nasa_http_action_ratio.sql'
    assert "alias='action_ratio'" in model.read_text() and "raise_compiler_error" in model.read_text()
    harness.response.statement = f'SELECT event_date, ratio FROM "{SCHEMA}".nasa_http_action_ratio'
    with pytest.raises(binding.DemoMetricFlowHold, match='exact demo mart binding'):
        service.run(query())
    assert harness.lifecycle == []  # No view DDL, connection or direct-SQL substitute.


def test_ast_check_uses_real_g3_child_without_parent_sqlglot(monkeypatch):
    original_import = builtins.__import__
    original_popen = binding.subprocess.Popen
    launches = []

    def no_parent_sqlglot(name, *args, **kwargs):
        if name.split('.')[0] == 'sqlglot':
            pytest.fail('storage process must never import sqlglot')
        return original_import(name, *args, **kwargs)

    def tracked_popen(command, **kwargs):
        assert command[:5] == [str(binding.G3_PYTHON), '-I', '-B', '-S', '-c']
        assert command[-1] == str(binding.G3_SITE)
        assert kwargs['env'] == {'LANG': 'C.UTF-8'}
        assert kwargs['close_fds'] is True
        assert 'SELECT event_date' not in repr(command)
        process = original_popen(command, **kwargs)
        launches.append(process)
        return process

    monkeypatch.setattr(builtins, '__import__', no_parent_sqlglot)
    monkeypatch.setattr(binding.subprocess, 'Popen', tracked_popen)
    present_before = 'sqlglot' in sys.modules
    evidence = compiled(query())
    assert binding._check_compiled(evidence, query(), database='elp', schema=SCHEMA, table='action_ratio') is evidence
    assert ('sqlglot' in sys.modules) is present_before
    assert len(launches) == 1 and launches[0].returncode == 0
    assert all(stream.closed for stream in
               (launches[0].stdin, launches[0].stdout, launches[0].stderr))


def test_ast_packet_projects_only_sql_normalized_query_and_allowlist(monkeypatch):
    original_exchange = binding._ast_exchange
    packets = []

    def exchange(packet):
        packets.append(json.loads(packet))
        return original_exchange(packet)

    monkeypatch.setattr(binding, '_ast_exchange', exchange)
    evidence = dict(compiled(query()), diagnostics_dir='private-path-sentinel',
                    unrelated_metadata={'password': 'unused-test-sentinel'})
    binding._check_compiled(evidence, query(), database='elp', schema=SCHEMA, table='action_ratio')
    assert packets == [{'sql': evidence['sql'], 'query': query(),
                        'allowlist': [['elp', SCHEMA, 'action_ratio']]}]
    assert 'sentinel' not in json.dumps(packets)


@pytest.mark.parametrize('worker', [
    'import sys; sys.stdout.write("private-diagnostic-sentinel")',
    'import sys; sys.stderr.write("private-diagnostic-sentinel")',
    'import sys; sys.stdout.write("x"*4097)',
    'import sys; sys.stderr.write("x"*4097)',
    'import sys; sys.stderr.write("private-diagnostic-sentinel"); sys.exit(1)',
    'print(\'{"verdict":"private-diagnostic-sentinel"}\')',
    'print(\'{"verdict":"ok","unexpected":"private-diagnostic-sentinel"}\')',
])
def test_child_failure_or_bad_protocol_is_sanitized_and_reaped(harness, monkeypatch, capsys, worker):
    service = harness.factory()
    original_popen = binding.subprocess.Popen
    children = []

    def tracked_popen(*args, **kwargs):
        process = original_popen(*args, **kwargs)
        children.append(process)
        return process

    monkeypatch.setattr(binding, '_AST_WORKER', worker)
    monkeypatch.setattr(binding.subprocess, 'Popen', tracked_popen)
    with pytest.raises(binding.DemoMetricFlowHold, match='AST verification failed') as error:
        service.run(query())
    assert 'sentinel' not in str(error.value)
    assert capsys.readouterr() == ('', '')
    assert len(children) == 1 and children[0].poll() is not None
    assert all(stream.closed for stream in (children[0].stdin, children[0].stdout, children[0].stderr))
    assert harness.lifecycle == [] and len(harness.calls) == 1


def test_child_deadline_kills_and_reaps_before_connection(harness, monkeypatch):
    service = harness.factory()
    original_popen = binding.subprocess.Popen
    children = []

    def tracked_popen(*args, **kwargs):
        process = original_popen(*args, **kwargs)
        children.append(process)
        return process

    monkeypatch.setattr(binding, '_AST_WORKER', 'import time; time.sleep(30)')
    monkeypatch.setattr(binding, 'AST_DEADLINE_SECONDS', 0.2)
    monkeypatch.setattr(binding.subprocess, 'Popen', tracked_popen)
    with pytest.raises(binding.DemoMetricFlowHold, match='AST verification failed'):
        service.run(query())
    assert len(children) == 1 and children[0].returncode == -9
    assert harness.lifecycle == []


def test_ast_input_bound_prevents_child_launch(monkeypatch):
    def forbidden_exchange(packet):
        pytest.fail('oversized packet must not launch child')

    monkeypatch.setattr(binding, '_ast_exchange', forbidden_exchange)
    evidence = compiled(query(), 'SELECT ' + 'x' * binding.AST_MAX_INPUT)
    with pytest.raises(binding.DemoMetricFlowHold, match='input limit'):
        binding._check_compiled(evidence, query(), database='elp', schema=SCHEMA, table='action_ratio')


def test_missing_g3_runtime_has_no_in_process_fallback(harness, monkeypatch):
    service = harness.factory()

    def unavailable(*args, **kwargs):
        raise OSError('private-runtime-sentinel')

    monkeypatch.setattr(binding.subprocess, 'Popen', unavailable)
    with pytest.raises(binding.DemoMetricFlowHold, match='AST verification failed') as error:
        service.run(query())
    assert 'sentinel' not in str(error.value)
    assert harness.lifecycle == [] and len(harness.calls) == 1


def test_compiler_owned_alias_is_accepted_but_only_in_current_database(harness):
    # The real compiler emits a three-part PostgreSQL reference.
    service = harness.factory()
    harness.response.statement = f'SELECT event_date, ratio FROM "elp"."{SCHEMA}"."action_ratio"'
    assert service.run(query())['rows']


@pytest.mark.parametrize('sid,metric,table,day,scope', [
    ('rees46', 'active_users', 'mart_daily_kpi', 'session_start_date', 'final'),
    ('nasa_http', 'action_ratio', 'action_ratio', 'event_date', '404'),
    ('online_retail_ii', 'net_amount', 'daily_revenue', 'event_date', 'online_retail_ii'),
])
def test_actual_offline_compiler_through_product_service(harness, monkeypatch, sid, metric, table, day, scope):
    # Run pinned dbt parse + MetricFlow explain + the production AST gate, not a fake compile.
    adapter = harness.modules['metricflow_adapter']
    pinned_compile = pinned_loader()['metricflow_adapter'].compile_metricflow_query
    seen = []

    def capture(*args, **kwargs):
        evidence = pinned_compile(*args, **kwargs)
        seen.append(evidence)
        return evidence

    monkeypatch.setattr(adapter, 'compile_metricflow_query', capture)
    selected = query(sid, metric)
    harness.conn.rows = [(date.fromisoformat(selected['from']), Decimal('7'))]
    service = harness.factory(sid, database='demo_isolated')
    assert service.run(selected)['rows'][0]['event_date'] == selected['from']
    evidence, = seen
    assert evidence['network_attempts'] == 0 and evidence['compile_only'] is True
    sql = evidence['sql']
    assert sql in harness.conn.statements and f'"demo_isolated"."{SCHEMA}"."{table}"' in sql
    assert f"DATE_TRUNC('day', {day})" in sql
    assert all(repr(item) in sql for item in ('real', scope, selected['from'], selected['to']))
    assert harness.lifecycle == ['enter-role-bound-read-transaction', 'rollback', 'close']

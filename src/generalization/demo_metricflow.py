"""G13 binding to the existing #139 QueryService; import performs no I/O.

No launcher, credentials, DB connector, dbt execution, SQL replacement or retry.
The parent must independently verify snapshot provenance at G3_HEAD. Hashes
below enforce local identity, not upstream provenance.

The parse-only semantic project binds to the existing physical marts. It
never creates aliases in PostgreSQL or rewrites the resulting compiler SQL.
"""
from contextlib import AbstractContextManager
from copy import deepcopy
from datetime import date
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import sys
import time
import types

G3_HEAD = '7ce5c86203e5ff77a4a46768a0ec69e890716680'
G3_ROOT = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/g3-slack-live-002/src')
G3_PYTHON = Path('/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/generalization-g3-slack-candidate/.venv/bin/python')
G3_MF = G3_PYTHON.parent / 'mf'
G3_SITE = G3_PYTHON.parent.parent / 'lib/python3.13/site-packages'
AST_MAX_INPUT = 256 * 1024
AST_MAX_OUTPUT = 4096  # Both pipes combined, including unexpected diagnostics.
AST_DEADLINE_SECONDS = 5
MODULE_SHA256 = {
    'catalog': 'b400a66d37d8d99be3bddf03c06e2af49c29d741b521f7f0ed5ccdc6c91a4237',
    'metricflow_adapter': '17208e8cf337fcaa1598f465cdd0d1f6a0b297d25c6a10533473342af016f1d9',
    'query_service': '04d5d0c81bb38c911fb95b151950852aa92a6f3b2081069dfcbc02d9ac68fbfe',
}
# The G13 demo windows are deliberately narrower than the original publications.
_SOURCES = {
    'rees46': ('event', ('mart_daily_kpi', 'mart_funnel_reach', 'mart_funnel_ordered'),
               '2019-10-01', '2019-10-03'),
    'nasa_http': ('request', ('daily_activity', 'top_objects', 'action_ratio'),
                  '1995-07-01', '1995-07-07'),
    'online_retail_ii': ('transaction', ('daily_activity', 'daily_revenue', 'customer_summary'),
                         '2009-12-01', '2009-12-07'),
}
_METRIC_KEYS = ('label', 'description', 'unit', 'version', 'grains', 'dimensions', 'pattern')


class DemoMetricFlowHold(ValueError):
    """Fixed public errors; no SQL, paths, driver errors or credentials."""


def _hold(reason='query refused or failed'):
    raise DemoMetricFlowHold('HOLD: G13 MetricFlow ' + reason) from None


def _load_g3():
    """Load only three exact existing modules under a collision-free package."""
    if G3_ROOT.resolve(strict=True) != G3_ROOT:
        _hold('source identity changed')
    raw = {}
    for name, digest in MODULE_SHA256.items():
        path = G3_ROOT / 'generalization' / (name + '.py')
        raw[name] = path.read_bytes()
        if path.resolve(strict=True) != path or hashlib.sha256(raw[name]).hexdigest() != digest:
            _hold('source identity changed')
    package_name = '_g13_g3_' + G3_HEAD
    package = types.ModuleType(package_name)
    package.__path__ = []  # Never execute another package initializer/module.
    sys.modules[package_name] = package
    loaded = {}
    for name, content in raw.items():
        fullname = package_name + '.' + name
        module = types.ModuleType(fullname)
        module.__file__ = str(G3_ROOT / 'generalization' / (name + '.py'))
        module.__package__ = package_name
        sys.modules[fullname] = module
        exec(compile(content, module.__file__, 'exec'), module.__dict__)
        loaded[name] = module
    return loaded


class _OwnedReadConnection:
    """Translate QueryService.close into exactly one injected context exit.

    G3 owns a nested transaction/savepoint, while the injected context owns the
    outer transaction, rollback and physical close. Never commit the outer one.
    """
    def __init__(self, opener):
        self._context = opener()
        if not isinstance(self._context, AbstractContextManager):
            _hold('read context required')
        self._connection = self._context.__enter__()
        self._closed = False

    def transaction(self):
        return self._connection.transaction()

    def cursor(self):
        return self._connection.cursor()

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._context.__exit__(None, None, None)
        if not self._connection.closed:
            _hold('read context did not close connection')


_AST_WORKER = r'''
import sys, json, resource
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
resource.setrlimit(resource.RLIMIT_CPU, (3, 3))
resource.setrlimit(resource.RLIMIT_AS, (256*1024*1024, 256*1024*1024))
resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
def guard(event, args):
    if event.startswith(('socket.', 'subprocess.', 'os.exec', 'os.spawn')) or event == 'os.system':
        raise RuntimeError('offline AST worker')
    if event == 'import' and args[0].split('.')[0] in {'psycopg', 'psycopg2', 'pyarrow', 'slack_sdk', 'slack_bolt'}:
        raise RuntimeError('offline AST worker')
sys.addaudithook(guard)
# -S avoids executable .pth startup; only the fixed G3 site is added.
sys.path.append(sys.argv[1])

class Refused(Exception):
    pass
def refuse(code='target'):
    raise Refused(code)

def verify(packet):
    import sqlglot
    from sqlglot import exp
    from sqlglot.optimizer.scope import Scope, traverse_scope
    if set(packet) != {'sql', 'query', 'allowlist'} or len(packet['allowlist']) != 1:
        refuse()
    database, schema, table = packet['allowlist'][0]
    statements = sqlglot.parse(packet['sql'], read='postgres')
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        refuse()
    tree = statements[0]
    # A SELECT can contain writable CTEs, SELECT INTO, locks, or callable code.
    forbidden = (exp.Insert, exp.Update, exp.Delete, exp.Create, exp.Drop,
                 exp.Command, exp.Into, exp.Lock, exp.Union, exp.Intersect, exp.Except)
    if any(isinstance(node, forbidden) for node in tree.walk()):
        refuse()
    functions = {'MAX', 'MIN', 'SUM', 'COUNT', 'AVG', 'CAST', 'COALESCE',
                 'DATE_TRUNC', 'TIMESTAMP_TRUNC'}
    # sqlglot models the compiler's boolean conjunction as Func, but it is not a callable.
    if any(isinstance(node, exp.Func) and type(node) is not exp.And
           and (isinstance(node, exp.Anonymous) or node.sql_name() not in functions)
           for node in tree.walk()):
        refuse('function')
    physical = []
    for scope in traverse_scope(tree):
        for node, source in scope.selected_sources.values():
            if isinstance(source, Scope):
                continue  # Resolved CTE/subquery, not an unqualified DB relation.
            if not isinstance(source, exp.Table) or not isinstance(node, exp.Table):
                refuse()
            # A two-part name resolves in the same DB verified by the read context.
            if source.catalog not in ('', database) or source.db != schema or source.name != table:
                refuse('binding')
            physical.append((source.db, source.name))
    if not physical or set(physical) != {(schema, table)}:
        refuse()

try:
    raw = sys.stdin.buffer.read(256*1024+1)
    if len(raw) > 256*1024:
        refuse()
    verify(json.loads(raw))
    verdict = 'ok'
except Refused as error:
    verdict = error.args[0]
except Exception:
    verdict = 'failed'
# Fixed vocabulary only; SQL, parse exceptions and library diagnostics never return.
sys.stdout.write(json.dumps({'verdict': verdict}, separators=(',', ':')))
'''


def _ast_exchange(packet):
    """Bound time and both pipes; always kill/reap a failed child, never retry."""
    command = [str(G3_PYTHON), '-I', '-B', '-S', '-c', _AST_WORKER, str(G3_SITE)]
    try:
        with subprocess.Popen(command, cwd=G3_PYTHON.parent, env={'LANG': 'C.UTF-8'},
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, close_fds=True) as process:
            try:
                with selectors.DefaultSelector() as selector:
                    for stream, event in ((process.stdin, selectors.EVENT_WRITE),
                                          (process.stdout, selectors.EVENT_READ),
                                          (process.stderr, selectors.EVENT_READ)):
                        os.set_blocking(stream.fileno(), False)
                        selector.register(stream, event)
                    sent, total, stderr_size = 0, 0, 0
                    stdout = bytearray()
                    end = time.monotonic() + AST_DEADLINE_SECONDS
                    while selector.get_map():
                        left = end - time.monotonic()
                        if left <= 0:
                            raise TimeoutError
                        for key, _ in selector.select(min(left, 0.1)):
                            stream = key.fileobj
                            if stream is process.stdin:
                                sent += os.write(stream.fileno(), packet[sent:sent+65536])
                                if sent == len(packet):
                                    selector.unregister(stream)
                                    stream.close()
                            else:
                                chunk = os.read(stream.fileno(), 4096)
                                if not chunk:
                                    selector.unregister(stream)
                                total += len(chunk)
                                if total > AST_MAX_OUTPUT:
                                    raise ValueError
                                if stream is process.stdout:
                                    stdout.extend(chunk)
                                else:
                                    stderr_size += len(chunk)
                    if process.wait(timeout=max(0.001, end-time.monotonic())) != 0 or stderr_size:
                        raise ValueError
                    return bytes(stdout)
            except BaseException:
                process.kill()
                process.wait()
                raise
    except Exception:
        _hold('AST verification failed')


def _check_compiled(compiled, query, *, database, schema, table):
    """Check evidence locally and the unchanged AST in G3's sqlglot runtime.

    The storage runtime needs no sqlglot. The child receives only the compiler
    SQL, the already normalized query, and its one exact physical mart target.
    No catalog, profiles, credentials, compiler diagnostics or parent env cross.
    """
    if (not isinstance(compiled, dict)
            or compiled.get('compiler') != 'actual_metricflow_engine_explain'
            or compiled.get('compile_only') is not True
            or type(compiled.get('network_attempts')) is not int
            or compiled['network_attempts'] != 0 or compiled.get('query') != query
            or compiled.get('params') not in ([], ())):
        _hold('compile evidence invalid')
    try:
        # Reject extraneous metadata rather than serializing arbitrary caller data.
        keys = {'source_id', 'metric', 'grain', 'dimension_filters', 'from', 'to'}
        if (not isinstance(query, dict) or set(query) not in (keys, keys | {'relative_period'})
                or type(compiled['sql']) is not str):
            _hold('compile evidence invalid')
        packet = json.dumps({'sql': compiled['sql'], 'query': query,
                             'allowlist': [[database, schema, table]]}, allow_nan=False).encode('utf-8')
        if len(packet) > AST_MAX_INPUT:
            _hold('AST input limit exceeded')
        response = json.loads(_ast_exchange(packet))
        if not isinstance(response, dict) or set(response) != {'verdict'}:
            _hold('AST verification failed')
        verdict = response['verdict']
        if verdict == 'binding':
            _hold('compile target blocked: exact demo mart binding required')
        if verdict == 'function':
            _hold('compile function refused')
        if verdict == 'target':
            _hold('compile target refused')
        if verdict != 'ok':
            _hold('AST verification failed')
    except DemoMetricFlowHold:
        raise
    except Exception:
        _hold('AST verification failed')
    return compiled


class _PublicService:
    def __init__(self, service, catalog_module, source_id):
        self._service, self._catalog_module, self._source_id = service, catalog_module, source_id

    @property
    def catalog(self):
        source = self._service.catalog['sources'][self._source_id]
        public = {key: deepcopy(source[key]) for key in
                  ('date_from', 'date_to', 'contract_version', 'dimension_values')}
        public['metrics'] = {mid: {k: deepcopy(metric[k]) for k in _METRIC_KEYS}
                             for mid, metric in source['metrics'].items()}
        return {'sources': {self._source_id: public}}

    def validate(self, query):
        try:
            normalized = self._service.validate(deepcopy(query))
            source = self._service.catalog['sources'][self._source_id]
            if (normalized['source_id'] != self._source_id
                    or normalized['from'] < source['date_from']
                    or normalized['to'] > source['date_to']):
                _hold()
            return normalized
        except Exception:
            _hold('query outside demo scope')

    def parse(self, text):
        try:
            return self.validate(self._catalog_module.parse_command(self._service.catalog, text))
        except Exception:
            _hold('query outside demo scope')

    def run(self, query):
        normalized = self.validate(query)
        try:
            result = self._service.run(normalized)
            rows, seen = [], set()
            if result['query'] != normalized or len(result['rows']) > 1000:
                _hold()
            for row in result['rows']:
                day, value = row['event_date'], row['value']
                if (type(day) is not str or date.fromisoformat(day).isoformat() != day
                        or not normalized['from'] <= day <= normalized['to'] or day in seen
                        or not (value is None or type(value) is int
                                or type(value) is Decimal and value.is_finite())):
                    _hold()
                seen.add(day)
                rows.append({'event_date': day, 'value': value})
            source = self._service.catalog['sources'][self._source_id]
            return dict(query=deepcopy(normalized), rows=rows,
                        metric_definition=self.catalog['sources'][self._source_id]['metrics'][normalized['metric']],
                        query_hash=result['query_hash'], data_origin='local',
                        data_from=source['date_from'], data_to=source['date_to'],
                        contract_version=source['contract_version'])
        except DemoMetricFlowHold:
            raise
        except Exception:
            _hold()


def _bind_semantic_project(project, catalog, specs, source_id):
    """Alias parse-only nodes to physical marts and move view predicates into MF."""
    import yaml

    model_path = project / 'models/semantic.yml'
    document = yaml.safe_load(model_path.read_text(encoding='utf-8'))
    prefix = source_id + '_'
    models = {model['name']: model for model in document['semantic_models']}
    source_metrics = catalog['sources'][source_id]['metrics']
    filters = {}
    for metric in source_metrics:
        table, day, *_ = specs[source_id][1][metric]
        name = prefix + table
        if name in filters:
            continue
        secondary = ('session_scope', 'final') if source_id == 'rees46' else ('source_id', source_id)
        restrictions = (('data_origin', 'real'), secondary)
        filters[name] = ' AND '.join(
            "{{ Dimension('" + name + '__' + field + "') }} = '" + value + "'"
            for field, value in restrictions)
        model = models[name]
        model['dimensions'][0]['expr'] = day
        model['entities'][0]['expr'] = model['entities'][0]['expr'].replace('event_date', day)
        model['dimensions'].extend(dict(name=field, type='categorical') for field, _ in restrictions)
        # Never build these alias nodes: that could replace the physical mart.
        # dbt parse uses execute=False; any attempt to compile/run this model fails.
        (project / 'models' / (name + '.sql')).write_text(
            "{{ config(materialized='view', alias='" + table + "') }}\n"
            "{% if execute %}{{ exceptions.raise_compiler_error('G13 parse-only model') }}{% endif %}\n"
            'select 1\n', encoding='utf-8')
    for metric in document['metrics']:
        table = specs[source_id][1][metric['name'].removeprefix(prefix)][0]
        metric['filter'] = filters[prefix + table]
    model_path.write_text(yaml.safe_dump(document, allow_unicode=True, sort_keys=False), encoding='utf-8')


def query_factory(*, source_id, database, relations, read_connection, read_only_role, output):
    """Return a scoped real G3 service. No connection is opened at construction.

    relations is OpenMarts' exact {table: '"t2_<uuid>_mart"."table"'} map.
    output must be the parent's new owned DB work directory. Offline semantic
    generation uses a credential-free, unreachable parse profile, never the
    parent's privileged dbt profile. Actual execution uses only read_connection.
    """
    try:
        if (source_id not in _SOURCES or not callable(read_connection)
                or not isinstance(database, str) or re.fullmatch('[a-z_][a-z0-9_]{0,62}', database) is None):
            _hold('invalid binding')
        if (not isinstance(read_only_role, str)
                or re.fullmatch('[a-z_][a-z0-9_]{0,62}', read_only_role) is None
                or read_only_role.startswith('pg_')):
            _hold('existing read-only role required')
        kind, tables, start, end = _SOURCES[source_id]
        if not isinstance(relations, dict) or set(relations) != set(tables):
            _hold('exact new mart allowlist required')
        schemas = set()
        for table, relation in relations.items():
            if not isinstance(relation, str):
                _hold('exact new mart allowlist required')
            match = re.fullmatch(r'"(t2_[0-9a-f]{32}_mart)"\."' + re.escape(table) + '"', relation)
            if match is None:
                _hold('exact new mart allowlist required')
            schemas.add(match[1])
        if len(schemas) != 1:
            _hold('exact new mart allowlist required')
        schema, = schemas
        output = Path(output)
        if not output.is_absolute() or output.resolve(strict=True) != output or not output.is_dir():
            _hold('owned output required')
        modules = _load_g3()
        if not all(path.is_file() for path in (G3_PYTHON, G3_MF, G3_MF.parent / 'dbt')):
            _hold('existing G3 runtime required')
        cat, mf = modules['catalog'], modules['metricflow_adapter']
        contract = dict(source_id=source_id, log_type=kind, contract_version=1, marts=list(tables))
        publication = dict(schema=schema, tables=list(tables), date_from=start, date_to=end,
                           dimension_values={'action': ['404']} if source_id == 'nasa_http' else {})
        catalog = cat.build_catalog([contract], {source_id: publication})
        work = output / 'g3-metricflow'
        work.mkdir(mode=0o700, exist_ok=False)
        project, profiles = work / 'semantic', work / 'profiles'
        mf.generate_metricflow_project(catalog, project, database=database)
        _bind_semantic_project(project, catalog, cat.SPECS, source_id)
        profiles.mkdir(mode=0o700)
        # Only offline parse consumes this profile; it must never be connected.
        (profiles / 'profiles.yml').write_text(
            'g3_metrics:\n  target: offline\n  outputs:\n    offline:\n'
            '      type: postgres\n      host: 127.0.0.1\n      port: 1\n'
            '      user: ' + read_only_role + '\n      password: offline-unused\n'
            '      dbname: ' + database + '\n      schema: ' + schema + '\n      threads: 1\n',
            encoding='utf-8')

        def compiler(bound_catalog, query, **options):
            try:
                compiled = mf.compile_metricflow_query(bound_catalog, query, **options)
                table = cat.SPECS[source_id][1][query['metric']][0]
                return _check_compiled(compiled, query, database=database, schema=schema, table=table)
            except DemoMetricFlowHold:
                raise
            except Exception:
                _hold('offline compilation failed')

        service = modules['query_service'].QueryService(catalog,
            connection_factory=lambda: _OwnedReadConnection(read_connection),
            read_only_role=read_only_role, project_dir=project, profiles_dir=profiles,
            executable=str(G3_MF), compiler=compiler)
        return _PublicService(service, cat, source_id)
    except DemoMetricFlowHold:
        raise
    except Exception:
        _hold('binding unavailable')

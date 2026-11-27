"""Owned future G-13 PostgreSQL/dbt adapter. Importing performs no I/O.

The parent supplies credentials, an eligible existing read-only role, and the
real G3 MetricFlow query factory. This module never implements a query engine.
G0 additionally requires retained-input and full-row comparison callbacks.
"""
from contextlib import contextmanager
from decimal import Decimal, localcontext
from pathlib import Path
import json
import re
from uuid import uuid4

from psycopg import sql

from .demo_sequence import DemoMarts


class DemoDBHold(RuntimeError):
    """Closure or required execution evidence is missing; do not advance."""


def _hold(reason):
    raise DemoDBHold('HOLD: ' + reason)


class _Service:
    def __init__(self, service, source_id, alive):
        self._service, self._source_id, self._alive = service, source_id, alive

    def _check(self):
        if not self._alive():
            _hold('query context closed')

    @property
    def catalog(self):
        # Pinned G3 exposes catalog as data, not a method.
        self._check()
        return self._service.catalog

    def validate(self, query):
        self._check()
        if not isinstance(query, dict) or query.get('source_id') != self._source_id:
            raise ValueError('query must bind the current source')
        return self._service.validate(query)

    def run(self, query):
        self.validate(query)
        return self._service.run(query)


class OpenMarts:
    """Keyword-only callable for demo_sequence.run_local_demo(open_marts=...).

    query_factory(*, source_id, database, relations, read_connection, read_only_role, output)
    must return
    the existing G3 QueryService using MetricFlow. read_connection() yields a
    bounded transaction after SET LOCAL ROLE; the factory must use this opener.
    metricflow_bound=True is the parent's explicit attestation that this is
    the real MF binding with the previously verified role, not a SQL substitute.
    No service results are consumed here: the parent owns the bridge/rendering.

    g0_prepare(*, connection, source_schema, reader_id) supplies verified retained
    context/OWNED_INPUTS after copy_existing_silver. g0_compare(*, read_connection,
    candidate_schema, marts) must return True only on full-row baseline equality
    and preservation. Neither callback has a permissive default.
    """
    def __init__(self, *, settings, contracts, baseline_dbt_dir, dbt_executable,
                 query_factory=None, read_only_role=None, metricflow_bound=False,
                 existing_backend=None, g0_prepare=None, g0_compare=None,
                 connect=None, capture_dbt=None, id_factory=None):
        self.settings = dict(settings)
        self.contracts = contracts
        self.baseline = Path(baseline_dbt_dir)
        self.dbt = str(dbt_executable)
        self.query_factory = query_factory
        self.role = read_only_role
        self.metricflow_bound = metricflow_bound
        self.existing_backend = existing_backend
        self.g0_prepare, self.g0_compare = g0_prepare, g0_compare
        if connect is None:
            from psycopg import connect
        if capture_dbt is None:
            from ingest.stage2_day_run import _capture_dbt as capture_dbt
        self.connect, self.capture = connect, capture_dbt
        self.new_id = id_factory or (lambda: uuid4().hex)

    def _connection(self, tag, *, read=False, autocommit=False):
        return self.connect(**self.settings, autocommit=autocommit,
                            application_name=tag,
                            options=('-c statement_timeout=60000 -c lock_timeout=1000 '
                                     '-c idle_in_transaction_session_timeout=60000 '
                                     '-c timezone=UTC -c max_parallel_workers_per_gather=0'
                                     + (' -c default_transaction_read_only=on' if read else '')))

    @contextmanager
    def _read(self, tag, *, role=False, database=None, database_oid=None, mart_pins=()):
        conn = self._connection(tag, read=True)
        try:
            with conn.cursor() as cur:
                cur.execute('SET TRANSACTION READ ONLY')
                if role:
                    cur.execute('SELECT rolname, rolsuper, rolbypassrls, rolcreaterole, rolcreatedb, rolreplication '
                                'FROM pg_catalog.pg_roles WHERE rolname=%s AND rolname<>current_user',
                                (self.role,))
                    if cur.fetchone() != (self.role, False, False, False, False, False):
                        _hold('read_only_role is not an eligible existing non-owner role')
                    cur.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(self.role)))
                    cur.execute("SELECT current_user, current_setting('transaction_read_only'), datname, oid "
                                "FROM pg_catalog.pg_database WHERE datname=current_database()")
                    identity = cur.fetchone()
                    if (not identity or identity[:3] != (self.role, 'on', database)
                            or (database_oid is not None and identity[3] != database_oid)):
                        _hold('read_only_role or current database activation unverified')
                    cur.execute('SET LOCAL search_path TO pg_catalog')
                    # Do not inherit broad read access or consume unrelated user relations.
                    cur.execute("SELECT pg_has_role(current_user, 'pg_read_all_data', 'USAGE') OR "
                                "pg_has_role(current_user, 'pg_read_all_data', 'SET')")
                    if cur.fetchone() != (False,):
                        _hold('read_only_role has broad read membership')
                    for schema, table, schema_oid, relation_oid in mart_pins:
                        cur.execute(sql.SQL('LOCK TABLE ONLY {} IN ACCESS SHARE MODE').format(
                            sql.Identifier(schema, table)))
                        # Check OIDs while the tables are locked, before yielding a data cursor.
                        cur.execute("SELECT n.oid, c.oid, c.relkind, c.relpersistence, "
                                    "NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhparent=c.oid), "
                                    "has_schema_privilege(n.oid, 'USAGE'), has_table_privilege(c.oid, 'SELECT'), "
                                    "has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'), "
                                    "has_schema_privilege(n.oid, 'CREATE') "
                                    "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                                    "WHERE n.nspname=%s AND c.relname=%s", (schema, table))
                        if cur.fetchone() != (schema_oid, relation_oid, 'r', 'p', True, True, True, False, False):
                            _hold('read_only_role lacks SELECT-only access to pinned mart OIDs')
                    cur.execute("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c "
                                "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                                "WHERE n.nspname <> 'information_schema' AND left(n.nspname,3)<>'pg_' "
                                "AND NOT (c.oid=ANY(%s::oid[])) AND has_schema_privilege(n.oid,'USAGE') "
                                "AND CASE WHEN c.relkind='S' THEN has_sequence_privilege(c.oid,'SELECT,USAGE') "
                                "WHEN c.relkind IN ('r','p','v','m','f') THEN has_any_column_privilege(c.oid,'SELECT') "
                                "ELSE false END)", ([row[3] for row in mart_pins],))
                    if cur.fetchone() != (False,):
                        _hold('read_only_role can read outside pinned demo marts')
            yield conn
        finally:
            try:
                if not conn.closed:
                    conn.rollback()
            finally:
                conn.close()

    @contextmanager
    def __call__(self, *, source_id, output, backend, staged):
        from ingest.stage2_day_run import _write_transaction, _Hold
        from ingest.pg_publish import _MARKER, _schema_identities
        from .generate import generate_project
        from .existing_inputs import copy_existing_silver

        if source_id not in ('rees46', 'nasa_http', 'online_retail_ii'):
            raise ValueError('unsupported demo source')
        if not self.role or self.role.startswith('pg_'):
            _hold('missing existing admissible read_only_role')
        if not callable(self.query_factory) or self.metricflow_bound is not True:
            _hold('missing verified G3 MetricFlow query_factory binding')
        if source_id == 'rees46' and (self.existing_backend is None or
                not callable(self.g0_prepare) or not callable(self.g0_compare)):
            _hold('missing G0 retained-input/full-row comparison guard; G0 closure/PASS unverified')
        contract = self.contracts[source_id]
        if contract.get('source_id') != source_id:
            raise ValueError('contract source mismatch')
        if source_id == 'rees46':
            if backend is not None or staged is not None:
                raise ValueError('G0 requires retained inputs only')
        else:
            self._staging(source_id, output, backend, staged)
        database = self.settings.get('dbname')
        if not isinstance(database, str) or re.fullmatch('[a-z_][a-z0-9_]{0,62}', database) is None:
            _hold('explicit demo database required')
        token = self.new_id()
        if not isinstance(token, str) or not re.fullmatch('[0-9a-f]{32}', token):
            raise ValueError('new ID must be 32 lowercase hex digits')
        tag = 'elp_s3_' + token
        source, candidate = 't2_' + token + '_src', 't2_' + token + '_mart'
        work = Path(output) / ('db-' + token)
        work.mkdir(mode=0o700, exist_ok=False)
        created, owner, uncertain, alive = {}, None, False, False
        owned, pending, observed = {}, {}, {}
        resources = []
        with (work / 'ownership.jsonl').open('x', encoding='utf-8') as journal:
            journal.write(json.dumps({'source_id': source_id, 'schemas': [source, candidate],
                                      'status': 'unconfirmed'}) + '\n')
        conn = self._connection(tag + '_source')
        try:
            # Reject an ineligible role before any schema writes.
            with self._read(tag + '_admission', role=True, database=database):
                pass
            with _write_transaction(conn) as cur:
                cur.execute('SELECT current_user')
                owner, = cur.fetchone()
                cur.execute('SELECT datname, oid FROM pg_catalog.pg_database WHERE datname=current_database()')
                identity = cur.fetchone()
                if not identity or identity[0] != database or type(identity[1]) is not int or identity[1] <= 0:
                    _hold('source connection database identity unverified')
                database_oid = identity[1]
                for name in (source, candidate):
                    cur.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(name)))
                    cur.execute(sql.SQL('COMMENT ON SCHEMA {} IS {}').format(
                        sql.Identifier(name), sql.Literal(_MARKER)))
                    cur.execute('SELECT oid FROM pg_catalog.pg_namespace WHERE nspname=%s', (name,))
                    pending[name], = cur.fetchone()
                _schema_identities(cur, pending, owner, source)
                initial = self._inventory(cur, pending, owner, source, contract)
                observed = initial
                if any(relations for relations, _ in initial.values()):
                    _hold('creation inventory is not empty')
            created.update(pending)
            owned.update(initial)
            with (work / 'ownership.jsonl').open('a', encoding='utf-8') as journal:
                journal.write(json.dumps({'schemas': created, 'owner': owner, 'marker': _MARKER,
                                          'status': 'schema_commit_confirmed'}) + '\n')
            with _write_transaction(conn) as cur:
                if source_id == 'rees46':
                    copy_existing_silver(conn, self.existing_backend, schema=source, reader_id=tag)
                    if self.g0_prepare(connection=conn, source_schema=source, reader_id=tag) is not True:
                        _hold('G0 retained-input guard failed')
                else:
                    self._copy(conn, source, source_id, staged)
                loaded = self._inventory(cur, created, owner, source, contract)
                observed = loaded
                if loaded[candidate] != owned[candidate]:
                    _hold('candidate inventory changed during source creation')
            owned.update(loaded)

            def retain_boundary(status):
                with (work / 'ownership.jsonl').open('a', encoding='utf-8') as journal:
                    journal.write(json.dumps({'status': status, 'inventory': owned}) + '\n')

            retain_boundary('source_commit_confirmed')

            def on_built():
                with self._read(tag + '_built') as reader:
                    with reader.cursor() as cur:
                        built = self._inventory(cur, created, owner, source, contract)
                if built[source] != owned[source] or any(
                        built[candidate][0].get(name) != relation
                        for name, relation in owned[candidate][0].items()):
                    _hold('build inventory changed previously owned identities')
                owned.update(built)
                retain_boundary('dbt_build_confirmed')

            project = work / 'project'
            generation = generate_project(contract, project, baseline_dbt_dir=self.baseline,
                                          source_schema=source,
                                          source_table='silver_existing' if source_id == 'rees46' else 'events')
            nodes, expected = self._dbt(work, project, source, candidate, tag, contract,
                                        on_built=on_built)
            relations = tuple((candidate, name) for name in generation['marts'])
            if not relations or any(owned[candidate][0].get(table, (None,))[0] != 'r' for _, table in relations):
                _hold('built physical demo mart OIDs unavailable')
            mart_pins = tuple((schema, table, created[schema], owned[schema][0][table][1])
                             for schema, table in relations)
            with self._read(tag + '_role', role=True, database=database,
                            database_oid=database_oid, mart_pins=mart_pins):
                pass
            if source_id == 'rees46':
                if self.g0_compare(read_connection=lambda: self._read(tag + '_compare'),
                                   candidate_schema=candidate, marts=tuple(generation['marts'])) is not True:
                    _hold('G0 full-row comparison/preservation unverified')
            else:
                self._export(tag, candidate, generation, project, staged)
            alive = True

            @contextmanager
            def read_connection():
                if not alive:
                    _hold('query context closed')
                with self._read(tag + '_query', role=True, database=database,
                            database_oid=database_oid, mart_pins=mart_pins) as reader:
                    resources.append(reader)
                    yield reader

            def partition_lock():
                if not alive or source_id == 'rees46':
                    _hold('partition lock unavailable for this context')
                from lake_io import PartitionLock
                from .request_pipeline import DATASET
                lock_conn = self._connection(tag + '_lock', autocommit=True)
                resources.append(lock_conn)
                return PartitionLock(lock_conn, DATASET, 'source_id=' + source_id, _owns_conn=True)

            service = self.query_factory(source_id=source_id, database=database, relations=dict(relations_by_name(relations)),
                                         read_connection=read_connection, read_only_role=self.role, output=work)
            if not isinstance(getattr(service, 'catalog', None), dict) or any(
                    not callable(getattr(service, name, None)) for name in ('validate', 'run')):
                _hold('G3 QueryService catalog/validate/run interface missing')
            yield DemoMarts(nodes, expected, partition_lock, _Service(service, source_id, lambda: alive))
        except _Hold as exc:
            uncertain = exc.phase in ('commit', 'rollback', 'dbt_reap', 'dbt_sessions')
            if uncertain:
                with (work / 'ownership.jsonl').open('a', encoding='utf-8') as journal:
                    journal.write(json.dumps({'status': 'unknown', 'phase': exc.phase,
                                              'schemas': created, 'pending_schemas': pending,
                                              'inventory': owned, 'pending_inventory': observed}) + '\n')
            if exc.phase == 'commit':
                _hold('unknown COMMIT outcome; preserve owned schemas for explicit recovery')
            if uncertain:
                _hold(exc.phase + ' closure unverified; preserve owned schemas for explicit recovery')
            raise
        finally:
            alive = False
            try:
                failures = []
                for resource in resources:
                    if resource.closed:
                        continue
                    try:
                        resource.rollback()
                    except BaseException as error:
                        failures.append(error)
                    finally:
                        try:
                            resource.close()
                        except BaseException as error:
                            failures.append(error)
                if failures:
                    _hold('query/lock connection closure unverified')
                # Never infer rollback success from an unknown COMMIT response.
                if not uncertain:
                    conn.rollback()
                    if created:
                        try:
                            self._cleanup(conn, created, owner, source, candidate, contract, owned)
                        except _Hold as exc:
                            with (work / 'ownership.jsonl').open('a', encoding='utf-8') as journal:
                                journal.write(json.dumps({'status': 'unknown', 'phase': 'cleanup_' + exc.phase,
                                                          'schemas': created, 'inventory': owned}) + '\n')
                            _hold('cleanup ' + exc.phase + ' unverified; explicit recovery required')
                    with self._read(tag + '_absence') as reader:
                        with reader.cursor() as cur:
                            cur.execute('SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname=ANY(%s)',
                                        ([source, candidate],))
                            if cur.fetchall():
                                _hold('owned schema absence unverified')
            finally:
                conn.close()

    @staticmethod
    def _staging(source_id, output, backend, staged):
        if backend is None or not isinstance(staged, dict):
            raise ValueError('isolated staging required')
        stage = Path(staged['staging_dir']).resolve(strict=True)
        if (not stage.is_relative_to(Path(output).resolve(strict=True)) or
                Path(backend.root).resolve() != Path(output).resolve() / 'lake' or
                staged.get('source_id') != source_id or
                type(staged.get('silver_rows')) is not int or staged['silver_rows'] <= 0 or
                not staged.get('event_date_rows') or
                any(type(n) is not int or n <= 0 for n in staged['event_date_rows'].values()) or
                sum(staged['event_date_rows'].values()) != staged['silver_rows']):
            raise ValueError('isolated staging identity/count mismatch')
        for day in staged['event_date_rows']:
            from datetime import date
            if date.fromisoformat(day).isoformat() != day:
                raise ValueError('invalid staging date')
            path = stage / 'silver' / (day + '.parquet')
            if not path.resolve(strict=True).is_relative_to(stage):
                raise ValueError('staging file escapes source output')

    @staticmethod
    def _copy(conn, schema, source_id, staged):
        import pyarrow.parquet as pq
        from psycopg.types.json import Jsonb
        columns = ('source_id', 'event_id', 'event_ts_utc', 'event_date', 'actor_id',
                   'session_key', 'action', 'object_id', 'amount', 'quantity',
                   'attributes_json', 'quality_flags', 'data_origin')
        types = ['text', 'text', 'timestamptz', 'date', 'text', 'text', 'text', 'text',
                 'numeric', 'numeric', 'jsonb', 'text[]', 'text']
        with conn.cursor() as cur:
            cur.execute(sql.SQL('CREATE TABLE {} (source_id text, event_id text PRIMARY KEY, '
                'event_ts_utc timestamptz, event_date date, actor_id text, session_key text, '
                'action text, object_id text, amount numeric, quantity numeric, attributes_json jsonb, '
                'quality_flags text[], data_origin text)').format(sql.Identifier(schema, 'events')))
            with cur.copy(sql.SQL('COPY {} ({}) FROM STDIN (FORMAT BINARY)').format(
                    sql.Identifier(schema, 'events'), sql.SQL(',').join(map(sql.Identifier, columns)))) as stream:
                stream.set_types(types)
                for day, expected in staged['event_date_rows'].items():
                    count = 0
                    with pq.ParquetFile(Path(staged['staging_dir']) / 'silver' / (day + '.parquet')) as parquet:
                        for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
                            for row in batch.to_pylist():
                                if (row['source_id'] != source_id or row['data_origin'] != 'real' or
                                        str(row['event_date']) != day):
                                    raise ValueError('COPY source/day/real mismatch')
                                values = [row[c] for c in columns]
                                values[10] = Jsonb(json.loads(values[10]))
                                stream.write_row(values)
                                count += 1
                    if count != expected:
                        raise ValueError('COPY row count mismatch')

    def _dbt(self, work, project, source, candidate, tag, contract, *, on_built=None):
        from ingest.stage2_day_run import _PROFILE, _PG_OPTIONS
        profiles = work / 'profiles'
        profiles.mkdir(mode=0o700)
        (profiles / 'profiles.yml').write_text(_PROFILE, encoding='utf-8')
        # Keep full UUID schema IDs; the existing session guard accepts a 16-hex dbt tag.
        dbt_tag = tag[:len('elp_s3_') + 16] + '_dbt'
        env = {'LANG': 'C.UTF-8', 'TMPDIR': str(work), 'DO_NOT_TRACK': '1',
               'DBT_SEND_ANONYMOUS_USAGE_STATS': 'false',
               'PGOPTIONS': _PG_OPTIONS + ' -c timezone=UTC -c application_name=' + dbt_tag,
               'DBT_STAGE2_FIXTURE_SCHEMA': candidate,
               'DBT_STAGE2_FIXTURE_PORT': str(self.settings['port']),
               'DBT_STAGE2_FIXTURE_SSLMODE': self.settings['sslmode'],
               'ELP_STAGE3_DBT_CLIENT_TIMEOUT_SECONDS': '1800',
               'ELP_STAGE3_DBT_APPLICATION_NAME': dbt_tag}
        for key, field in [('HOST', 'host'), ('DB', 'dbname'), ('ROLE', 'user'), ('PASSWORD', 'password')]:
            env['DBT_ENV_SECRET_STAGE2_' + key] = self.settings[field]
        variables = {'g0_owned_schema': source, 'stage2_processed_date': '2019-10-03',
                     'stage2_range_end_date': '2019-10-31', 'stage3_ordered_funnel_execution': True}
        results = {}
        for command in ('run', 'test'):
            target = work / command
            argv = [self.dbt, '--no-use-colors', '--log-format', 'json', command,
                    '--project-dir', str(project), '--profiles-dir', str(profiles),
                    '--profile', 'stage2_fixture', '--target-path', str(target),
                    '--log-path', str(profiles / 'logs'), '--vars', json.dumps(variables)]
            evidence = {}
            try:
                code = self.capture(argv, profiles, env, {'stdout': bytearray(), 'stderr': bytearray()}, evidence)
            except BaseException as error:
                with (work / 'ownership.jsonl').open('a', encoding='utf-8') as journal:
                    journal.write(json.dumps({'status': 'dbt_exception', 'command': command,
                                              'child_reaped': evidence.get('child_reaped') is True,
                                              'owned_pg_sessions_absent': evidence.get('owned_pg_sessions_absent') is True}) + '\n')
                if not (evidence.get('child_reaped') is True and
                        evidence.get('owned_pg_sessions_absent') is True):
                    from ingest.stage2_day_run import _Hold
                    raise _Hold('dbt_reap', error) from None
                raise
            with (work / 'ownership.jsonl').open('a', encoding='utf-8') as journal:
                journal.write(json.dumps({'status': 'dbt_returned', 'command': command, 'code': code,
                                          'child_reaped': evidence.get('child_reaped') is True,
                                          'owned_pg_sessions_absent': evidence.get('owned_pg_sessions_absent') is True}) + '\n')
            if (evidence.get('child_reaped') is not True or
                    evidence.get('owned_pg_sessions_absent') is not True):
                from ingest.stage2_day_run import _Hold
                raise _Hold('dbt_reap', RuntimeError('child/session closure unverified'))
            if code != 0:
                _hold('dbt failure or child closure unverified')
            results[command] = json.loads((target / 'run_results.json').read_text())['results']
            if not results[command] or any(n['status'] != ('success' if command == 'run' else 'pass')
                                           for n in results[command]):
                _hold('dbt run/test did not all pass')
            if command == 'run' and on_built is not None:
                run_manifest = json.loads((target / 'manifest.json').read_text())['nodes']
                models = {k: n['name'] for k, n in run_manifest.items() if n['resource_type'] == 'model'}
                common = {'event': {'g0_common_events', 'g0_compat_events'},
                          'request': {'request_common_events'}, 'transaction': {'transaction_common_events'}}
                run_ids = [n['unique_id'] for n in results[command]]
                if (set(models.values()) != set(contract['marts']) | common[contract['log_type']] or
                        len(run_ids) != len(set(run_ids)) or set(run_ids) != set(models)):
                    _hold('dbt exact run set mismatch')
                on_built()
        manifest = json.loads((work / 'test' / 'manifest.json').read_text())['nodes']
        models = {n['name'] for n in manifest.values() if n['resource_type'] == 'model'}
        common = {'event': {'g0_common_events', 'g0_compat_events'},
                  'request': {'request_common_events'}, 'transaction': {'transaction_common_events'}}
        if models != set(contract['marts']) | common[contract['log_type']]:
            _hold('dbt model set mismatch')
        expected = tuple(sorted(k for k, n in manifest.items() if n['resource_type'] == 'test'))
        nodes = [{k: n[k] for k in ('unique_id', 'status')} for n in results['test']]
        actual = [n['unique_id'] for n in nodes]
        if not expected or len(actual) != len(set(actual)) or set(actual) != set(expected):
            _hold('dbt exact test set mismatch')
        run_ids = [n['unique_id'] for n in results['run']]
        expected_models = {k for k, n in manifest.items() if n['resource_type'] == 'model'}
        if len(run_ids) != len(set(run_ids)) or set(run_ids) != expected_models:
            _hold('dbt exact run set mismatch')
        return nodes, expected

    def _export(self, tag, candidate, generation, project, staged):
        import pyarrow as pa
        import pyarrow.parquet as pq
        stage = Path(staged['staging_dir'])
        destination = stage / 'marts'
        destination.mkdir(mode=0o700, exist_ok=False)
        retail = staged['source_id'] == 'online_retail_ii'
        # Preserve the source-specific Arrow numeric types from the proven exporters.
        types = {25: pa.string(), 1043: pa.string(), 1082: pa.date32(), 20: pa.int64(),
                 23: pa.int32(), 1700: pa.decimal256(76, 38) if retail else pa.decimal128(38, 6),
                 1184: pa.timestamp('us', tz='UTC')}
        with self._read(tag + '_export') as reader:
            for name in generation['marts']:
                with reader.cursor(name='export_' + name) as cur:
                    cur.execute(sql.SQL('SELECT * FROM {}').format(sql.Identifier(candidate, name)))
                    # Named cursors expose the result metadata after the first fetch.
                    batch = cur.fetchmany(4096)
                    columns = [d.name for d in cur.description]
                    if set(columns) & {'host', 'ip', 'actor_id', 'Customer ID'}:
                        _hold('private columns in mart export')
                    schema = pa.schema([(d.name, types[d.type_code]) for d in cur.description])
                    if not retail or name == 'daily_activity':
                        expected = {'event_count': staged['silver_rows']}
                    elif name == 'daily_revenue':
                        expected = {'net_amount': Decimal(staged['signed_amount_sum']),
                                    'cancel_amount': Decimal(staged['signed_cancellation_amount_sum'])}
                    elif name == 'customer_summary':
                        expected = {'net_amount': Decimal(staged['known_customer_signed_amount_sum'])}
                    else:
                        _hold('retail mart reconciliation undefined')
                    totals = dict.fromkeys(expected, 0)
                    with pq.ParquetWriter(destination / (name + '.parquet'), schema, compression='zstd') as writer:
                        while batch:
                            rows = [dict(zip(columns, r)) for r in batch]
                            if any(r['source_id'] != staged['source_id'] or r['data_origin'] != 'real' for r in rows):
                                _hold('mart source/real mismatch')
                            with localcontext() as context:
                                context.prec = 100  # Sum exact Retail decimals across export batches.
                                for key in totals:
                                    totals[key] += sum(r[key] for r in rows)
                            writer.write_table(pa.Table.from_pylist(rows, schema=schema))
                            batch = cur.fetchmany(4096)
                    if totals != expected:
                        _hold('mart totals do not reconcile to isolated staging')
        for name in ('generation-manifest.json', 'metrics.yml'):
            with (stage / name).open('x', encoding='utf-8') as stream:
                stream.write((project / name).read_text())

    @staticmethod
    def _inventory(cur, created, owner, source, contract):
        from ingest.stage2_day_run import _relations
        from ingest.pg_publish import _schema_identities
        from .generate import OWNED_INPUTS
        _schema_identities(cur, created, owner, '')
        allow_source = ({'silver_existing', 'silver_d20191001', 'silver_d20191002', 'silver_d20191003',
                         *OWNED_INPUTS} if contract['source_id'] == 'rees46' else {'events'})
        common = {'event': {'g0_common_events', 'g0_compat_events'},
                  'request': {'request_common_events'}, 'transaction': {'transaction_common_events'}}
        allow_candidate = set(contract['marts']) | common[contract['log_type']]
        inventory = {}
        for name, oid in created.items():
            relations = _relations(cur, oid)
            allow = allow_source if name == source else allow_candidate
            objects = {t: r for t, r in relations.items() if r[0] != 'i'}
            if not objects.keys() <= allow or any(kind not in ('r', 'v', 'i') or who != owner or persistence != 'p'
                    for kind, _, who, persistence in relations.values()):
                _hold('cleanup relation inventory not owned/allowlisted')
            indexes = {r[1] for r in relations.values() if r[0] == 'i'}
            tables = {r[1] for r in relations.values() if r[0] == 'r'}
            parents = {}
            if indexes:
                cur.execute('SELECT indexrelid, indrelid FROM pg_catalog.pg_index '
                            'WHERE indexrelid=ANY(%s::oid[])', (list(indexes),))
                parents = dict(cur.fetchall())
                if parents.keys() != indexes or not set(parents.values()) <= tables:
                    _hold('cleanup index parent not owned')
            inventory[name] = (relations, parents)
        return inventory

    @staticmethod
    def _cleanup(conn, created, owner, source, candidate, contract, owned=None):
        from ingest.stage2_day_run import _write_transaction
        if owned is None or owned.keys() != created.keys():
            _hold('cleanup creation inventory unknown')
        with _write_transaction(conn) as cur:
            if OpenMarts._inventory(cur, created, owner, source, contract) != owned:
                _hold('cleanup relation OIDs/index parent inventory changed')
            for name, (relations, _) in owned.items():
                # Locking a G0 mapping view would also lock its public inputs.
                tables = sorted(t for t, r in relations.items() if r[0] == 'r')
                if tables:
                    cur.execute(sql.SQL('LOCK TABLE {} IN ACCESS EXCLUSIVE MODE').format(
                        sql.SQL(',').join(sql.Identifier(name, table) for table in tables)))
            # Verify every schema and index attachment before the first DROP.
            if OpenMarts._inventory(cur, created, owner, source, contract) != owned:
                _hold('cleanup relation OIDs/index parent inventory changed')
            for name in (candidate, source):
                relations, _ = owned[name]
                for kind, command in [('v', 'VIEW'), ('r', 'TABLE')]:
                    names = [t for t, r in relations.items() if r[0] == kind]
                    if names:
                        cur.execute(sql.SQL('DROP ' + command + ' {} RESTRICT').format(
                            sql.SQL(',').join(sql.Identifier(name, t) for t in sorted(names))))
                cur.execute(sql.SQL('DROP SCHEMA {} RESTRICT').format(sql.Identifier(name)))


def relations_by_name(relations):
    """Fully qualified, quoted relation allowlist for the injected MF binding."""
    return ((table, sql.Identifier(schema, table).as_string()) for schema, table in relations)

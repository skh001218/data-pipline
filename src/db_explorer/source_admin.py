"""Administrator-only source sessions, using the installation's pinned transport."""

from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
import json
from secrets import token_urlsafe
from threading import Lock
from time import monotonic

import psycopg
from psycopg.rows import tuple_row

from .admission import Rejected
from .source_jobs import SourceJobs, read_collection_status
from .source_probe import ProbeFailure, SourceProbeError, _ROLE, probe_postgres
from .source_store import CredentialError


_TABLES = """
SELECT n.nspname::text, c.relname::text, greatest(c.reltuples, 0)::bigint,
       EXISTS (SELECT 1 FROM pg_publication_tables p
          WHERE p.schemaname = n.nspname AND p.tablename = c.relname)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r','p') AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
  AND has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT')
ORDER BY n.nspname, c.relname LIMIT 501
"""


@dataclass(frozen=True)
class Probe:
    owner: bytes
    expires: float
    target: object
    username: str = field(repr=False)
    password: str = field(repr=False)
    objects: tuple = ()


class SourceAdmin:
    def __init__(self, registry, connector, *, store=None, load_root=None, clock=monotonic):
        self._targets = tuple(registry.resolve(row['id']) for row in registry.public_connections()
                              if row['tab'] == 'operational' and row['engine'] == 'postgresql')
        self._connect = connector
        self._store = store
        self._clock = clock
        self._probes = {}
        self._lock = Lock()
        self._jobs = None
        if store is not None and load_root is not None:
            self._jobs = SourceJobs(self, store, load_root, clock=clock)

    def close(self):
        if self._jobs is not None:
            self._jobs.close()
        with self._lock:
            self._probes.clear()

    @staticmethod
    def _owner(token):
        return sha256(token.encode('ascii')).digest()

    def _prune(self, now):
        for key in [key for key, probe in self._probes.items() if probe.expires <= now]:
            self._probes.pop(key)

    def revoke(self, token):
        owner = self._owner(token)
        with self._lock:
            for key in [key for key, probe in self._probes.items() if probe.owner == owner]:
                self._probes.pop(key)

    def reap(self):
        with self._lock:
            self._prune(self._clock())

    def _get(self, payload, token):
        key = payload.get('probeId')
        if type(key) is not str or len(key) > 100:
            return None
        with self._lock:
            self._prune(self._clock())
            probe = self._probes.get(key)
            return probe if probe and probe.owner == self._owner(token) else None

    def _source_version(self, payload):
        source_id, base_version = payload.get('sourceId'), payload.get('baseVersion')
        if (type(source_id) is not str or not 1 <= len(source_id) <= 64
                or type(base_version) is not int or base_version < 1):
            return 400, {'code': 'invalid_request'}
        version = self._store.get(source_id)
        if version is None:
            return 404, {'code': 'source_missing'}
        if base_version != version.version:
            return 409, {'code': 'version_conflict'}
        return 200, version

    def _retained_connection(self, config):
        target = next((target for target in self._targets if target.id == config.get('target_id')), None)
        username = config.get('username')
        if target is None or not username:
            raise Rejected('connection_failed')
        return target, username

    def _retained_probe(self, version, token):
        target, username = self._retained_connection(version.config)
        password = self._store.get_collection_credential(version.source_id, version.version)
        if password is None:
            raise Rejected('connection_failed')
        objects, _, _, _ = self._catalog(target, username, password)
        return Probe(self._owner(token), self._clock(), target, username, password, objects)

    def __call__(self, method, route, actor, token, payload):
        retained = method == 'POST' and route in {
            '/api/admin/sources/change', '/api/admin/sources/validate',
            '/api/admin/sources/discover', '/api/admin/sources/inspect',
        } and ('sourceId' in payload or 'action' in payload)
        try:
            if self._jobs is not None:
                if method == 'GET' and route.startswith('/api/admin/sources/job/'):
                    return self._jobs.read_job(route.rsplit('/', 1)[-1])
                if method == 'POST' and route == '/api/admin/sources/validate':
                    return self._jobs.validate(payload, token)
                if method == 'POST' and route == '/api/admin/sources/connect':
                    return self._jobs.start(payload, actor, token)
                if method == 'POST' and route == '/api/admin/sources/change':
                    return self._jobs.start(payload, actor, token, change=True)
            if method == 'GET' and route == '/api/admin/sources' and self._store is not None:
                return 200, {'sources': [self._display(version) for version in self._store.latest()]}
            if method == 'GET' and route.startswith('/api/admin/sources/history/') and self._store is not None:
                source_id = route.rsplit('/', 1)[-1]
                history = self._store.history(source_id)
                if not history:
                    return 404, {'error': 'source_missing'}
                return 200, {'versions': [{'version': v.version, 'createdAt': v.created_at,
                    'actor': v.actor, 'sha256': v.config_sha256,
                    'action': v.config.get('action', 'connect')} for v in history]}
            if method == 'POST' and route.endswith('/probe') and payload.keys() == {'connection'}:
                return self._probe(payload['connection'], token)
            if method == 'POST' and route.endswith(('/discover', '/inspect')):
                is_inspect = route.endswith('/inspect')
                fields = payload.keys() - ({'objectIds'} if is_inspect else set())
                if is_inspect and 'objectIds' not in payload:
                    return 400, {'code': 'invalid_request'}
                if fields == {'probeId'}:
                    probe = self._get(payload, token)
                    if probe is None:
                        return 404, {'code': 'probe_expired'}
                elif fields == {'sourceId', 'baseVersion'} and self._store is not None:
                    status, version = self._source_version(payload)
                    if status != 200:
                        return status, version
                    probe = self._retained_probe(version, token)
                    status, response = (self._inspect(probe, payload['objectIds']) if is_inspect
                                        else (200, {'objects': probe.objects}))
                    latest_status, latest = self._source_version(payload)
                    return (status, response) if latest_status == 200 else (latest_status, latest)
                else:
                    return 400, {'code': 'invalid_request'}
                if not is_inspect:
                    return 200, {'objects': probe.objects}
                return self._inspect(probe, payload['objectIds'])
        except Rejected as err:
            reason = str(err)
            if reason not in {'read_only_required', 'permission_denied',
                              'connection_failed', 'timeout', 'catalog_limit'}:
                reason = 'connection_failed'
            return 422, {'code' if retained else 'error': reason}
        except SourceProbeError as err:
            if retained and err.reason in (ProbeFailure.WRITER_ROLE, ProbeFailure.SELECT_REQUIRED):
                return 422, {'code': 'permission_denied'}
            return 422, {'code' if retained else 'error': err.reason.value}
        except CredentialError:
            return 422, {'code': 'connection_failed'}
        except psycopg.Error:
            # Driver exceptions can embed private connection details.
            return (422, {'code': 'connection_failed'}) if retained else (422, {'error': 'catalog_query_failed'})
        return 503, {'error': 'not_configured'}

    def _display(self, version):
        config = version.config
        fields = ('objectId', 'schema', 'name', 'mode', 'keyColumn', 'timeColumn')
        tables = [{key: table.get(key) for key in fields} for table in config.get('tables', [])]
        stopped = [{key: table[key] for key in ('schema', 'name')} for table in config.get('stoppedTables', [])]
        # Do not serialize the private configuration or any credential properties.
        state, collection = read_collection_status(self._store, version)
        status = config.get('status', 'connecting')
        return {'id': version.source_id, 'name': config.get('name', version.source_id),
                'latestVersion': version.version, 'status': status if status == 'suspended' else state or status,
                'cdcCapability': config.get('cdcCapability', 'unknown'), 'tables': tables, 'stoppedTables': stopped,
                **collection}

    def _probe(self, value, token):
        if type(value) is not dict or value.keys() not in (
            {'engine', 'host', 'port', 'database', 'username', 'password', 'tls'},
            {'engine', 'host', 'port', 'database', 'username', 'password', 'tls', 'name'},
        ):
            return 400, {'error': 'invalid_request'}
        if value['engine'] not in ('postgres', 'postgresql') or type(value['port']) is not int:
            return 400, {'error': 'invalid_request'}
        username, password = value['username'], value['password']
        if any(type(text) is not str or not text or len(text) > limit or '\x00' in text
               for text, limit in ((username, 128), (password, 1024))):
            return 400, {'error': 'invalid_request'}
        tls = {'require': 'verify-full', 'verify-full': 'verify-full', 'disable': 'disable'}.get(value['tls']) if isinstance(value['tls'], str) else None
        matches = [t for t in self._targets if (t.host, t.port, t.database, t.tls)
                   == (value['host'], value['port'], value['database'], tls)]
        if len(matches) != 1:
            return 422, {'error': 'unregistered_target'}
        target = matches[0]
        objects, wal, replication, warnings = self._catalog(target, username, password)
        if not objects:
            return 422, {'error': 'no_readable_tables'}
        probe_id = token_urlsafe(24)
        with self._lock:
            now = self._clock()
            self._prune(now)
            if len(self._probes) >= 32:
                return 429, {'error': 'probe_limit'}
            self._probes[probe_id] = Probe(self._owner(token), now + 300, target, username, password, objects)
        return 200, {'probeId': probe_id, 'walLevel': wal, 'replication': replication,
                     **({'warnings': list(warnings)} if warnings else {}),
                     'cdcCapability': 'supported' if any(o['cdc'] for o in objects) else 'unsupported'}

    def _catalog(self, target, username, password):
        with closing(self._connect(target, username, password)) as lease:
            warnings = getattr(lease, 'warnings', ())
            connection = lease.connection
            with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
                cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
                cursor.execute('SET LOCAL search_path = pg_catalog, pg_temp')
                writer, replication, wal = cursor.execute(_ROLE).fetchone()
                if writer:
                    raise SourceProbeError(ProbeFailure.WRITER_ROLE)
                rows = cursor.execute(_TABLES).fetchall()
                if len(rows) > 500:
                    raise Rejected('catalog_limit')
        objects = tuple({'id': sha256(json.dumps([schema, name]).encode()).hexdigest()[:32],
                         'schema': schema, 'name': name, 'kind': 'table',
                         'estimatedRows': estimate, 'cdc': wal == 'logical' and replication and published}
                        for schema, name, estimate, published in rows)
        return objects, wal, replication, warnings

    def _inspect(self, probe, ids):
        if type(ids) is not list or not 1 <= len(ids) <= 20 or any(type(x) is not str for x in ids):
            return 400, {'code': 'invalid_request'}
        objects = {item['id']: item for item in probe.objects}
        if len(ids) != len(set(ids)) or not set(ids) <= objects.keys():
            return 422, {'code': 'unknown_table'}
        output = []
        with closing(self._connect(probe.target, probe.username, probe.password)) as lease:
            for key in ids:
                item = objects[key]
                result = probe_postgres(lease.connection, item['schema'], item['name'])
                output.append({**item, 'columns': [{'name': c.name, 'type': c.data_type, 'nullable': c.nullable}
                                                   for c in result.columns],
                               'primaryKey': result.primary_key, 'uniqueKeys': result.unique_keys,
                               'timeColumns': result.time_columns,
                               'foreignKeys': [{'columns': fk.columns, 'schema': fk.referenced_schema,
                                               'table': fk.referenced_table, 'referencedColumns': fk.referenced_columns}
                                              for fk in result.foreign_keys],
                               'cdc': result.replication.prerequisites_met})
        return 200, {'objects': output}

"""Session-bound DB admission; connectors are chosen only by the installation."""

from collections.abc import Mapping
from threading import Lock

from db_explorer.connections import Connections
from db_explorer.targets import UnknownTargetError


class Rejected(Exception):
    """A connector rejection with a public, non-sensitive reason."""


_REASONS = {'read_only_required': 403, 'permission_denied': 403,
            'connection_failed': 503, 'timeout': 504}
_GET = '/api/explorer/connections'
_CONNECT = '/api/explorer/connect'
_READ = '/api/explorer/read'
_QUERY = '/api/explorer/query'
MAX_QUERY_LENGTH = 8192
_READ_REASONS = {**_REASONS, 'invalid_request': 400, 'invalid_object_id': 400, 'invalid_limit': 400,
                 'invalid_sort': 400, 'invalid_filter': 400, 'unknown_operation': 404, 'object_not_found': 404,
                 'object_changed': 409, 'preview_unavailable': 422, 'stats_unavailable': 422,
                 'definition_unavailable': 422, 'relationships_unavailable': 422, 'invalid_mask': 422,
                 'exact_count_unavailable': 422}


def current_source_scope(callback):
    """Snapshot active, loaded sources as installed target IDs to table pairs."""
    try:
        scope = callback()
        if isinstance(scope, Mapping):
            snapshot = {}
            for target_id, pairs in scope.items():
                if type(target_id) is not str or not isinstance(pairs, (tuple, list, set, frozenset)):
                    continue
                pairs = tuple(pairs)
                if pairs and all(type(pair) is tuple and len(pair) == 2 and
                                 all(type(name) is str and name and '\x00' not in name for name in pair)
                                 for pair in pairs):
                    snapshot[target_id] = frozenset(pairs)
            return snapshot
    except Exception:
        # A failed scope lookup grants no visibility and can contain internal diagnostics.
        pass
    return {}


class Admission:
    def __init__(self, store, registry, connector, reader=None, *, query_runner=None, query_targets=None,
                 query_relations=None, current_scope=None):
        self.store = store
        self.registry = registry
        self.connector = connector
        self.reader = reader
        self.query_runner = query_runner
        self.query_targets = query_targets
        self.query_relations = query_relations
        self.current_scope = current_scope
        self.leases = Connections()
        self._lock = Lock()
        self._connecting = set()

    def dispatch(self, method, route, session, token, payload):
        if not session or session['role'] != 'user':
            return 403, {'error': 'forbidden'}, []
        if method == 'GET' and route == _GET:
            connections = self.registry.public_connections()
            empty_operational = False
            if self.current_scope is not None:
                scope = current_source_scope(self.current_scope)
                has_installed_operational = any(row['tab'] == 'operational' for row in connections)
                # Published marts have independent installation bindings and read policies.
                connections = [row for row in connections if row['tab'] != 'operational' or row['id'] in scope]
                empty_operational = has_installed_operational and not any(
                    row['tab'] == 'operational' for row in connections)
            body = {'connections': connections}
            if empty_operational:
                # Convey the applicable setup gate without exposing any inactive target IDs or names.
                # A scoped lookup failure also exposes no active source, so do not claim why it failed.
                body['operationalStatus'] = 'no_active_source'
            return 200, body, []
        if method == 'POST' and route == _READ:
            return self._read(session, token, payload)
        if method == 'POST' and route == _QUERY:
            return self._query(session, token, payload)
        if method != 'POST' or route != _CONNECT:
            return 404, {'error': 'not_found'}, []
        if type(payload) is not dict or payload.keys() != {'id', 'username', 'password'}:
            return 400, {'error': 'invalid_request'}, []
        if any(type(payload[key]) is not str or not 1 <= len(payload[key]) <= limit
               or not payload[key].isprintable()
               for key, limit in (('username', 256), ('password', 1024))):
            return 400, {'error': 'invalid_request'}, []
        try:
            target, tables = self._resolve(payload['id'])
        except UnknownTargetError:
            return 404, {'error': 'unknown_target'}, []
        subject = session['email']
        key = self.store.session_key(token)
        if key is None or not self.store.user_session_active(key):
            return 403, {'error': 'forbidden'}, []
        with self._lock:
            if subject in self._connecting:
                return 409, {'error': 'connection_busy'}, []
            self._connecting.add(subject)
        try:
            if not self._scope_matches(target, tables):
                return 404, {'error': 'unknown_target'}, []
            try:
                handle = self.connector(target, payload['username'], payload['password'])
            except Rejected as error:
                reason = str(error)
                if reason not in _REASONS:
                    reason = 'connection_failed'
                return _REASONS[reason], {'error': reason}, []
            except Exception:
                # Drivers may include credentials/addresses in their raw diagnostic text.
                return 503, {'error': 'connection_failed'}, []
            if not self._scope_matches(target, tables):
                try:
                    handle.close()
                except Exception:
                    pass
                return 404, {'error': 'unknown_target'}, []
            self.leases.replace(key, subject, target.id, handle)
            response = {'status': 'connected', 'id': target.id, 'tls': target.tls}
            if self._query_allowed(target):
                response['queryAvailable'] = True
                if self.query_relations is not None:
                    response['queryRelations'] = self.query_relations(target)
            if not self.store.user_session_active(key):
                self.leases.revoke_session(key)
                return 403, {'error': 'forbidden'}, []
            return 200, response, []
        finally:
            with self._lock:
                self._connecting.discard(subject)

    def _resolve(self, target_id):
        target = self.registry.resolve(target_id)
        tables = None
        if self.current_scope is not None and target.tab == 'operational':
            tables = current_source_scope(self.current_scope).get(target.id)
            if not tables:
                raise UnknownTargetError('unknown connection id')
        return target, tables

    def _scope_matches(self, target, tables):
        return (self.current_scope is None or target.tab != 'operational'
                or current_source_scope(self.current_scope).get(target.id) == tables)

    def _read(self, session, token, payload):
        if self.reader is None:
            return 503, {'error': 'not_configured'}, []
        if (type(payload) is not dict or payload.keys() != {'id', 'op', 'args'} or
                type(payload['op']) is not str or not 1 <= len(payload['op']) <= 40 or
                type(payload['args']) is not dict):
            return 400, {'error': 'invalid_request'}, []
        try:
            target, tables = self._resolve(payload['id'])
        except UnknownTargetError:
            return 404, {'error': 'unknown_target'}, []
        return self._run_on_lease(session, token, target, tables,
                                  lambda handle: self.reader(target, handle, payload['op'], payload['args']),
                                  _READ_REASONS)

    def _query_allowed(self, target):
        # Existing runners enforce fixed mart policies. They cannot enforce a live source table scope.
        if ((self.current_scope is not None and target.tab == 'operational')
                or self.query_runner is None or self.query_targets is None):
            return False
        try:
            return bool(self.query_targets(target))
        except Exception:
            return False

    def _query(self, session, token, payload):
        if self.query_runner is None or self.query_targets is None:
            return 404, {'error': 'not_found'}, []
        if type(payload) is not dict or payload.keys() != {'id', 'sql'}:
            return 400, {'error': 'invalid_request'}, []
        sql = payload['sql']
        if type(sql) is not str or not 1 <= len(sql) <= MAX_QUERY_LENGTH or not sql.strip():
            return 400, {'error': 'invalid_request'}, []
        try:
            target, tables = self._resolve(payload['id'])
        except UnknownTargetError:
            return 404, {'error': 'unknown_target'}, []
        if not self._query_allowed(target):
            return 404, {'error': 'not_found'}, []
        # The injected runner owns SQL policy and execution limits.
        return self._run_on_lease(session, token, target, tables,
                                  lambda handle: self.query_runner(target, handle, sql), _REASONS)

    def _run_on_lease(self, session, token, target, tables, run, reasons):
        key = self.store.session_key(token)
        if key is None or not self.store.user_session_active(key):
            return 403, {'error': 'forbidden'}, []
        subject = session['email']
        with self._lock:
            if subject in self._connecting:
                return 409, {'error': 'connection_busy'}, []
            self._connecting.add(subject)
        try:
            with self.leases.borrow(key, target.id) as handle:
                if not self._scope_matches(target, tables):
                    return 404, {'error': 'unknown_target'}, []
                if handle is None:
                    return 409, {'error': 'connection_required'}, []
                try:
                    result = run(handle)
                except Rejected as error:
                    reason = str(error)
                    if reason not in reasons:
                        reason = 'connection_failed'
                    return reasons[reason], {'error': reason}, []
                except Exception:
                    return 503, {'error': 'connection_failed'}, []
            if not self.store.user_session_active(key):
                return 403, {'error': 'forbidden'}, []
            if not self._scope_matches(target, tables):
                return 404, {'error': 'unknown_target'}, []
            return 200, {'data': result}, []
        finally:
            with self._lock:
                self._connecting.discard(subject)

    def revoke_session(self, token):
        key = self.store.session_key(token)
        if key is not None:
            self.leases.revoke_session(key)

    def reap(self):
        self.leases.expire(self.store.user_session_active)

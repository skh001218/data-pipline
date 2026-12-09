"""HTTP-facing login, administrator operations and DB admission dispatch."""
from hmac import compare_digest
from http.cookies import SimpleCookie, CookieError
import re
from secrets import token_urlsafe


_SESSION = '__Host-explorer-session'
_CSRF = '__Host-explorer-csrf'
_TOKEN = re.compile(r'[A-Za-z0-9_-]{32,128}')
_POST_ROUTES = {'/api/auth/request', '/api/auth/verify', '/api/auth/logout', '/api/admin/users'}
SLACK_USER_ROUTES = frozenset({'/api/slack-users', '/api/slack-users/lookup'})
SLACK_EMAIL_ROUTE = '/api/slack-email-users'
SOURCE_POST_ROUTES = frozenset('/api/admin/sources/' + name for name in (
    'probe', 'discover', 'inspect', 'validate', 'connect', 'change',
))
_SOURCE_READ = re.compile(r'/api/admin/sources(?:/(?:history|job)/[A-Za-z0-9_-]{1,64})?')


def _cookie(name, value):
    # Cookies cannot be shadowed by a sibling path or parent domain.
    return f'{name}={value}; Path=/; Secure; HttpOnly; SameSite=Strict' + ('; Max-Age=0' if not value else '')


def _tokens(raw):
    try:
        parsed = SimpleCookie(raw or '')
    except CookieError:
        return '', ''

    def read(name):
        value = parsed[name].value if name in parsed else ''
        return value if _TOKEN.fullmatch(value) else ''

    return read(_SESSION), read(_CSRF)


def _valid_csrf(csrf, headers):
    provided = headers.get('X-CSRF-Token', '')
    return bool(csrf and _TOKEN.fullmatch(provided) and compare_digest(csrf, provided))


class AuthAPI:
    def __init__(self, store=None, enqueue=None, connections=(), admission=None, *, slack_users=None, source_admin=None,
                 user_connections_enabled=False, slack_email_users=None):
        self.store = store
        self.enqueue = enqueue
        self.admission = admission
        self.slack_users = slack_users
        self.slack_email_users = slack_email_users
        self.source_admin = source_admin
        self.user_connections_enabled = user_connections_enabled
        # Never project extra configuration fields, even when the install config grows.
        self.connections = tuple({key: row[key] for key in ('id', 'name', 'engine', 'host', 'port', 'database')}
                                 for row in connections)

    def dispatch(self, method, route, payload, headers, ip):
        token, csrf = _tokens(headers.get('Cookie'))
        session = self.store.session(token) if self.store is not None and token else None
        if method == 'GET' and route == '/api/session':
            csrf = csrf or token_urlsafe(32)
            body = {'configured': self.store is not None, 'user': session, 'csrf': csrf}
            if session and self.user_connections_enabled:
                body['userConnections'] = True
            if session and session.get('role') == 'user' and self.slack_email_users is not None:
                body['slackEmailRegistry'] = True
            return 200, body, [_cookie(_CSRF, csrf)]
        if self.store is None:
            return 503, {'error': 'not_configured'}, []
        if route == SLACK_EMAIL_ROUTE:
            if not session or session.get('role') != 'user':
                return 403, {'error': 'forbidden'}, []
            if method not in ('GET', 'POST'):
                return 405, {'error': 'not_available'}, []
            if method == 'POST' and not _valid_csrf(csrf, headers):
                return 403, {'error': 'csrf'}, []
            if self.slack_email_users is None:
                return 404, {'error': 'not_found'}, []
            # Scope to the active enrollment, never to a Slack email or client-supplied owner ID.
            subject = self.store.connection_owner(token)
            if subject is None:
                return 403, {'error': 'forbidden'}, []
            status, body = self.slack_email_users(method, subject, payload)
            return status, body, []
        if route in SLACK_USER_ROUTES:
            if self.slack_email_users is not None:
                return 404, {'error': 'not_found'}, []
            # Membership management is a company-user capability, not an
            # installation administrator capability or a database privilege.
            if not session or session.get('role') != 'user':
                return 403, {'error': 'forbidden'}, []
            if method == 'POST' and not _valid_csrf(csrf, headers):
                return 403, {'error': 'csrf'}, []
            if method != 'POST' and (method != 'GET' or route.endswith('/lookup')):
                return 405, {'error': 'not_available'}, []
            if self.slack_users is None:
                return 503, {'error': 'not_configured'}, []
            status, data = self.slack_users(method, route, session['email'], payload)
            return status, data, []
        if _SOURCE_READ.fullmatch(route) or route in SOURCE_POST_ROUTES:
            # No credentials or catalogue operations reach the wizard before
            # the installation administrator and request intent are verified.
            if self.user_connections_enabled:
                return 404, {'error': 'not_found'}, []
            if not session or session.get('role') != 'admin':
                return 403, {'error': 'forbidden'}, []
            if method == 'POST' and not _valid_csrf(csrf, headers):
                return 403, {'error': 'csrf'}, []
            if (not (method == 'GET' and _SOURCE_READ.fullmatch(route))
                    and not (method == 'POST' and route in SOURCE_POST_ROUTES)):
                return 405, {'error': 'not_available'}, []
            if method == 'POST' and type(payload) is not dict:
                return 400, {'error': 'invalid_request'}, []
            if self.source_admin is None:
                return 503, {'error': 'not_configured'}, []
            status, body = self.source_admin(method, route, session['email'], token, payload)
            return status, body, []
        if route.startswith('/api/explorer/'):
            if not session or session.get('role') != 'user':
                return 403, {'error': 'forbidden'}, []
            if method == 'POST' and not _valid_csrf(csrf, headers):
                return 403, {'error': 'csrf'}, []
            if self.admission is None:
                return 503, {'error': 'not_configured'}, []
            return self.admission.dispatch(method, route, session, token, payload)
        if method == 'POST':
            if not _valid_csrf(csrf, headers):
                return 403, {'error': 'csrf'}, []
            if route not in _POST_ROUTES or type(payload) is not dict:
                return 404, {'error': 'not_found'}, []
            keys = {'/api/auth/request': {'email'}, '/api/auth/verify': {'email', 'code'},
                    '/api/auth/logout': set(), '/api/admin/users': {'email', 'action'}}
            if payload.keys() != keys[route] or any(type(v) is not str for v in payload.values()):
                return 400, {'error': 'invalid_request'}, []
            if route == '/api/auth/request':
                self.store.request_code(payload['email'], ip, self.enqueue)
                return 202, {'status': 'accepted'}, []
            if route == '/api/auth/verify':
                result = self.store.verify_code(payload['email'], payload['code'], ip)
                if not result:
                    return 401, {'error': 'verification_failed'}, []
                if token:
                    self.store.logout(token)
                    if self.admission is not None:
                        self.admission.revoke_session(token)
                    if self.source_admin is not None:
                        self.source_admin.revoke(token)
                user = self.store.session(result)
                if user is None:
                    return 401, {'error': 'verification_failed'}, []
                csrf = token_urlsafe(32)
                return 200, {'user': user, 'csrf': csrf}, [_cookie(_SESSION, result), _cookie(_CSRF, csrf)]
            if route == '/api/auth/logout':
                if token:
                    self.store.logout(token)
                    if self.admission is not None:
                        self.admission.revoke_session(token)
                    if self.source_admin is not None:
                        self.source_admin.revoke(token)
                return 200, {'status': 'ok'}, [_cookie(_SESSION, ''), _cookie(_CSRF, '')]
        if route.startswith('/api/admin/'):
            if not session or session.get('role') != 'admin':
                return 403, {'error': 'forbidden'}, []
            if method == 'GET':
                if route == '/api/admin/users':
                    return 200, {'users': self.store.list_users(token)}, []
                if route == '/api/admin/events':
                    return 200, {'events': self.store.list_events(token)}, []
                if route == '/api/admin/connections':
                    if self.user_connections_enabled:
                        return 404, {'error': 'not_found'}, []
                    return 200, {'connections': self.connections}, []
            if method == 'POST' and route == '/api/admin/users':
                try:
                    changed = self.store.set_user(token, payload['email'], payload['action'])
                except ValueError:
                    return 400, {'error': 'invalid_request'}, []
                if changed is False:
                    return 400, {'error': 'not_changed'}, []
                if self.admission is not None and payload['action'] in ('delete', 'suspend'):
                    self.admission.reap()
                return 200, {'status': 'ok'}, []
        return 404, {'error': 'not_found'}, []

"""Exercise query admission with local auth state and an injected runner."""

from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import json
from threading import Event, Thread

import pytest

from db_explorer.admission import Admission, Rejected
from db_explorer.auth import AuthStore
from db_explorer.bootstrap import DEFAULT_WEB_ROOT, ExplorerServer, handler_for
from db_explorer.http_auth import AuthAPI
from db_explorer.targets import TargetRegistry


QUERY = '/api/explorer/query'
CONNECT = '/api/explorer/connect'
READ = '/api/explorer/read'
ADMIN = 'admin@example.test'
USER = 'reader@example.test'
SQL = 'SELECT 1 /* query transport fixture */'
RESULT = {'status': 'success', 'columns': ['value'], 'rows': [[1]]}


class Handle:
    def close(self):
        pass


class Runner:
    def __init__(self):
        self.calls = []
        self.run = lambda sql: RESULT

    def __call__(self, target, handle, sql):
        self.calls.append((target, handle, sql))
        return self.run(sql)


@pytest.fixture
def environment(tmp_path):
    clock = [1000.0]
    store = AuthStore(tmp_path / 'auth.sqlite3', admin_email=ADMIN, secret=b'local-test', clock=lambda: clock[0])

    def login(email):
        clock[0] += 60
        inbox = {}
        store.request_code(email, '127.0.0.1', inbox.__setitem__)
        token = store.verify_code(email, inbox[email], '127.0.0.1')
        assert token is not None
        return token

    admin = login(ADMIN)
    assert store.set_user(admin, USER, 'add')
    user = login(USER)
    target = dict(name='Source', engine='postgresql', tab='operational', host='source.example.test',
                  port=5432, database='source', tls='verify-full')
    registry = TargetRegistry([dict(target, id=id_) for id_ in ('source', 'other', 'denied')])
    return store, registry, clock, login, admin, user


@pytest.fixture
def transport(environment):
    store, registry, _, _, _, user = environment
    runner = Runner()
    handle = Handle()
    admission = Admission(store, registry, lambda *args: handle, lambda *args: {'catalog': []},
                          query_runner=runner, query_targets=lambda target: target.id != 'denied')
    api = AuthAPI(store, admission=admission)
    with ExplorerServer(('127.0.0.1', 0), handler_for(DEFAULT_WEB_ROOT, api)) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        thread.start()

        def request(route, payload=None, *, method='POST', token=user, csrf_header=True, send_csrf_cookie=True):
            headers = {'Content-Type': 'application/json'}
            cookies = [f'__Host-explorer-session={token}'] if token else []
            if method == 'POST':
                if send_csrf_cookie:
                    cookies.append(csrf_cookie)
                if csrf_header is True:
                    headers['X-CSRF-Token'] = csrf
                elif csrf_header:
                    headers['X-CSRF-Token'] = csrf_header
            if cookies:
                headers['Cookie'] = '; '.join(cookies)
            body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            client = HTTPConnection('127.0.0.1', server.server_port, timeout=5)
            try:
                client.request(method, route, body if method == 'POST' else None, headers=headers)
                response = client.getresponse()
                return response.status, response.headers, response.read()
            finally:
                client.close()

        try:
            status, headers, body = request('/api/session', method='GET')
            assert status == 200
            csrf = json.loads(body)['csrf']
            csrf_cookie = headers['Set-Cookie'].split(';', 1)[0]

            def post(route, payload, **kwargs):
                status, _, body = request(route, payload, **kwargs)
                return status, json.loads(body)

            yield admission, runner, handle, request, post
        finally:
            server.shutdown()
            thread.join(5)
            admission.leases.close()


def credentials(target='source'):
    return {'id': target, 'username': 'stub', 'password': 'stub'}


def query(sql=SQL, target='source'):
    return {'id': target, 'sql': sql}


def test_http_csrf_and_session_role(transport, environment):
    _, runner, handle, _, post = transport
    _, registry, _, _, admin, _ = environment
    assert post(CONNECT, credentials()) == (200, {'status': 'connected', 'id': 'source',
                                                   'tls': 'verify-full', 'queryAvailable': True})
    for token in (None, admin):
        assert post(QUERY, query(), token=token) == (403, {'error': 'forbidden'})
    for csrf_header in (False, 'x' * 43):
        assert post(QUERY, query(), csrf_header=csrf_header) == (403, {'error': 'csrf'})
    assert post(QUERY, query(), send_csrf_cookie=False) == (403, {'error': 'csrf'})
    assert runner.calls == []
    assert post(QUERY, query()) == (200, {'data': RESULT})
    assert runner.calls == [(registry.resolve('source'), handle, SQL)]


def test_disabled_defaults_and_registered_target_and_lease(transport, environment):
    admission, runner, _, _, post = transport
    store, registry, _, login, _, user = environment
    assert post(QUERY, query()) == (409, {'error': 'connection_required'})
    assert post(CONNECT, credentials())[0] == 200
    assert post(QUERY, query(target='unregistered')) == (404, {'error': 'unknown_target'})
    assert post(QUERY, query(target='other')) == (409, {'error': 'connection_required'})
    assert post(QUERY, query(), token=login(USER)) == (409, {'error': 'connection_required'})
    assert post(CONNECT, credentials('denied')) == (200, {'status': 'connected', 'id': 'denied',
                                                           'tls': 'verify-full'})
    assert post(QUERY, query(target='denied')) == (404, {'error': 'not_found'})
    admission.revoke_session(user)
    assert post(QUERY, query()) == (409, {'error': 'connection_required'})

    session = store.session(user)
    for kwargs in ({}, {'query_runner': runner}, {'query_targets': lambda target: True}):
        disabled = Admission(store, registry, lambda *args: Handle(), **kwargs)
        try:
            assert disabled.dispatch('POST', CONNECT, session, user, credentials()) == (
                200, {'status': 'connected', 'id': 'source', 'tls': 'verify-full'}, [])
            assert disabled.dispatch('POST', QUERY, session, user, query()) == (404, {'error': 'not_found'}, [])
        finally:
            disabled.leases.close()
    admission.query_runner = None
    assert post(QUERY, query()) == (404, {'error': 'not_found'})
    assert runner.calls == []


def test_session_expiry_before_and_during_query(transport, environment):
    admission, runner, _, _, post = transport
    store, _, clock, login, _, user = environment
    assert post(CONNECT, credentials())[0] == 200
    session = store.session(user)
    clock[0] += 1800
    assert post(QUERY, query()) == (403, {'error': 'forbidden'})
    assert admission.dispatch('POST', QUERY, session, user, query()) == (403, {'error': 'forbidden'}, [])
    assert runner.calls == []

    user = login(USER)
    assert post(CONNECT, credentials(), token=user)[0] == 200

    def expire(sql):
        clock[0] += 1800
        return RESULT

    runner.run = expire
    assert post(QUERY, query(), token=user) == (403, {'error': 'forbidden'})
    assert len(runner.calls) == 1


def test_query_shares_email_guard_with_query_connect_and_read(transport, environment):
    _, runner, _, _, post = transport
    _, _, _, login, _, _ = environment
    second_session = login(USER)
    assert post(CONNECT, credentials())[0] == 200
    assert post(CONNECT, credentials('other'), token=second_session)[0] == 200
    entered, release = Event(), Event()

    def wait(sql):
        entered.set()
        if not release.wait(5):
            raise RuntimeError('stub timed out')
        return RESULT

    runner.run = wait
    read = {'id': 'other', 'op': 'catalog', 'args': {}}
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(post, QUERY, query())
        try:
            assert entered.wait(3)
            for route, payload in ((QUERY, query(target='other')), (CONNECT, credentials('other')), (READ, read)):
                assert post(route, payload, token=second_session) == (409, {'error': 'connection_busy'})
            assert len(runner.calls) == 1
        finally:
            release.set()
        assert pending.result() == (200, {'data': RESULT})
    assert post(READ, read, token=second_session) == (200, {'data': {'catalog': []}})


def test_http_size_exact_fields_and_sanitized_errors(transport, capsys, caplog):
    _, runner, _, request, post = transport
    assert post(CONNECT, credentials())[0] == 200
    for payload in ({'id': 'source'}, dict(query(), extra=True), query(42), query(' '), query('x' * 8193),
                    b'{"id":"source","sql":"first","sql":"second"}', b'x' * 110_000):
        assert post(QUERY, payload) == (400, {'error': 'invalid_request'})
    status, _, body = request(QUERY + '?sql=URL_QUERY_FIXTURE', query())
    assert status == 405
    assert b'URL_QUERY_FIXTURE' not in body
    assert runner.calls == []

    sql = 'SELECT 1 -- ' + '🙂' * (8192 - len('SELECT 1 -- '))
    assert post(QUERY, query(sql)) == (200, {'data': RESULT})
    assert runner.calls[-1][2] == sql

    def fail(sql):
        raise error

    runner.run = fail
    for error, expected in ((RuntimeError(SQL), (503, {'error': 'connection_failed'})),
                            (Rejected(SQL), (503, {'error': 'connection_failed'})),
                            (Rejected('timeout'), (504, {'error': 'timeout'}))):
        assert post(QUERY, query()) == expected
    runner.run = lambda sql: RESULT
    assert post(QUERY, query()) == (200, {'data': RESULT})
    assert len(runner.calls) == 5
    assert capsys.readouterr() == ('', '')
    assert not caplog.records


def test_static_query_assets(transport):
    _, _, _, request, _ = transport
    for name, mime in (('query_history.js', 'text/javascript'), ('query_pane.js', 'text/javascript'),
                       ('query_pane.css', 'text/css')):
        status, headers, body = request('/assets/' + name, method='GET')
        assert status == 200
        assert headers.get_content_type() == mime
        assert body == (DEFAULT_WEB_ROOT / name).read_bytes()

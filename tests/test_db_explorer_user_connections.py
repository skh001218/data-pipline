from unittest.mock import Mock

from db_explorer.admission import Admission, Rejected
from db_explorer.auth import AuthStore
from db_explorer.http_auth import AuthAPI
from db_explorer.targets import TargetRegistry
from db_explorer.user_connections import REGISTER, RESOLVE, UserConnections


ROOT = '/api/explorer/'
ADMIN, ALICE, BOB = ('admin@fixture.test', 'alice@fixture.test', 'bob@fixture.test')
FIELDS = dict(name='fixture', engine='postgresql', tab='mart', host='mart-db.local',
              port=33028, database='elp_mart', tls='disable')


def login(store, email):
    published = []
    store.request_code(email, '192.0.2.1', lambda recipient, code: published.append((recipient, code)))
    assert published[0][0] == email
    token = store.verify_code(email, published[0][1], '192.0.2.1')
    assert token
    return token


def test_account_revocation_and_new_enrollment_do_not_reuse_owner(tmp_path):
    now = [100.0]
    store = AuthStore(tmp_path / 'auth.sqlite3', admin_email=ADMIN, secret=b'fixture-auth-key', clock=lambda: now[0])
    admin = login(store, ADMIN)
    assert store.connection_owner(admin) is None
    assert store.set_user(admin, ALICE, 'add')
    token = login(store, ALICE)
    owner = store.connection_owner(token)
    assert owner and owner != ALICE
    assert store.set_user(admin, ALICE, 'suspend')
    assert store.connection_owner(token) is None
    assert store.set_user(admin, ALICE, 'enable')
    now[0] += 61
    token = login(store, ALICE)
    assert store.connection_owner(token) == owner
    assert store.set_user(admin, ALICE, 'delete')
    assert store.connection_owner(token) is None
    assert store.set_user(admin, ALICE, 'add')
    now[0] += 61
    replacement = login(store, ALICE)
    assert store.connection_owner(replacement) not in (None, owner)


def test_only_exact_installed_route_can_use_country_catalog_and_only_owner_can_read():
    registry = TargetRegistry([{'id': 'retail-mart', **FIELDS}])
    records, credentials = {}, {}

    def persist(owner, target, *, pin, ca_pem, installed_id, username, password):
        records[owner, target.id] = Mock(target=target, pin=pin, ca_pem=ca_pem, installed_id=installed_id)
        credentials[owner, target.id] = username, password

    storage = Mock()
    storage.create.side_effect = persist
    storage.get.side_effect = lambda owner, identifier: records.get((owner, identifier)) if isinstance(identifier, str) else None
    storage.list.side_effect = lambda owner: [record for (subject, _), record in records.items() if subject == owner]
    storage.credentials.side_effect = lambda owner, identifier: credentials.get((owner, identifier))
    static = Mock(side_effect=lambda *_: Mock(warnings=('public_temp_inherited', 'private diagnostic')))
    dynamic = Mock()
    user_links = UserConnections(storage, registry, {'retail-mart': '127.0.0.1'}, static, dynamic)
    auth = Mock()
    auth.session_key.side_effect = lambda token: str(token).encode()
    auth.connection_owner.side_effect = {'alice-first': 'alice', 'alice-other': 'alice', 'bob': 'bob'}.get
    read = Mock(return_value={'version': 1})
    admission = Admission(auth, registry, Mock(), read, user_connections=user_links)
    api = AuthAPI(auth, admission=admission, user_connections_enabled=True)

    def call(route, body=None, token='alice-first', role='user'):
        return admission.dispatch('GET' if body is None else 'POST', route, {'email': token, 'role': role}, token, body)[:2]

    auth.session.return_value = {'email': ADMIN, 'role': 'admin'}
    session_cookie = {'Cookie': '__Host-elp-session=' + 'T' * 43}
    # No administrative control path should invoke a DB connector.
    assert call(RESOLVE, FIELDS, role='admin')[0] == 403
    assert api.dispatch('GET', '/api/admin/sources', None, session_cookie, '192.0.2.1')[0] == 404
    assert call(ROOT + 'connections')[1]['connections'] == []
    for changes in ({'port': 33029}, {'tab': 'operational'}, {'tls': 'verify-full'}, {'database': 'other'}):
        assert call(RESOLVE, {**FIELDS, **changes}) == (403, {'error': 'destination_denied'})
    dynamic.resolve.assert_not_called()
    status, resolved = call(RESOLVE, FIELDS)
    assert status == 200 and resolved['address'] == '127.0.0.1'
    payload = {'resolutionId': resolved['resolutionId'], 'username': 'fixture_reader', 'password': 'dummy-password', 'caPem': None}
    assert call(REGISTER, payload, token='bob')[0] == 409
    assert call(REGISTER, payload, token='alice-other')[0] == 409
    static.assert_not_called()
    status, result = call(REGISTER, payload)
    identifier = result['id']
    assert status == 200 and result['warnings'] == ['public_temp_inherited']
    assert call(REGISTER, payload)[0] == 409
    assert call(ROOT + 'connections', token='bob')[1]['connections'] == []
    catalog_list = {'id': identifier, 'op': 'batch.list', 'args': {}}
    assert call(ROOT + 'read', catalog_list, token='bob')[0] == 404
    assert call(ROOT + 'connect', {'id': identifier}, token='bob')[0] == 404
    assert call(ROOT + 'connect', {'id': 'retail-mart'})[0] == 404
    assert call(ROOT + 'read', catalog_list, token='alice-other')[0] == 409
    assert call(ROOT + 'connect', {'id': identifier}, token='alice-other')[0] == 200
    assert call(ROOT + 'read', catalog_list, token='alice-other') == (200, {'data': {'version': 1}})
    assert read.call_args.args[0].id == 'retail-mart'
    assert 'dummy-password' not in repr(call(ROOT + 'connections'))
    assert call(ROOT + 'connect', {'id': identifier, 'host': 'other'})[0] == 400
    admission.leases.close()


def test_dynamic_resolution_never_dials_until_confirmed_and_failed_check_does_not_save():
    storage, dynamic = Mock(), Mock()
    dynamic.resolve.return_value = '8.8.4.4'
    dynamic.connect.side_effect = Rejected('read_only_required')
    links = UserConnections(storage, TargetRegistry([]), {}, Mock(), dynamic)
    auth = Mock()
    auth.connection_owner.return_value = 'alice'
    auth.session_key.return_value = b'fixture-session'
    admission = Admission(auth, TargetRegistry([]), Mock(), user_connections=links)
    session = {'role': 'user', 'email': ALICE}
    target = {**FIELDS, 'host': 'pg.fixture.test', 'tls': 'verify-full', 'port': 5432}
    status, ticket, _ = admission.dispatch('POST', RESOLVE, session, 'alice', target)
    assert status == 200 and ticket['address'] == dynamic.resolve.return_value
    dynamic.connect.assert_not_called()
    request = {'resolutionId': ticket['resolutionId'], 'username': 'fixture_writer', 'password': 'dummy-password', 'caPem': None}
    assert admission.dispatch('POST', REGISTER, session, 'alice', {**request, 'pin': '127.0.0.1'})[0] == 400
    assert admission.dispatch('POST', REGISTER, session, 'alice', request)[:2] == (403, {'error': 'read_only_required'})
    assert dynamic.connect.call_args.args[1] == ticket['address']
    storage.create.assert_not_called()
    admission.leases.close()

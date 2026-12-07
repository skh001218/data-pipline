from unittest.mock import Mock

import pytest

from db_explorer.http_auth import AuthAPI


ROUTE = '/api/admin/sources/probe'
TOKEN, CSRF = 's' * 32, 'c' * 32
COOKIE = f'__Host-explorer-session={TOKEN}; __Host-explorer-csrf={CSRF}'


@pytest.mark.parametrize('role,headers,error', [
    ('user', {'Cookie': COOKIE, 'X-CSRF-Token': CSRF}, 'forbidden'),
    ('admin', {}, 'forbidden'),
    ('admin', {'Cookie': COOKIE}, 'csrf'),
])
def test_rejected_source_request_does_not_reach_handler(role, headers, error):
    store = Mock()
    store.session.return_value = {'role': role, 'email': 'admin@fixture.test'}
    handler = Mock()
    result = AuthAPI(store, source_admin=handler).dispatch('POST', ROUTE, {}, headers, '127.0.0.1')
    assert result == (403, {'error': error}, [])
    handler.assert_not_called()


def test_only_authenticated_admin_dispatches_exact_route():
    store = Mock()
    store.session.return_value = {'role': 'admin', 'email': 'admin@fixture.test'}
    handler = Mock(return_value=(200, {'status': 'checked'}))
    api = AuthAPI(store, source_admin=handler)
    headers = {'Cookie': COOKIE, 'X-CSRF-Token': CSRF}
    assert api.dispatch('GET', ROUTE, None, headers, '127.0.0.1')[0] == 405
    handler.assert_not_called()
    assert api.dispatch('POST', ROUTE, {}, headers, '127.0.0.1') == (200, {'status': 'checked'}, [])
    handler.assert_called_once_with('POST', ROUTE, 'admin@fixture.test', TOKEN, {})


def test_source_directory_and_history_do_not_serialize_private_configuration(tmp_path):
    from db_explorer.source_admin import SourceAdmin
    from db_explorer.source_store import SourceStore
    from db_explorer.targets import TargetRegistry

    version_store = SourceStore(tmp_path / 'sources.sqlite3', tmp_path / 'sources.key')
    version_store.save('shop', {'name': 'Fixture', 'username': 'private-role'}, actor='admin@fixture.test',
                       expected_version=0, collection_credential='private-fixture-credential')
    v2 = version_store.save('shop', {'name': 'Fixture', 'username': 'private-role', 'action': 'suspend',
                                     'status': 'suspended'}, actor='admin@fixture.test', expected_version=1)
    handler = SourceAdmin(TargetRegistry([]), Mock(), store=version_store)
    store = Mock()
    store.session.return_value = {'role': 'admin', 'email': 'admin@fixture.test'}
    api = AuthAPI(store, source_admin=handler)
    headers = {'Cookie': COOKIE}
    status, listing, _ = api.dispatch('GET', '/api/admin/sources', None, headers, '127.0.0.1')
    assert status == 200 and [row['latestVersion'] for row in listing['sources']] == [2]
    status, history, _ = api.dispatch('GET', '/api/admin/sources/history/shop', None, headers, '127.0.0.1')
    assert status == 200 and [row['version'] for row in history['versions']] == [1, 2]
    assert history['versions'][1]['sha256'] == v2.config_sha256
    assert history['versions'][1]['action'] == 'suspend'
    assert 'private-' not in repr((listing, history))

"""Slack registry dispatch uses the same session and CSRF boundary as Explorer."""

from unittest.mock import Mock

import pytest

from db_explorer.http_auth import AuthAPI


ROUTE = '/api/slack-users'
SESSION = 'a' * 32
CSRF = 'b' * 32
HEADERS = {'Cookie': f'__Host-explorer-session={SESSION}; __Host-explorer-csrf={CSRF}',
           'X-CSRF-Token': CSRF}


@pytest.mark.parametrize('role,headers,method,route,expected', [
    ('user', {}, 'GET', ROUTE, 403),
    ('admin', HEADERS, 'GET', ROUTE, 403),
    ('admin', HEADERS, 'POST', ROUTE + '/lookup', 403),
    ('user', {'Cookie': HEADERS['Cookie']}, 'POST', ROUTE, 403),
    ('user', HEADERS, 'GET', ROUTE + '/lookup', 405),
])
def test_denied_slack_request_does_not_reach_registry(role, headers, method, route, expected):
    store = Mock()
    store.session.return_value = {'role': role, 'email': 'member@fixture.test'}
    handler = Mock()
    api = AuthAPI(store, slack_users=handler)
    assert api.dispatch(method, route, {}, headers, None)[0] == expected
    handler.assert_not_called()


def test_dispatch_uses_session_identity_and_no_install_fallback():
    store = Mock()
    store.session.return_value = {'role': 'user', 'email': 'member@fixture.test'}
    api = AuthAPI(store)
    assert api.dispatch('GET', ROUTE, None, HEADERS, None) == (503, {'error': 'not_configured'}, [])
    handler = Mock(return_value=(200, {'status': 'fixture'}))
    api = AuthAPI(store, slack_users=handler)
    payload = {'user_id': 'U123ABC'}
    assert api.dispatch('POST', ROUTE + '/lookup', payload, HEADERS, None) == (200, {'status': 'fixture'}, [])
    handler.assert_called_once_with('POST', ROUTE + '/lookup', 'member@fixture.test', payload)

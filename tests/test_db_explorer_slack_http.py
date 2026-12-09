"""Slack registry dispatch uses the same session and CSRF boundary as Explorer."""

from unittest.mock import Mock

import pytest

from db_explorer.http_auth import AuthAPI
from db_explorer.slack_email_users_api import SlackEmailUsersAPI
from db_explorer.slack_registry import SlackRegistry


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


def test_email_registration_is_owner_scoped_and_revokes_worker_access(tmp_path):
    store = Mock()
    store.session.return_value = {'role': 'user', 'email': 'member@fixture.test'}
    owner, other = 'a' * 64, 'b' * 64
    store.connection_owner.return_value = owner
    state = tmp_path / 'registry.sqlite3'
    workspace = 'TFIXTURE01'
    registry = SlackRegistry(state, workspace_id=workspace)
    worker = SlackRegistry(state, workspace_id=workspace)
    api = AuthAPI(store, slack_email_users=SlackEmailUsersAPI(registry))
    route = '/api/slack-email-users'
    email = 'slack-member@fixture.test'
    register = {'action': 'register', 'email': 'Slack-Member@Fixture.Test'}
    assert api.dispatch('GET', '/api/session', None, HEADERS, None)[1]['slackEmailRegistry'] is True
    assert api.dispatch('GET', route, None, {}, None)[0] == 403
    assert api.dispatch('POST', route, register, {'Cookie': HEADERS['Cookie']}, None)[0] == 403
    assert api.dispatch('POST', route, {**register, 'owner_subject': other}, HEADERS, None)[0] == 400
    assert api.dispatch('POST', route, register, HEADERS, None)[0] == 200
    assert worker.email_owners(email, workspace_id=workspace) == (owner,)
    assert worker.email_owners(email, workspace_id='TOTHER') == ()

    store.connection_owner.return_value = other
    assert api.dispatch('GET', route, None, HEADERS, None)[1] == {'users': []}
    revoke = {'action': 'revoke', 'email': email}
    assert api.dispatch('POST', route, revoke, HEADERS, None)[0] == 200
    assert worker.email_owners(email, workspace_id=workspace) == (owner,)

    store.connection_owner.return_value = owner
    assert api.dispatch('POST', route, revoke, HEADERS, None)[0] == 200
    assert worker.email_owners(email, workspace_id=workspace) == ()
    [row] = api.dispatch('GET', route, None, HEADERS, None)[1]['users']
    assert (row['email'], row['status']) == (email, 'revoked')
    assert row['revoked_at'] >= row['registered_at']
    assert api.dispatch('POST', ROUTE, {}, HEADERS, None)[0] == 404
    store.session.return_value['role'] = 'admin'
    assert api.dispatch('GET', route, None, HEADERS, None)[0] == 403

"""Drive installed OTP routes through a nonforwarding Resend API double."""
import json
from queue import Empty, Queue
import time
from unittest.mock import MagicMock, Mock

import pytest

from db_explorer import mail
from db_explorer.auth import AuthStore
from db_explorer.runtime_auth import configured_auth, mail_queue

ADMIN = 'owner@example.test'
READER = 'viewer@example.test'
UNLISTED = 'blocked@example.test'
IP = '192.0.2.1'


def install(tmp_path, **extra):
    key = tmp_path / 'credential'
    key.write_text('dummy-provider-credential\n')
    key.chmod(0o600)
    config = tmp_path / 'install.json'
    config.write_text(json.dumps({'admin_email': ADMIN, 'mail': {'provider': 'resend',
                                   'from_email': 'otp@example.test', 'resend_api_key_file': str(key)}, **extra}))
    return config


def test_resend_requires_explicit_roster(tmp_path):
    with pytest.raises(ValueError, match='approved_user_emails'):
        with configured_auth(install(tmp_path), tmp_path):
            pytest.fail('Resend accepted an omitted roster')


def test_resend_queue_and_http_uniform_response(tmp_path, monkeypatch):
    submitted = Queue()

    def fake_https(socket_path, context):
        assert socket_path.endswith('mail.sock') and context.check_hostname
        response = MagicMock()
        response.__enter__.return_value.status = 200
        client = Mock()
        client.getresponse.return_value = response

        def submit(method, path, data, *, headers):
            assert (method, path) == ('POST', '/emails')
            submitted.put(json.loads(data))

        client.request.side_effect = submit
        return client

    monkeypatch.setattr(mail, '_RelayHTTPSConnection', fake_https)
    config = install(tmp_path, approved_user_emails=[READER])
    with configured_auth(config, tmp_path, mail_relay=tmp_path / 'mail.sock', require_mail_relay=True) as api:
        _, session, cookies = api.dispatch('GET', '/api/session', None, {}, IP)
        headers = {'Cookie': cookies[0].split(';')[0], 'X-CSRF-Token': session['csrf']}

        def post(route, body, sender=None):
            return api.dispatch('POST', route, body, headers if sender is None else sender, IP)

        def request(email):
            return post('/api/auth/request', {'email': email})

        accepted = (202, {'status': 'accepted'}, [])
        assert request(READER) == request(UNLISTED) == request(ADMIN) == accepted
        owner = submitted.get(timeout=5)
        assert owner['to'] == [ADMIN] and set(owner) == {'from', 'to', 'subject', 'text'}
        assert len(owner['text']) == 6 and owner['text'].isascii() and owner['text'].isdigit()
        status, authenticated, auth_cookies = post('/api/auth/verify', {'email': ADMIN, 'code': owner['text']})
        assert status == 200 and authenticated['user']['role'] == 'admin'
        assert post('/api/auth/verify', {'email': ADMIN, 'code': owner['text']})[0] == 401
        admin_headers = {'Cookie': '; '.join(c.split(';')[0] for c in auth_cookies),
                         'X-CSRF-Token': authenticated['csrf']}
        assert post('/api/admin/users', {'email': UNLISTED, 'action': 'add'}, admin_headers)[0] == 400
        assert post('/api/admin/users', {'email': READER, 'action': 'add'}, admin_headers)[0] == 200
        # The first request did not send but intentionally used the same rate path.
        monkeypatch.setattr(api.store, '_clock', lambda: time.time() + 61)
        assert request(READER) == request(UNLISTED) == accepted
        reader = submitted.get(timeout=5)
        assert reader['to'] == [READER] and reader['text'].isdigit()
        assert request(READER) == accepted  # same outward result during cooldown
        with pytest.raises(Empty):
            submitted.get(timeout=0.15)


def test_worker_drops_revoked_expired_and_superseded_pending_jobs(tmp_path):
    clock = Mock(return_value=1000.0)
    store = AuthStore(tmp_path / 'auth.sqlite3', admin_email=ADMIN, secret=b'fixture-auth-key',
                      approved_user_emails=[READER], clock=clock)
    issue = Mock()
    store.request_code(ADMIN, IP, issue)
    actor = store.verify_code(ADMIN, issue.call_args.args[1], IP)
    assert isinstance(actor, str)
    assert store.set_user(actor, READER, 'add')
    store.request_code(READER, IP, issue)
    revoked = issue.call_args.args
    assert store.set_user(actor, READER, 'suspend')
    clock.return_value = 1061.0
    store.request_code(ADMIN, IP, issue)
    superseded = issue.call_args.args
    clock.return_value = 1122.0
    store.request_code(ADMIN, IP, issue)
    expired = issue.call_args.args
    clock.return_value = 1722.0
    store.request_code(ADMIN, IP, issue)
    current = issue.call_args.args
    sender = Mock()
    with mail_queue(store, sender) as enqueue:
        for job in (revoked, superseded, expired, current):
            enqueue(*job)
    sender.send_code.assert_called_once_with(*current)


def test_roster_change_invalidates_preexisting_session_and_blocks_mail(tmp_path):
    path = tmp_path / 'auth.sqlite3'
    setup = {'admin_email': ADMIN, 'secret': b'fixture-auth-key'}
    original = AuthStore(path, **setup)
    request = Mock()
    original.request_code(ADMIN, IP, request)
    token = original.verify_code(ADMIN, request.call_args.args[1], IP)
    assert isinstance(token, str)
    assert original.set_user(token, READER, 'add')
    original.request_code(READER, IP, request)
    session = original.verify_code(READER, request.call_args.args[1], IP)
    assert session is not None
    constrained = AuthStore(path, **setup, approved_user_emails=[])
    assert constrained.session(session) is None
    request.reset_mock()
    constrained.request_code(READER, IP, request)
    request.assert_not_called()

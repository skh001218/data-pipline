"""Run the real Slack user pane and permission gate with only local doubles."""

import base64
from hashlib import sha256
import json
from pathlib import Path
import ssl
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.request import urlopen
from unittest.mock import patch

from playwright.sync_api import expect, sync_playwright

from db_explorer.bootstrap import DEFAULT_WEB_ROOT, secure_server
from db_explorer.runtime_auth import configured_auth
from db_explorer.slack_registry import SlackDirectoryUser, SlackRegistry
from nl_mart.slack_registry_gate import registry_gate
from nl_mart.slack_user_gate import Denial, DenialReason, RequestKind, SlackRequest


ADMIN, FIRST, SECOND = 'admin@fixture.test', 'one@fixture.test', 'two@fixture.test'
TEAM, CHANNEL = 'T00000001', 'C00000001'
USER, OTHER, BOT, DELETED, WRONG = ('U00000001', 'U00000002', 'U00000003', 'U00000004', 'U00000005')


def directory(user_id):
    if user_id not in {USER, BOT, DELETED, WRONG}:
        return None
    return SlackDirectoryUser(user_id, 'T00000002' if user_id == WRONG else TEAM,
                              '합성 사용자', user_id == BOT, user_id == DELETED)


def session(store, email):
    inbox = {}
    store.request_code(email, '127.0.0.1', inbox.__setitem__)
    token = store.verify_code(email, inbox[email], '127.0.0.1')
    assert token is not None
    return token


def browser_checks(browser, url, tokens, registry):
    errors = []

    def open_page(token=None):
        context = browser.new_context()
        if token:
            context.add_cookies([dict(name='__Host-explorer-session', value=token, url=url,
                                      httpOnly=True, secure=True, sameSite='Strict')])
        page = context.new_page()
        page.set_default_timeout(5000)
        page.on('pageerror', lambda error: errors.append(str(error)))
        assert page.goto(url).status == 200
        return page

    def api(page, path='/api/slack-users', payload=None, *, csrf=True):
        return page.evaluate('''async ({path,payload,csrf}) => {
          const session = await (await fetch('/api/session')).json();
          const response = await fetch(path, payload === null ? {} : {
            method: 'POST', headers: {'Content-Type':'application/json','X-CSRF-Token':csrf ? session.csrf : ''},
            body: JSON.stringify(payload),
          });
          return [response.status, await response.json()];
        }''', dict(path=path, payload=payload, csrf=csrf))

    anon, admin, first, second = (open_page(tokens.get(email)) for email in (None, ADMIN, FIRST, SECOND))
    for page in (anon, admin):
        expect(page.get_by_role('tab', name='Slack 사용자')).to_have_count(0)
        assert api(page)[0] == 403
        assert api(page, '/api/slack-users/lookup', {'user_id': USER})[0] == 403
    assert api(first, '/api/slack-users/lookup', {'user_id': USER}, csrf=False)[0] == 403
    for invalid, status in [(BOT, 400), (DELETED, 400), (WRONG, 404), ('X00000001', 400)]:
        assert api(first, '/api/slack-users/lookup', {'user_id': invalid})[0] == status
        assert api(first, payload={'user_id': invalid, 'action': 'register', 'permission': 'query'})[0] == status
    assert api(first)[1] == {'users': [], 'changes': [], 'usage': []}

    tab = first.get_by_role('tab', name='Slack 사용자')
    tab.click()
    expect(first.get_by_role('switch', name='전문가 모드')).to_be_hidden()
    first.get_by_label('Slack 사용자 ID').fill(USER)
    first.get_by_role('button', name='사용자 확인').click()
    expect(first.get_by_text(f'합성 사용자 ({USER})')).to_be_visible()
    first.get_by_role('button', name='등록', exact=True).click()
    expect(first.get_by_role('table', name='회사 공용 사용자 목록')).to_contain_text(FIRST)
    second.get_by_role('switch', name='전문가 모드').click()
    second.get_by_role('tab', name='Slack 사용자').click()
    expect(second.get_by_role('table', name='회사 공용 사용자 목록')).to_contain_text(USER)
    assert api(second)[1] == api(first)[1]
    print('PASS F-37/F-42 Chromium HTTPS: lookup and registration, invalid/bot/deleted/foreign rejection, shared members, admin denial and CSRF.', flush=True)

    gate = registry_gate(registry, event_workspace_id=TEAM, allowed_channels=[CHANNEL])
    calls = []
    def run(user_id, kind, *, owner=None, prepare=None, channel=CHANNEL, publish=None):
        return gate.run(SlackRequest(user_id, channel, kind, owner), prepare=prepare,
                        execute=lambda: calls.append('db') or 'result fixture', publish=publish)

    def denied(result):
        assert isinstance(result, Denial), result
        return result.reason

    def prepare():
        calls.append('llm')

    assert denied(run(OTHER, RequestKind.QUERY, prepare=prepare)) is DenialReason.UNREGISTERED
    assert denied(run(USER, RequestKind.CREATE, prepare=prepare)) is DenialReason.NO_PERMISSION
    assert denied(run(USER, RequestKind.APPROVAL, owner=USER, prepare=prepare)) is DenialReason.NO_PERMISSION
    assert denied(run(USER, RequestKind.QUERY, channel='C00000002', prepare=prepare)) is DenialReason.OUTSIDE_CHANNEL
    assert calls == []
    assert run(USER, RequestKind.QUERY) == 'result fixture'
    second.get_by_label(f'{USER} 권한', exact=True).select_option('query_create')
    second.get_by_role('button', name=f'{USER} 권한 변경').click()
    expect(second.get_by_role('table', name='회사 공용 사용자 목록')).to_contain_text(SECOND)
    assert denied(run(USER, RequestKind.APPROVAL, owner=OTHER)) is DenialReason.NOT_REQUESTER
    assert run(USER, RequestKind.APPROVAL, owner=USER) == 'result fixture'
    assert calls == ['db', 'db']

    def revoke():
        calls.append('llm')
        assert api(second, payload={'user_id': USER, 'action': 'suspend'})[0] == 200

    assert denied(run(USER, RequestKind.CREATE, prepare=revoke)) is DenialReason.SUSPENDED
    assert calls == ['db', 'db', 'llm']
    assert denied(run(USER, RequestKind.QUERY, prepare=prepare)) is DenialReason.SUSPENDED
    assert api(second, payload={'user_id': USER, 'action': 'resume'})[0] == 200

    def suspend_during_execution():
        calls.append('db')
        assert api(second, payload={'user_id': USER, 'action': 'suspend'})[0] == 200
        return 'unpublished fixture'

    result = gate.run(SlackRequest(USER, CHANNEL, RequestKind.CREATE), execute=suspend_during_execution,
                      publish=lambda _: calls.append('publish'))
    assert isinstance(result, Denial) and result.reason is DenialReason.SUSPENDED
    assert calls == ['db', 'db', 'llm', 'db']
    assert api(second, payload={'user_id': USER, 'action': 'delete'})[0] == 200
    view = api(first)[1]
    assert view['users'] == [] and view['changes'][0]['actor'] == SECOND
    assert {'unregistered', 'suspended', 'permission_denied', 'channel_not_allowed', None} <= {x['reason'] for x in view['usage']}
    assert all(set(x) == {'time', 'user_id', 'channel_id', 'kind', 'result', 'reason'} for x in view['usage'])
    assert 'result fixture' not in json.dumps(view)
    first.get_by_role('button', name='새로고침', exact=True).click()
    expect(first.get_by_role('table', name='변경 기록')).to_contain_text(SECOND)
    usage = first.get_by_role('table', name='사용 기록')
    for label in ('처리', '거부', '미등록', '허용 채널 밖', '권한 없음'):
        expect(usage).to_contain_text(label)
    expect(usage).not_to_contain_text('result fixture')
    assert not errors, errors
    print('PASS F-38–F-41 shared SQLite gate: zero denied callbacks, current permissions, owner confirmation, execution/publish revocation and metadata-only audit.', flush=True)


def main():
    with TemporaryDirectory(prefix='dbx-slack-') as scratch:
        root = Path(scratch)
        cert, key = root / 'cert.pem', root / 'key.pem'
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                        '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1',
                        '-keyout', str(key), '-out', str(cert)], check=True, capture_output=True)
        config = root / 'install.json'
        config.write_text(json.dumps({'connections': [], 'admin_email': ADMIN, 'mail': {'test': True},
                                      'slack_workspace_id': TEAM}))
        with patch('db_explorer.runtime_auth.build_mailer'), configured_auth(config, root, slack_directory=directory) as app:
            store = app.store
            assert store is not None
            admin = session(store, ADMIN)
            for email in (FIRST, SECOND):
                assert store.set_user(admin, email, 'add')
            tokens = {ADMIN: admin, FIRST: session(store, FIRST), SECOND: session(store, SECOND)}
            # A separately instantiated gate reads the same registry database,
            # just as a worker process would. No Slack bot/token is used.
            registry = SlackRegistry(root / 'slack-users.sqlite3', workspace_id=TEAM)
            with secure_server('127.0.0.1', 0, DEFAULT_WEB_ROOT, cert, key, app) as server:
                thread = Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    url = f'https://127.0.0.1:{server.server_port}/'
                    with urlopen(url + 'healthz', context=ssl.create_default_context(cafile=str(cert)), timeout=4) as response:
                        assert response.status == 200
                    pem = subprocess.check_output(['openssl', 'x509', '-in', str(cert), '-pubkey', '-noout'])
                    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=pem)
                    pin = base64.b64encode(sha256(der).digest()).decode()
                    with sync_playwright() as runtime:
                        browser = runtime.chromium.launch(args=[f'--ignore-certificate-errors-spki-list={pin}'])
                        try:
                            browser_checks(browser, url, tokens, registry)
                        finally:
                            browser.close()
                finally:
                    server.shutdown()
                    thread.join(5)


if __name__ == '__main__':
    main()

"""Exercise real Chromium, HTTPS handlers and SQLite using a private mail sink."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
from queue import Queue
from secrets import token_urlsafe
import ssl
import subprocess
from http.client import HTTPSConnection
from tempfile import TemporaryDirectory
from threading import Thread
from unittest.mock import patch

from playwright.sync_api import expect, sync_playwright

from db_explorer.admission import Rejected
from db_explorer.bootstrap import DEFAULT_WEB_ROOT, secure_server
from db_explorer.runtime_auth import configured_auth


ADMIN = 'admin@example.test'
USER = 'reader@example.test'
MISSING = 'missing@example.test'


def verify(cert, key, scratch, output):
    received = Queue()
    marker = token_urlsafe(24)
    admitted = []

    class Handle:
        closed = False

        def close(self):
            self.closed = True

    def connector(target, username, password):
        assert target.id == 'source' and password == marker
        if username == 'writer':
            raise Rejected('read_only_required')
        if username == 'failed':
            raise RuntimeError(password)
        handle = Handle()
        admitted.append(handle)
        return handle

    class Sink:
        def send_code(self, email, code):
            received.put((email, code))

    with TemporaryDirectory(dir=scratch) as private:
        directory = Path(private)
        config = directory / 'install.json'
        config.write_text(json.dumps({'admin_email': ADMIN, 'mail': {'test': True}, 'connections': [
            {'id': 'source', 'engine': 'postgresql', 'name': 'Source', 'host': 'source.test',
             'port': 5432, 'database': 'fixture', 'tab': 'operational', 'tls': 'verify-full'}]}))
        with patch('db_explorer.runtime_auth.build_mailer', return_value=Sink()), configured_auth(config, private, connector=connector) as api:
            with secure_server('127.0.0.1', 0, DEFAULT_WEB_ROOT, cert, key, api) as server:
                thread = Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    client = HTTPSConnection('127.0.0.1', server.server_port,
                                             context=ssl.create_default_context(cafile=str(cert)), timeout=3)
                    try:
                        client.request('GET', '/healthz')
                        assert client.getresponse().status == 200
                    finally:
                        client.close()
                    pem = subprocess.check_output(['openssl', 'x509', '-in', str(cert), '-pubkey', '-noout'])
                    der = subprocess.check_output(['openssl', 'pkey', '-pubin', '-outform', 'DER'], input=pem)
                    pin = base64.b64encode(hashlib.sha256(der).digest()).decode('ascii')
                    login_flow(f'https://127.0.0.1:{server.server_port}/', received, output, pin, marker, admitted)
                finally:
                    server.shutdown()
                    thread.join(5)
        assert all(marker.encode() not in path.read_bytes() for path in directory.iterdir() if path.is_file())
    print('PASS Chromium HTTPS: admin login, scoped management, registered user login, logout, revocation, uniform unknown-email response, no delivery to unknown/suspended/deleted accounts')
    print('PASS Chromium HTTPS admission with connector double: admin and unknown ID denied, writer refused, driver failure redacted, session handle closed on suspension; no test credential in local state or browser storage')


def login_flow(url, received, output, pin, marker, admitted):
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(args=[f'--ignore-certificate-errors-spki-list={pin}'])
        admin = browser.new_context().new_page()
        reader = browser.new_context().new_page()
        errors = []
        for page in (admin, reader):
            page.set_default_timeout(4000)
            page.on('pageerror', lambda error: errors.append(str(error)))
            assert page.goto(url, timeout=6000).status == 200

        def request(page, email):
            page.locator('#login-email').fill(email)
            with page.expect_response(lambda response: response.url == url + 'api/auth/request', timeout=4000) as observed:
                page.locator('#request-otp').click()
            assert observed.value.status == 202
            expect(page.locator('#otp-step')).to_be_visible()
            return page.locator('#login-availability').inner_text()

        def connect(page, values):
            return page.evaluate("""async data => {
                const {csrf} = await (await fetch('/api/session')).json();
                const response = await fetch('/api/explorer/connect', {
                    method:'POST', headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},
                    body:JSON.stringify(data)
                });
                return [response.status, await response.json()];
            }""", values)

        def verify_code(page, address):
            recipient, code = received.get(timeout=5)
            assert recipient == address
            page.locator('#login-otp').fill(code)
            page.locator('#verify-otp').click()
            expect(page.locator('#session-email')).to_contain_text(address)
            cookies = page.context.cookies()
            session = next(cookie for cookie in cookies if cookie['name'] == '__Host-explorer-session')
            assert session['httpOnly'] and session['secure'] and session['sameSite'] == 'Strict'

        generic = request(reader, MISSING)
        expect(reader.locator('#otp-step')).to_be_visible()
        reader.locator('#change-email').click()
        assert request(admin, ADMIN) == generic
        verify_code(admin, ADMIN)
        expect(admin.locator('#explorer-root')).to_be_hidden()
        credentials = {'id': 'source', 'username': 'reader', 'password': marker}
        assert connect(admin, credentials) == [403, {'error': 'forbidden'}]
        assert admin.evaluate("async () => (await fetch('/api/explorer/connections')).status") == 403
        expect(admin.locator('#admin-view')).to_be_visible()
        expect(admin.locator('#admin-connections')).to_contain_text('source.test')
        connections = admin.evaluate("async () => (await fetch('/api/admin/connections')).json()")
        assert set(connections['connections'][0]) == {'id', 'name', 'engine', 'host', 'port', 'database'}
        assert admin.evaluate("""async email => (await fetch('/api/admin/users', {
            method: 'POST', headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({email, action: 'add'})})).status""", USER) == 403

        def manage(action, expected):
            admin.locator('#admin-email').fill(USER)
            admin.locator('#admin-action').select_option(action)
            with admin.expect_response(lambda response: response.url == url + 'api/admin/users' and response.request.method == 'POST') as observed:
                admin.locator('#admin-form button[type=submit]').click()
            assert observed.value.status == 200
            expect(admin.locator('#admin-users')).to_contain_text(expected)

        manage('add', USER)
        assert request(reader, USER) == generic
        verify_code(reader, USER)
        expect(reader.locator('#admin-view')).to_be_hidden()
        assert reader.evaluate("async () => (await fetch('/api/admin/users')).status") == 403
        assert connect(reader, {**credentials, 'id': 'unregistered'}) == [404, {'error': 'unknown_target'}]
        assert connect(reader, {**credentials, 'host': '127.0.0.1'}) == [400, {'error': 'invalid_request'}]
        assert connect(reader, {**credentials, 'username': 'writer'}) == [403, {'error': 'read_only_required'}]
        assert connect(reader, {**credentials, 'username': 'failed'}) == [503, {'error': 'connection_failed'}]
        assert not admitted
        operational = reader.get_by_role('tab', name='운영 DB', exact=True)
        mart = reader.get_by_role('tab', name='데이터 마트 DB', exact=True)
        expect(operational).to_have_attribute('aria-selected', 'true')
        reader.locator('#explorer-operational-connection').select_option('source')
        reader.locator('#explorer-operational-username').fill('reader')
        password = reader.locator('#explorer-operational-password')
        password.fill(marker)
        reader.get_by_role('tabpanel', name='운영 DB').get_by_role('button', name='연결', exact=True).click()
        expect(password).to_have_value('')
        expect(reader.get_by_role('tabpanel', name='운영 DB')).to_contain_text('Source · 연결됨 · 읽기 전용')
        operational.press('ArrowRight')
        expect(mart).to_have_attribute('aria-selected', 'true')
        expect(reader.get_by_role('tabpanel', name='데이터 마트 DB')).to_contain_text('이 탭에 등록된 연결이 없습니다.')
        mart.press('ArrowLeft')
        expect(operational).to_have_attribute('aria-selected', 'true')
        expect(reader.get_by_role('tabpanel', name='운영 DB')).to_contain_text('연결됨 · 읽기 전용')
        theme = reader.locator('#theme-preference')
        for mode, color in [('light', 'rgb(255, 255, 255)'), ('dark', 'rgb(0, 0, 0)')]:
            theme.select_option(mode)
            expect(reader.locator('body')).to_have_css('background-color', color)
            reader.screenshot(path=str(output / f'dbx-explorer-shell-{mode}.png'), full_page=True)
        reader.set_viewport_size({'width': 375, 'height': 812})
        assert reader.evaluate('document.documentElement.scrollWidth <= innerWidth')
        assert reader.evaluate("value => !JSON.stringify([localStorage,sessionStorage]).includes(value)", marker)
        admin.locator('#theme-preference').select_option('dark')
        admin.screenshot(path=str(output / 'dbx-u1-admin-dark.png'), full_page=True)
        manage('suspend', USER)
        assert len(admitted) == 1 and admitted[0].closed
        reader.reload()
        expect(reader.locator('#request-otp')).to_be_enabled()
        assert reader.evaluate("async () => (await (await fetch('/api/session')).json()).user") is None
        # Synthetic challenge expiry/rate cases are checked separately with a fake clock.
        assert request(reader, USER) == generic
        reader.reload()
        manage('delete', '없습니다')
        assert request(reader, USER) == generic
        assert received.empty()
        admin.locator('#logout').click()
        expect(admin.locator('#login-view')).to_be_visible()
        assert admin.evaluate("async () => (await fetch('/api/admin/users')).status") == 403
        assert not errors, errors


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('cert', 'key', 'scratch', 'output'):
        parser.add_argument('--' + arg, type=Path, required=True)
    verify(**vars(parser.parse_args()))

"""Verify the initial explorer server over a real local TLS socket."""

from http.client import HTTPResponse, HTTPSConnection
import json
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
from threading import Thread
import unittest

from db_explorer.bootstrap import secure_server, secure_unix_server


class BootstrapTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(directory)
        web = root / 'web'
        web.mkdir()
        (web / 'index.html').write_text('<h1>DB 탐색</h1>', encoding='utf-8')
        (web / 'app.css').write_text('body {}', encoding='utf-8')
        (root / 'private.json').write_text('outside web root', encoding='utf-8')
        cert, key = root / 'cert.pem', root / 'key.pem'
        self.root, self.web, self.cert, self.key = root, web, cert, key
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                        '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost',
                        '-keyout', str(key), '-out', str(cert)],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=10)
        self.server = self.enterContext(secure_server('127.0.0.1', 0, web, cert, key))
        worker = Thread(target=self.server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        worker.start()
        self.addCleanup(worker.join, 5)
        self.addCleanup(self.server.shutdown)
        self.context = ssl.create_default_context(cafile=str(cert))

    def request(self, path, method='GET'):
        client = HTTPSConnection('localhost', self.server.server_port, context=self.context, timeout=3)
        try:
            client.request(method, path)
            reply = client.getresponse()
            return reply.status, dict(reply.getheaders()), reply.read()
        finally:
            client.close()

    def test_tls_root_and_asset(self):
        status, headers, body = self.request('/')
        self.assertEqual(status, 200)
        self.assertIn('DB 탐색', body.decode())
        self.assertEqual(headers['Cache-Control'], 'no-store')
        self.assertIn("frame-ancestors 'none'", headers['Content-Security-Policy'])
        self.assertEqual(self.request('/assets/app.css', 'HEAD')[2], b'')
        self.assertEqual(self.request('/healthz')[2], b'{"status":"ok"}\n')

    def test_unconfigured_routes_do_not_read_files_or_run_auth(self):
        for path in ['/private.json', '/assets/../private.json', '/assets/%2e%2e/private.json']:
            self.assertEqual(self.request(path)[0], 404)
        self.assertEqual(self.request('/?value=not-an-accepted-input')[0], 400)
        self.assertEqual(self.request('/api/login', 'POST')[0], 405)

    def test_unconfigured_session_exposes_no_account(self):
        status, headers, body = self.request('/api/session')
        self.assertEqual(status, 200)
        data = json.loads(body)
        self.assertFalse(data['configured'])
        self.assertIsNone(data['user'])
        self.assertIn('Secure; HttpOnly; SameSite=Strict', headers['Set-Cookie'])

    def test_tls_runs_on_private_unix_ingress(self):
        path = self.root / 'explorer.sock'
        seen = []

        class API:
            def dispatch(self, method, route, payload, headers, ip):
                seen.append(ip)
                return 200, {'status': 'ok'}, []

        with secure_unix_server(path, self.web, self.cert, self.key, API(), gateway_peer=True) as server:
            thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
            thread.start()
            try:
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                with socket.socket(socket.AF_UNIX) as stream:
                    stream.settimeout(3)
                    stream.connect(str(path))
                    stream.sendall(b'2001:db8:1::3\n')
                    with self.context.wrap_socket(stream, server_hostname='localhost') as tls:
                        tls.sendall(b'GET /api/session HTTP/1.1\r\nHost: localhost\r\n'
                                    b'X-Forwarded-For: 203.0.113.2\r\nConnection: close\r\n\r\n')
                        response = HTTPResponse(tls)
                        response.begin()
                        self.assertEqual(response.status, 200)
                        self.assertEqual(json.loads(response.read()), {'status': 'ok'})
                self.assertEqual(seen, ['2001:db8:1::3'])
            finally:
                server.shutdown()
                thread.join(5)
        self.assertFalse(path.exists())

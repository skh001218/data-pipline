"""HTTPS entry point for the company-local explorer installation."""

from datetime import date, datetime, time
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
import json
import os
from pathlib import Path
import signal
from socketserver import ThreadingUnixStreamServer
import ssl
from urllib.parse import urlsplit
from uuid import UUID

from db_explorer.admission import MAX_QUERY_LENGTH
from db_explorer.http_auth import AuthAPI, SLACK_EMAIL_ROUTE, SLACK_USER_ROUTES, SOURCE_POST_ROUTES
from db_explorer.relay_connector import relay_connector
from db_explorer.runtime_auth import configured_auth
from db_explorer.user_connections import MAX_CA_BYTES, REGISTER, RESOLVE
from db_explorer.source_transport import source_connector


ASSETS = {
    '/': ('index.html', 'text/html; charset=utf-8'),
    '/assets/app.css': ('app.css', 'text/css; charset=utf-8'),
    '/assets/theme.js': ('theme.js', 'text/javascript; charset=utf-8'),
    '/assets/auth.js': ('auth.js', 'text/javascript; charset=utf-8'),
    '/assets/source_wizard.js': ('source_wizard.js', 'text/javascript; charset=utf-8'),
    '/assets/source_wizard.css': ('source_wizard.css', 'text/css; charset=utf-8'),
    '/assets/explorer.js': ('explorer.js', 'text/javascript; charset=utf-8'),
    '/assets/explorer.css': ('explorer.css', 'text/css; charset=utf-8'),
    '/assets/operational.js': ('operational.js', 'text/javascript; charset=utf-8'),
    '/assets/operational.css': ('operational.css', 'text/css; charset=utf-8'),
    '/assets/marts.js': ('marts.js', 'text/javascript; charset=utf-8'),
    '/assets/marts.css': ('marts.css', 'text/css; charset=utf-8'),
    '/assets/slack_users.js': ('slack_users.js', 'text/javascript; charset=utf-8'),
    '/assets/slack_users.css': ('slack_users.css', 'text/css; charset=utf-8'),
    '/assets/query_history.js': ('query_history.js', 'text/javascript; charset=utf-8'),
    '/assets/query_pane.js': ('query_pane.js', 'text/javascript; charset=utf-8'),
    '/assets/query_pane.css': ('query_pane.css', 'text/css; charset=utf-8'),
}
DEFAULT_WEB_ROOT = Path(__file__).resolve().parents[2] / 'db_explorer' / 'web'
_QUERY = '/api/explorer/query'
# JSON can encode each character as two Unicode escapes. Leave room for the envelope.
_QUERY_BODY_LIMIT = 12 * MAX_QUERY_LENGTH + 4096


def _unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('duplicate JSON field')
    return obj


def _json_value(value):
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID)):
        return str(value)
    raise TypeError('unsupported application response value')


def handler_for(web_root, auth_api: AuthAPI | None = None):
    api = auth_api if auth_api is not None else AuthAPI()
    # Exact routes, not path translation: no request can traverse into config or state.
    class ExplorerHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            # The default request line can contain credentials accidentally pasted in a URL.
            return

        def send_error(self, code, message=None, explain=None):
            # Parser diagnostics can quote parts of the request line.
            super().send_error(code)

        def _respond(self, status, kind, body, cookies=()):
            self.send_response(status)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('Referrer-Policy', 'no-referrer')
            self.send_header('Content-Security-Policy',
                             "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
            for cookie in cookies:
                self.send_header('Set-Cookie', cookie)
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(body)

        def _dispatch(self, route, payload=None):
            try:
                status, data, cookies = api.dispatch(self.command, route, payload, self.headers,
                                                     self.client_address[0])
                body = json.dumps(data, ensure_ascii=False, default=_json_value, allow_nan=False).encode('utf-8')
                if len(body) > 4 * 1024 * 1024:
                    status, body, cookies = 422, b'{"error":"response_too_large"}', ()
            except Exception:
                # Request bodies, tokens and mail errors must never reach logs.
                status, body, cookies = 500, b'{"error":"internal_error"}', ()
            self._respond(status, 'application/json; charset=utf-8', body, cookies)

        def do_GET(self):
            try:
                target = urlsplit(self.path)
            except ValueError:
                self._respond(400, 'text/plain', b'Bad request\n')
                return
            if target.scheme or target.netloc or target.query or target.fragment:
                self._respond(400, 'text/plain', b'Bad request\n')
                return
            if target.path == '/healthz':
                self._respond(200, 'application/json', b'{"status":"ok"}\n')
                return
            if self.command == 'GET' and (target.path in ('/api/session', SLACK_EMAIL_ROUTE)
                                          or target.path in SLACK_USER_ROUTES
                                          or target.path.startswith(('/api/admin/', '/api/explorer/'))):
                self._dispatch(target.path)
                return
            asset = ASSETS.get(target.path)
            if asset is None:
                self._respond(404, 'text/plain', b'Not found\n')
                return
            name, kind = asset
            try:
                body = (web_root / name).read_bytes()
            except OSError:
                self._respond(503, 'text/plain', b'Asset unavailable\n')
                return
            self._respond(200, kind, body)

        do_HEAD = do_GET

        def do_POST(self):
            self.close_connection = True
            if self.path not in SLACK_USER_ROUTES | SOURCE_POST_ROUTES and self.path not in (SLACK_EMAIL_ROUTE, '/api/auth/request', '/api/auth/verify', '/api/auth/logout',
                                 '/api/admin/users', '/api/explorer/connect', '/api/explorer/read', _QUERY,
                                 REGISTER, RESOLVE):
                self._respond(405, 'application/json', b'{"error":"not_available"}\n')
                return
            try:
                lengths = self.headers.get_all('Content-Length') or []
                if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal()
                        or self.headers.get('Transfer-Encoding') or self.headers.get_content_type() != 'application/json'):
                    raise ValueError('invalid framing')
                size = int(lengths[0])
                is_query = self.path == _QUERY
                limit = (_QUERY_BODY_LIMIT if is_query else 6 * MAX_CA_BYTES + 8192
                         if self.path == REGISTER else 4096)
                if not 1 <= size <= limit:
                    raise ValueError('invalid size')
                body = self.rfile.read(size)
                if len(body) != size:
                    raise ValueError('incomplete body')
                payload = json.loads(body.decode('utf-8'), object_pairs_hook=_unique_object
                                     if is_query or self.path in {REGISTER, RESOLVE} else None)
            except (TimeoutError, ValueError, RecursionError):
                self._respond(400, 'application/json', b'{"error":"invalid_request"}\n')
                return
            self._dispatch(self.path, payload)

    return ExplorerHandler


class ExplorerServer(ThreadingHTTPServer):
    def get_request(self):
        client, address = super().get_request()
        client.settimeout(5)
        return client, address


class ExplorerUnixServer(ThreadingUnixStreamServer):
    daemon_threads = True
    bound_socket: tuple[Path, int, int] | None = None
    gateway_tls: ssl.SSLContext | None = None

    def server_close(self):
        super().server_close()
        # Never unlink an endpoint that was replaced or that bind did not create.
        if self.bound_socket is not None:
            path, device, inode = self.bound_socket
            self.bound_socket = None
            try:
                current = path.lstat()
                if (current.st_dev, current.st_ino) == (device, inode):
                    path.unlink()
            except FileNotFoundError:
                pass

    def get_request(self):
        client, _ = super().get_request()
        client.settimeout(5)
        if self.gateway_tls is None:
            return client, ('127.0.0.1', 0)
        # The socket's volume is mounted only into ingress and this application.
        # Consume its peer identity before TLS, not a spoofable HTTP header.
        try:
            client.settimeout(1)
            peer = bytearray()
            while len(peer) < 64:
                item = client.recv(1)
                if item == b'\n':
                    address = str(ip_address(bytes(peer).decode('ascii')))
                    client.settimeout(5)
                    return self.gateway_tls.wrap_socket(client, server_side=True,
                                                        do_handshake_on_connect=False), (address, 0)
                if not item:
                    break
                peer.extend(item)
        except (OSError, ValueError):
            pass
        client.close()
        raise OSError('invalid private ingress peer preface')


def _tls_context(cert, key):
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.minimum_version = ssl.TLSVersion.TLSv1_2
    tls.load_cert_chain(cert, key)
    return tls


def secure_server(host, port, web_root, cert, key, auth_api=None):
    tls = _tls_context(cert, key)
    server = ExplorerServer((host, port), handler_for(web_root, auth_api))
    server.socket = tls.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    return server


def secure_unix_server(path, web_root, cert, key, auth_api=None, *, gateway_peer=False):
    tls = _tls_context(cert, key)
    path = Path(path)
    if not path.is_absolute():
        raise ValueError('ingress socket must have an absolute path')
    server = ExplorerUnixServer(str(path), handler_for(web_root, auth_api))
    try:
        bound = path.lstat()
        server.bound_socket = (path, bound.st_dev, bound.st_ino)
        path.chmod(0o600)
        if gateway_peer:
            server.gateway_tls = tls
        else:
            server.socket = tls.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    except BaseException:
        server.server_close()
        raise
    return server


def main():
    cert = os.environ.get('DB_EXPLORER_CERT')
    key = os.environ.get('DB_EXPLORER_KEY')
    if not cert or not key:
        raise SystemExit('DB explorer requires TLS certificate and key file paths')
    root = Path(os.environ.get('DB_EXPLORER_WEB_ROOT', str(DEFAULT_WEB_ROOT)))
    if not (root / 'index.html').is_file():
        raise SystemExit('DB explorer web assets are unavailable')
    ingress = os.environ.get('DB_EXPLORER_INGRESS_SOCKET')
    egress = os.environ.get('DB_EXPLORER_EGRESS_DIR')
    if bool(ingress) != bool(egress):
        raise SystemExit('isolated explorer requires both ingress and egress socket paths')
    if ingress:
        # Compose sends SIGTERM; release the socket so a normal restart can bind again.
        def terminate(_signum, _frame):
            raise SystemExit(0)

        signal.signal(signal.SIGTERM, terminate)
    mail_relay = Path(egress) / 'mail.sock' if egress else None
    from db_explorer.user_transport import user_transport

    with configured_auth(os.environ.get('DB_EXPLORER_CONFIG'), os.environ.get('DB_EXPLORER_STATE_DIR'),
                         connector=relay_connector(egress) if egress else None,
                         collection_connector=source_connector(egress) if egress else None,
                         artifact_root=os.environ.get('DB_EXPLORER_ARTIFACT_ROOT'),
                         ddl_root=os.environ.get('DB_EXPLORER_DDL_ROOT'),
                         owned_transport=user_transport(egress) if egress else None,
                         pins_path=os.environ.get('DB_EXPLORER_PINS'),
                         mail_relay=mail_relay, require_mail_relay=True) as api:
        if ingress:
            with secure_unix_server(ingress, root, cert, key, api, gateway_peer=True) as server:
                server.serve_forever()
            return
        with secure_server(os.environ.get('DB_EXPLORER_HOST', '127.0.0.1'),
                           int(os.environ.get('DB_EXPLORER_PORT', '8443')), root, cert, key, api) as server:
            server.serve_forever()


if __name__ == '__main__':
    main()

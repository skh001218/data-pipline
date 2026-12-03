from contextlib import closing
from dataclasses import replace
import http.client
from http.server import BaseHTTPRequestHandler
import json
from pathlib import Path
import shutil
import socket
from socketserver import UnixStreamServer
import ssl
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
import time
import traceback
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import pytest

from db_explorer import clickhouse
from db_explorer.targets import TargetRegistry


_PASSWORD = uuid4().hex
_IMAGE = "clickhouse/clickhouse-server:25.3"


def _target(port=8123, tls="disable"):
    return TargetRegistry([{
        "id": "realtime", "name": "Realtime", "tab": "mart", "engine": "clickhouse",
        "host": "127.0.0.1", "port": port, "database": "rt", "tls": tls,
    }]).resolve("realtime")


class _Response:
    status = 200

    def __init__(self, rows):
        self.body = json.dumps({"data": rows, "rows": len(rows)}).encode()
        self.headers = {"X-ClickHouse-Format": "JSONCompact"}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def getheader(self, name):
        return self.headers.get(name)

    def read(self, size):
        return self.body[:size]


class _Transport:
    def __init__(self, *responses):
        self.responses = iter(responses)
        self.requests = []
        self.closed = False

    def set_debuglevel(self, level):
        assert level == 0

    def request(self, *args):
        self.requests.append(args)

    def getresponse(self):
        return next(self.responses)

    def close(self):
        self.closed = True


def test_uses_verified_tls_and_enforces_limits_on_later_reads(monkeypatch):
    defaults = {
        "readonly": "2", **dict.fromkeys(clickhouse._LIMITS, "0"),
        **clickhouse._OVERFLOW_MODES, "max_execution_time": "2.5",
    }
    bounded = {
        "readonly": "2", **{name: str(value) for name, value in clickhouse._LIMITS.items()},
        **clickhouse._OVERFLOW_MODES, "max_execution_time": "2.5",
    }
    def probe(settings):
        return _Response([["reader", "rt", *(settings[name] for name in clickhouse._SETTING_NAMES)]])

    grant = 'GRANT SELECT(`x) ON y`, ordinary), SHOW TABLES ON rt.example TO reader'
    transport = _Transport(
        probe(defaults), probe(bounded), _Response([[grant]]), _Response([[grant]]),
        _Response([]), _Response([[42]]),
    )

    def https(host, port, *, timeout, context):
        assert (host, port, timeout) == ("127.0.0.1", 8443, 10)
        assert context.verify_mode == ssl.CERT_REQUIRED
        assert context.check_hostname
        return transport

    monkeypatch.setattr(http.client, "HTTPSConnection", https)
    client = clickhouse.connect(_target(8443, "verify-full"), "reader", _PASSWORD)
    try:
        assert client._request("SELECT 42") == [[42]]
        assert set(name for name in dir(client) if not name.startswith("_")) == {"close"}
        assert _PASSWORD not in repr(client)
        for index, (method, path, body, headers) in enumerate(transport.requests):
            params = {"database": "rt", "wait_end_of_query": "1"}
            if index:
                params.update(bounded)
            assert parse_qs(urlsplit(path).query) == {key: [value] for key, value in params.items()}
            assert method == "POST"
            assert _PASSWORD.encode() not in body and _PASSWORD not in path
            assert headers["Authorization"].startswith("Basic ")
    finally:
        client.close()
    client.close()
    assert transport.closed and client._authorization is None
    with pytest.raises(clickhouse.ClickHouseConnectionError, match="closed"):
        client._request("SELECT 42")


@pytest.mark.parametrize("failure", ["redirect", "http_error", "late_error", "invalid_json", "oversized"])
def test_failed_response_is_sanitized_and_closed(monkeypatch, caplog, failure):
    response = _Response([])
    response.body = _PASSWORD.encode()
    if failure == "redirect":
        response.status = 302
        response.headers["Location"] = f"http://unregistered.invalid/{_PASSWORD}"
    elif failure == "http_error":
        response.status = 401
    elif failure == "late_error":
        response.headers["X-ClickHouse-Exception-Code"] = "164"
    elif failure == "oversized":
        response.body *= clickhouse._RESPONSE_BYTES // len(response.body) + 1

    transport = _Transport(response)
    monkeypatch.setattr(http.client, "HTTPConnection", lambda *args, **kwargs: transport)
    with pytest.raises(clickhouse.ClickHouseConnectionError) as error:
        clickhouse.connect(_target(), "reader", _PASSWORD)
    assert _PASSWORD not in "".join(traceback.format_exception(error.value))
    assert error.value.__context__ is None
    assert _PASSWORD not in caplog.text
    assert transport.closed and len(transport.requests) == 1


def test_rejects_unvalidated_or_wrong_engine_target(monkeypatch):
    def unexpected_connection(*args, **kwargs):
        pytest.fail("attempted to open a connection")

    monkeypatch.setattr(http.client, "HTTPConnection", unexpected_connection)
    for target in ({"host": "127.0.0.1"}, replace(_target(), engine="postgresql")):
        with pytest.raises(clickhouse.ClickHouseConnectionError):
            clickhouse.connect(target, "reader", _PASSWORD)


class _RelayHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        statement = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.requests.append((self.headers["Host"], self.headers["Authorization"]))
        if statement.startswith(b"SELECT currentUser()"):
            settings = {"readonly": "2", **clickhouse._LIMITS, **clickhouse._OVERFLOW_MODES}
            rows = [["reader", "rt", *(str(settings[name]) for name in clickhouse._SETTING_NAMES)]]
        else:
            rows = [[42]] if statement.startswith(b"SELECT 42") else []
        body = json.dumps({"data": rows, "rows": len(rows)}).encode()
        self.send_response(200)
        self.send_header("X-ClickHouse-Format", "JSONCompact")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture
def relay_path():
    # AF_UNIX has a short pathname limit, including the test's temporary directory.
    with TemporaryDirectory(prefix="dbx-ch-", dir="/tmp") as directory:
        yield Path(directory) / "ch.sock"


@pytest.mark.parametrize("tls", ["disable", "verify-full"])
def test_relay_preserves_http_and_tls_identity(tmp_path, relay_path, monkeypatch, tls):
    def forbidden(*_args, **_kwargs):
        pytest.fail("relay transport attempted TCP or DNS")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    host = "ch-fixture.invalid"
    names = []
    target = replace(_target(8443, tls), host=host)
    with UnixStreamServer(str(relay_path), _RelayHandler) as server:
        server.requests = []
        if tls == "verify-full":
            openssl = shutil.which("openssl")
            if openssl is None:
                pytest.skip("requires OpenSSL for the disposable certificate")
            cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
            subprocess.run(
                [openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                 "-subj", f"/CN={host}", "-addext", f"subjectAltName=DNS:{host}",
                 "-out", str(cert), "-keyout", str(key)],
                check=True, capture_output=True, timeout=10,
            )
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert, key)
            context.set_servername_callback(lambda _stream, name, _context: names.append(name))
            server.socket = context.wrap_socket(server.socket, server_side=True)
            monkeypatch.setenv("SSL_CERT_FILE", str(cert))

        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        worker.start()
        try:
            with closing(clickhouse.connect(target, "reader", _PASSWORD, relay_socket=relay_path)) as client:
                assert client._request("SELECT 42") == [[42]]
            # HTTP/1.0 closes each request, so this exercises reconnects over the same path.
            assert len(server.requests) == 6
            assert all(authority == f"{host}:8443" and auth.startswith("Basic ")
                       for authority, auth in server.requests)
            if tls == "verify-full":
                assert names == [host] * 6
                with pytest.raises(clickhouse.ClickHouseConnectionError, match="verified ClickHouse"):
                    clickhouse.connect(replace(target, host="wrong.invalid"), "reader", _PASSWORD,
                                       relay_socket=relay_path)
                assert names[-1] == "wrong.invalid"
                assert len(server.requests) == 6
        finally:
            server.shutdown()
            worker.join()


def test_missing_or_invalid_relay_fails_closed(relay_path, monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("failed relay attempted TCP or DNS")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    for path in (relay_path, "relative.sock", "", "/bad\x00path"):
        with pytest.raises(clickhouse.ClickHouseConnectionError, match="verified ClickHouse"):
            clickhouse.connect(_target(), "reader", _PASSWORD, relay_socket=path)


@pytest.fixture(scope="module")
def local_clickhouse():
    if shutil.which("docker") is None:
        pytest.skip("Docker is unavailable for the disposable ClickHouse fixture")

    def docker(*args, check=True):
        return subprocess.run(
            ("docker", *args), check=check, capture_output=True, text=True, timeout=25,
        )

    if docker("image", "inspect", _IMAGE, check=False).returncode:
        pytest.skip("The local ClickHouse 25.3 image or Docker daemon is unavailable")

    name = f"dbx-ch-admission-{uuid4().hex}"
    admin_password = uuid4().hex
    container = docker(
        "run", "--detach", "--rm", "--pull=never", "--name", name,
        "--label", f"com.docker.compose.project={name}", "--publish", "127.0.0.1::8123",
        "--memory=1g", "--cpus=2", "-e", "CLICKHOUSE_USER=fixture_admin",
        "-e", f"CLICKHOUSE_PASSWORD={admin_password}",
        "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", _IMAGE,
    ).stdout.strip()
    try:
        # TCP startup can lag behind the image's temporary initialization server.
        admin = (
            "exec", container, "clickhouse-client", "--user", "fixture_admin",
            "--password", admin_password, "--multiquery", "--query",
        )
        port = int(docker("port", container, "8123/tcp").stdout.strip().rsplit(":", 1)[1])
        for _ in range(60):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            try:
                connection.request("GET", "/ping")
                with connection.getresponse() as response:
                    if response.status == 200 and response.read() == b"Ok.\n":
                        break
            except (OSError, http.client.HTTPException):
                time.sleep(0.25)
            finally:
                connection.close()
        else:
            pytest.fail("Disposable ClickHouse did not open its HTTP port")

        def user(name, clauses=""):
            return f"CREATE USER {name} IDENTIFIED WITH sha256_password BY '{_PASSWORD}' {clauses};"

        docker(*admin, f"""
            CREATE DATABASE rt;
            CREATE TABLE rt.sample (x UInt8) ENGINE=Memory;
            INSERT INTO rt.sample VALUES (42);
            CREATE ROLE reader_role SETTINGS readonly=1, max_execution_time=3, {', '.join(
                f'{key}={value}' for key, value in clickhouse._LIMITS.items()
                if key != 'max_execution_time'
            )};
            GRANT SELECT(x) ON rt.sample TO reader_role;
            CREATE ROLE writer_role;
            GRANT ALTER UPDATE ON rt.sample TO writer_role;
            CREATE ROLE parent_role;
            GRANT writer_role TO parent_role;
            CREATE ROLE delegating_role;
            GRANT reader_role TO delegating_role WITH ADMIN OPTION;
            {user('role_reader')}
            GRANT reader_role TO role_reader;
            {user('reader', 'SETTINGS readonly=2')}
            GRANT SELECT ON rt.* TO reader;
            {user('unset_reader')}
            GRANT SELECT ON rt.* TO unset_reader;
            {user('locked_reader', 'SETTINGS readonly=1')}
            GRANT SELECT ON rt.* TO locked_reader;
            {user('writer', 'SETTINGS readonly=2')}
            GRANT INSERT ON rt.sample TO writer;
            {user('global_writer', 'SETTINGS readonly=2')}
            GRANT CREATE DATABASE ON *.* TO global_writer;
            {user('inactive_writer', 'DEFAULT ROLE NONE SETTINGS readonly=2')}
            GRANT parent_role TO inactive_writer;
            {user('delegating_reader', 'SETTINGS readonly=2')}
            GRANT SELECT ON rt.* TO delegating_reader WITH GRANT OPTION;
            {user('role_delegate', 'SETTINGS readonly=2')}
            GRANT delegating_role TO role_delegate;
        """)
        yield _target(port)
    finally:
        docker("stop", "--timeout", "1", container)


@pytest.mark.parametrize(("user", "readonly", "seconds"), [("reader", "2", "5"), ("role_reader", "1", "3")])
def test_real_read_only_users(local_clickhouse, user, readonly, seconds):
    client = clickhouse.connect(local_clickhouse, user, _PASSWORD)
    try:
        assert client._request("SELECT x FROM sample") == [[42]]
        assert client._request("SELECT getSetting('readonly'), getSetting('max_execution_time')") == [
            [int(readonly), int(seconds)]
        ]
        with pytest.raises(clickhouse.ClickHouseConnectionError):
            client._request("SELECT number FROM numbers(1001)")
    finally:
        client.close()


@pytest.mark.parametrize("user", [
    "unset_reader", "writer", "global_writer", "inactive_writer", "delegating_reader", "role_delegate",
])
def test_real_users_that_fail_admission(local_clickhouse, user):
    with pytest.raises(clickhouse.ClickHouseReadOnlyError, match="Use a read-only ClickHouse account"):
        clickhouse.connect(local_clickhouse, user, _PASSWORD)


def test_real_locked_limits_bad_password_and_no_tls_downgrade(local_clickhouse):
    with pytest.raises(clickhouse.ClickHouseConnectionError, match="query limits"):
        clickhouse.connect(local_clickhouse, "locked_reader", _PASSWORD)
    with pytest.raises(clickhouse.ClickHouseConnectionError, match="verified ClickHouse connection"):
        clickhouse.connect(local_clickhouse, "reader", "incorrect")
    with pytest.raises(clickhouse.ClickHouseConnectionError, match="verified ClickHouse connection"):
        clickhouse.connect(replace(local_clickhouse, tls="verify-full"), "reader", _PASSWORD)

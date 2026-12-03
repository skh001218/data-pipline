from contextlib import ExitStack, closing
from dataclasses import replace
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

import pytest

from db_explorer.db_relay import loopback_bridge


def _read(stream, length):
    with stream.makefile("rb") as reader:
        return reader.read(length)


@pytest.fixture
def relay_path():
    # Keep the fixture path short regardless of where pytest stores its scratch files.
    with TemporaryDirectory(prefix="dbx-pg-", dir="/tmp") as directory:
        yield Path(directory) / "db.sock"


def test_bridge_moves_bytes_and_propagates_half_closes(relay_path):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(relay_path))
        listener.listen()
        listener.settimeout(3)
        with loopback_bridge(relay_path) as address:
            assert address[0] == "127.0.0.1" and 0 < address[1] <= 65535
            with socket.create_connection(address, timeout=3) as client:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(3)
                    for message in (b"startup", b"query" * 20_000):
                        client.sendall(message)
                        assert _read(peer, len(message)) == message
                        peer.sendall(b"reply")
                        assert _read(client, 5) == b"reply"

                    client.shutdown(socket.SHUT_WR)
                    assert peer.recv(1) == b""
                    peer.sendall(b"final reply")
                    peer.shutdown(socket.SHUT_WR)
                    assert _read(client, 12) == b"final reply"


def test_bridge_exit_closes_listener_and_active_streams(relay_path):
    with loopback_bridge(relay_path) as unused:
        pass
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(unused, timeout=3)

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(relay_path))
        listener.listen()
        listener.settimeout(3)
        with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as client:
            client.settimeout(3)
            with loopback_bridge(relay_path) as active:
                client.connect(active)
                peer, _ = listener.accept()
                with closing(peer):
                    peer.settimeout(3)
                    # The caller owns the handle and closes it before bridge teardown.
                    client.close()
                    assert peer.recv(1) == b""
                    with pytest.raises(ConnectionRefusedError):
                        socket.create_connection(active, timeout=3)

        with ExitStack() as streams:
            with loopback_bridge(relay_path) as active:
                connected = streams.enter_context(socket.create_connection(active, timeout=3))
                peer, _ = listener.accept()
                streams.enter_context(peer)
                peer.settimeout(3)
            assert connected.recv(1) == peer.recv(1) == b""


def test_missing_socket_closes_connection_without_fallback(relay_path, monkeypatch):
    connect = socket.socket.connect
    attempts = []

    def fixed_socket(stream, destination):
        attempts.append((stream.family, destination))
        return connect(stream, destination)

    def no_dns(*_args):
        pytest.fail("bridge attempted DNS resolution")

    monkeypatch.setattr(socket.socket, "connect", fixed_socket)
    monkeypatch.setattr(socket, "getaddrinfo", no_dns)
    with loopback_bridge(relay_path) as address, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        client.settimeout(3)
        connect(client, address)
        assert client.recv(1) == b""
    assert attempts == [(socket.AF_UNIX, str(relay_path))]


@pytest.mark.parametrize("path", ["", "relative.sock", "/bad\x00path"])
def test_invalid_path_fails_before_binding(path):
    with pytest.raises(ValueError, match="absolute DB relay socket path"):
        with loopback_bridge(path):
            pytest.fail("bridge accepted an invalid relay path")


def test_authenticated_postgres_tls_through_relay(monkeypatch):
    from db_explorer.network.policy import relay_sockets
    from db_explorer.postgres import PostgresConnectionError, connect
    from db_explorer.targets import Target

    image = "postgres:18.7"
    if not shutil.which("docker") or not shutil.which("openssl"):
        pytest.skip("requires Docker and OpenSSL for the disposable PostgreSQL TLS fixture")

    def docker(*args, check=True):
        return subprocess.run(["docker", *args], check=check, capture_output=True, text=True, timeout=30)

    if docker("image", "inspect", image, check=False).returncode:
        pytest.skip("the local PostgreSQL 18.7 image or Docker daemon is unavailable")

    host = "pg-relay-fixture.invalid"
    password = secrets.token_hex(24)
    name = f"dbx-pg-relay-{uuid4().hex}"
    with TemporaryDirectory(prefix="dbx-pg-relay-", dir="/tmp") as temporary:
        root = Path(temporary)
        cert = root / "cert.pem"
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", f"/CN={host}", "-addext", f"subjectAltName=DNS:{host}",
             "-out", str(cert), "-keyout", str(root / "key.pem")],
            check=True, capture_output=True, timeout=10,
        )
        docker(
            "run", "--detach", "--rm", "--pull=never", "--name", name, "--publish", "127.0.0.1::5432",
            "-e", f"POSTGRES_PASSWORD={password}",
            "--mount", f"type=bind,source={root},target=/fixture,readonly", image,
            "sh", "-ec", "install -o postgres -m 600 /fixture/key.pem /tmp/key.pem\n"
            "install -o postgres -m 644 /fixture/cert.pem /tmp/cert.pem\n"
            "exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/cert.pem "
            "-c ssl_key_file=/tmp/key.pem",
        )
        try:
            port = int(docker("port", name, "5432/tcp").stdout.strip().rsplit(":", 1)[1])
            for _ in range(40):
                if docker("exec", name, "pg_isready", "-h", "127.0.0.1", check=False).returncode == 0:
                    break
                time.sleep(0.25)
            else:
                pytest.fail("disposable PostgreSQL did not open its TCP port")
            docker("exec", name, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-c", f"""
                REVOKE TEMP, CONNECT ON DATABASE postgres FROM PUBLIC;
                CREATE TABLE public.items (id integer);
                INSERT INTO public.items VALUES (42);
                CREATE ROLE reader LOGIN PASSWORD '{password}';
                GRANT CONNECT ON DATABASE postgres TO reader;
                GRANT SELECT ON public.items TO reader;
            """)
            target = Target("source", "TLS fixture", "postgresql", "operational", host, port,
                            "postgres", "verify-full")
            registration = {"connections": [{"id": target.id, "host": host, "port": port}], "mail": {}}
            directory = root / "relay"
            path = directory / "db-source.sock"
            monkeypatch.setenv("PGSSLROOTCERT", str(cert))
            with relay_sockets(directory, registration, {"db-source": "127.0.0.1"}, allow_loopback=True):
                with loopback_bridge(path) as address:
                    with closing(connect(target, "reader", password, relay_address=address)) as handle:
                        assert handle.pgconn.ssl_in_use
                        assert handle.execute("SELECT id FROM public.items").fetchone() == (42,)
                        assert handle.execute("SHOW transaction_read_only").fetchone() == ("on",)
                    assert handle.closed
                with loopback_bridge(path) as address, pytest.raises(PostgresConnectionError):
                    connect(replace(target, host="wrong.invalid"), "reader", password, relay_address=address)
                with loopback_bridge(path) as address, pytest.raises(PostgresConnectionError,
                                                                     match="permission_denied"):
                    connect(target, "reader", password + "wrong", relay_address=address)
            with loopback_bridge(path) as address, pytest.raises(PostgresConnectionError,
                                                                 match="connection_failed"):
                connect(target, "reader", password, relay_address=address)
        finally:
            docker("stop", "--timeout", "1", name, check=False)

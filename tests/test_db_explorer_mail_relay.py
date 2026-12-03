import json
import socket
import ssl
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from db_explorer import mail


SMTP_HOST = "smtp.example.test"
RESEND_HOST = "api.resend.com"
SENDER = "sender@example.test"
RECIPIENT = "recipient@example.test"
CODE = "012345"
TOKEN = "local-fixture-token"
TRANSPORTS = ("tls", "starttls", "resend")


@pytest.fixture(autouse=True)
def forbid_network_fallback(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Unexpected DNS or direct TCP dial in relay mode")

    for name in ("create_connection", "getaddrinfo", "getfqdn", "gethostbyname",
                 "gethostbyname_ex", "gethostbyaddr"):
        monkeypatch.setattr(socket, name, forbidden)

    real_socket = socket.socket

    def unix_only(family, *args, **kwargs):
        assert family == socket.AF_UNIX
        return real_socket(family, *args, **kwargs)

    monkeypatch.setattr(socket, "socket", unix_only)
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example.test:3128")
    monkeypatch.setenv("ALL_PROXY", "http://proxy.example.test:3128")
    monkeypatch.setenv("NO_PROXY", "")


@pytest.fixture
def relay_path():
    with TemporaryDirectory(prefix="dbx-mail-") as directory:
        yield Path(directory) / "mail.sock"


@pytest.fixture
def credential_file(tmp_path):
    path = tmp_path / "credential"
    path.write_text(TOKEN, encoding="ascii")
    return str(path)


@pytest.fixture(scope="module")
def certificates(tmp_path_factory):
    directory = tmp_path_factory.mktemp("mail-tls")
    certificates = {}
    for name, san in (
        ("matching", f"DNS:{SMTP_HOST},DNS:{RESEND_HOST}"),
        ("wrong-name", "DNS:wrong.example.test"),
        ("untrusted", f"DNS:{SMTP_HOST},DNS:{RESEND_HOST}"),
    ):
        cert, key = directory / f"{name}.crt", directory / f"{name}.key"
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", f"/CN={name}.example.test", "-addext", f"subjectAltName={san}",
            "-keyout", str(key), "-out", str(cert),
        ], check=True, capture_output=True)
        certificates[name] = cert, key
    return certificates


@pytest.fixture
def trust_fixture_roots(monkeypatch, certificates):
    tls_context = mail._tls_context

    def with_fixture_trust():
        context = tls_context()
        for name in ("matching", "wrong-name"):
            context.load_verify_locations(cafile=str(certificates[name][0]))
        return context

    monkeypatch.setattr(mail, "_tls_context", with_fixture_trust)


def settings(transport, credential_file):
    common = {"from_email": SENDER}
    if transport == "resend":
        return common | {"provider": "resend", "resend_api_key_file": credential_file}
    return common | {
        "provider": "smtp", "smtp_host": SMTP_HOST + ".", "smtp_security": transport,
        "smtp_port": 2525, "smtp_username": "relay-user", "smtp_password_file": credential_file,
    }


@contextmanager
def local_relay(path, handler):
    def serve(listener):
        stream, _ = listener.accept()
        with stream:
            stream.settimeout(3)
            handler(stream)

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.settimeout(3)
        listener.bind(str(path))
        listener.listen(1)
        with ThreadPoolExecutor(max_workers=1) as worker:
            result = worker.submit(serve, listener)
            yield
            result.result(timeout=5)


def smtp_session(stream, commands):
    with stream.makefile("rb") as source:
        for line in source:
            commands.append(line)
            command = line.split()[0].upper()
            if command == b"EHLO":
                stream.sendall(b"250-mail fixture\r\n250 AUTH PLAIN\r\n")
            elif command == b"AUTH":
                stream.sendall(b"235 OK\r\n")
            elif command == b"DATA":
                stream.sendall(b"354 End with a dot\r\n")
                for line in source:
                    commands.append(line)
                    if line == b".\r\n":
                        break
                stream.sendall(b"250 Accepted\r\n")
                return
            else:
                stream.sendall(b"250 OK\r\n")


def http_session(stream, request, status_line=b"200 OK"):
    with stream.makefile("rb") as source:
        request["line"] = source.readline()
        headers = {}
        for line in iter(source.readline, b"\r\n"):
            name, value = line.split(b":", 1)
            headers[name.lower()] = value.strip()
        request["headers"] = headers
        request["body"] = json.loads(source.read(int(headers[b"content-length"])))
    stream.sendall(b"HTTP/1.1 " + status_line + b"\r\nContent-Length: 0\r\n\r\n")


@pytest.mark.parametrize("transport", TRANSPORTS)
@pytest.mark.parametrize("certificate", ["matching", "wrong-name", "untrusted"])
def test_unix_relay_verifies_upstream_tls_and_preserves_sni(
    transport, certificate, certificates, trust_fixture_roots, relay_path, credential_file,
):
    verify_rejection = certificate != "matching"
    sni, cleartext, commands, request = [], [], [], {}
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(*certificates[certificate])
    server_tls.set_servername_callback(lambda _stream, hostname, _context: sni.append(hostname))

    def handle(stream):
        if transport == "starttls":
            stream.sendall(b"220 SMTP fixture\r\n")
            with stream.makefile("rb") as source:
                cleartext.append(source.readline())
                stream.sendall(b"250-SMTP fixture\r\n250 STARTTLS\r\n")
                cleartext.append(source.readline())
            stream.sendall(b"220 Begin TLS\r\n")
        if verify_rejection:
            with pytest.raises(ssl.SSLError):
                server_tls.wrap_socket(stream, server_side=True)
            return
        with server_tls.wrap_socket(stream, server_side=True) as tls:
            if transport == "resend":
                http_session(tls, request)
            else:
                if transport == "tls":
                    tls.sendall(b"220 SMTP fixture\r\n")
                smtp_session(tls, commands)

    mailer = mail.build_mailer(
        settings(transport, credential_file), relay_socket=relay_path, require_relay=True,
    )
    with local_relay(relay_path, handle):
        if verify_rejection:
            with pytest.raises(mail.MailDeliveryError, match=r"^(SMTP|Resend) delivery failed\.$") as error:
                mailer.send_code(RECIPIENT, CODE)
            assert error.value.__context__ is None
        else:
            mailer.send_code(RECIPIENT, CODE)

    assert sni == [RESEND_HOST if transport == "resend" else SMTP_HOST]
    if transport == "starttls":
        assert cleartext == [b"ehlo [127.0.0.1]\r\n", b"STARTTLS\r\n"]
    if verify_rejection:
        assert not commands and not request
    elif transport == "resend":
        assert request["line"] == b"POST /emails HTTP/1.1\r\n"
        assert request["headers"][b"host"] == RESEND_HOST.encode()
        assert request["headers"][b"authorization"] == f"Bearer {TOKEN}".encode()
        assert request["body"]["to"] == [RECIPIENT]
        assert CODE in request["body"]["text"]
    else:
        assert any(line.startswith(b"AUTH PLAIN ") for line in commands)
        assert f"mail from:<{SENDER}>\r\n".encode() in commands
        assert f"rcpt to:<{RECIPIENT}>\r\n".encode() in commands
        assert any(CODE.encode() in line for line in commands)


def test_unix_resend_rejects_redirect(
    certificates, trust_fixture_roots, relay_path, credential_file,
):
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(*certificates["matching"])
    request = {}

    def handle(stream):
        with server_tls.wrap_socket(stream, server_side=True) as tls:
            http_session(tls, request, b"307 Redirect\r\nLocation: https://redirect.example.test/")

    mailer = mail.build_mailer(settings("resend", credential_file), relay_socket=relay_path)
    with local_relay(relay_path, handle):
        with pytest.raises(mail.MailDeliveryError, match=r"^Resend delivery failed\.$"):
            mailer.send_code(RECIPIENT, CODE)
    assert request["line"] == b"POST /emails HTTP/1.1\r\n"


def test_unix_starttls_does_not_send_credentials_or_mail_without_upgrade(relay_path, credential_file):
    commands = []

    def handle(stream):
        stream.sendall(b"220 SMTP fixture\r\n")
        with stream.makefile("rb") as source:
            commands.append(source.readline())
            stream.sendall(b"250-mail fixture\r\n250 AUTH PLAIN\r\n")
            commands.extend(source)

    mailer = mail.build_mailer(settings("starttls", credential_file), relay_socket=str(relay_path))
    with local_relay(relay_path, handle):
        with pytest.raises(mail.MailDeliveryError, match=r"^SMTP delivery failed\.$"):
            mailer.send_code(RECIPIENT, CODE)
    assert commands == [b"ehlo [127.0.0.1]\r\n"]


@pytest.mark.parametrize("transport", TRANSPORTS)
@pytest.mark.parametrize("bind_socket", [False, True], ids=["missing", "refused"])
def test_unavailable_unix_socket_fails_closed(transport, bind_socket, relay_path, credential_file):
    if bind_socket:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(str(relay_path))
    mailer = mail.build_mailer(settings(transport, credential_file), relay_socket=relay_path)
    with pytest.raises(mail.MailDeliveryError, match=r"^(SMTP|Resend) delivery failed\.$") as error:
        mailer.send_code(RECIPIENT, CODE)
    assert error.value.__context__ is None
    assert str(relay_path) not in str(error.value)


@pytest.mark.parametrize("transport", TRANSPORTS)
@pytest.mark.parametrize("path", [None, "", "relative.sock", "/bad\x00path", b"/mail.sock", 123])
def test_required_relay_rejects_missing_or_invalid_path(transport, path, credential_file):
    with pytest.raises(mail.MailConfigurationError, match="absolute mail relay socket path"):
        mail.build_mailer(settings(transport, credential_file), relay_socket=path, require_relay=True)


def test_relay_path_cannot_be_supplied_inside_provider_settings(credential_file):
    with pytest.raises(mail.MailConfigurationError, match="Unsupported mail settings"):
        mail.build_mailer(settings("resend", credential_file) | {"relay_socket": "/mail.sock"})

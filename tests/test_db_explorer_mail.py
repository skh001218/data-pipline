import http.client
import json
import smtplib
import socket
import socketserver
import ssl
import threading
import traceback
from unittest.mock import Mock

import pytest

from db_explorer import mail

SENDER = "sender@example.test"
RECIPIENT = "recipient@example.test"
CODE = "012345"
TOKEN = "fixture-only-credential"
DIAGNOSTIC = f"provider diagnostic: {TOKEN} {RECIPIENT} {CODE}"


@pytest.fixture(autouse=True)
def block_external_connections(monkeypatch):
    create_connection = socket.create_connection

    def loopback_only(address, *args, **kwargs):
        assert address[0] == "127.0.0.1", "Network access outside the SMTP fixture"
        return create_connection(address, *args, **kwargs)

    monkeypatch.setattr(socket, "create_connection", loopback_only)


@pytest.fixture
def credential_file(tmp_path):
    path = tmp_path / "mail-credential"
    path.write_text(TOKEN + "\n", encoding="ascii")
    return str(path)


def smtp_settings(**settings):
    return {
        "provider": "smtp",
        "from_email": SENDER,
        "smtp_host": "smtp.example.test",
        "smtp_security": "starttls",
        **settings,
    }


def resend_settings(credential_file, **settings):
    return {
        "provider": "resend",
        "from_email": SENDER,
        "resend_api_key_file": credential_file,
        **settings,
    }


def assert_redacted(error, capsys, caplog, *extra):
    assert error.value.__context__ is None
    rendered = "".join(traceback.format_exception(error.value))
    output = capsys.readouterr()
    visible = rendered + output.out + output.err + caplog.text
    for value in (TOKEN, SENDER, RECIPIENT, CODE, *extra):
        assert value not in visible
    assert output.out == output.err == caplog.text == ""


@pytest.mark.parametrize(("security", "port"), [("tls", 465), ("starttls", 587)])
def test_smtp_envelope_and_tls(security, port, credential_file, monkeypatch, capsys, caplog):
    session = Mock()
    session.send_message.return_value = {}
    tls = Mock(return_value=session)
    starttls = Mock(return_value=session)
    monkeypatch.setattr(smtplib, "SMTP_SSL", tls)
    monkeypatch.setattr(smtplib, "SMTP", starttls)

    mailer = mail.build_mailer(smtp_settings(
        smtp_security=security, smtp_username="relay-user", smtp_password_file=credential_file,
    ))
    assert not tls.called and not starttls.called
    assert TOKEN not in repr(mailer)
    assert mailer.send_code(RECIPIENT, CODE) is None

    methods = [call[0] for call in session.method_calls]
    if security == "tls":
        assert methods == ["login", "send_message", "close"]
        factory_call = tls.call_args
        context = factory_call.kwargs["context"]
        assert not starttls.called
    else:
        assert methods == ["starttls", "login", "send_message", "close"]
        factory_call = starttls.call_args
        context = session.starttls.call_args.kwargs["context"]
        assert not tls.called
    assert factory_call.args == ("smtp.example.test", port)
    assert 0 < factory_call.kwargs["timeout"] <= 10
    assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
    assert context.keylog_filename is None
    session.login.assert_called_once_with("relay-user", TOKEN)
    call = session.send_message.call_args
    assert call.kwargs == {"from_addr": SENDER, "to_addrs": [RECIPIENT]}
    message = call.args[0]
    assert message["From"] == SENDER and message["To"] == RECIPIENT
    assert message["Subject"] == "DB Explorer sign-in code"
    assert message.get_content_type() == "text/plain"
    assert CODE in message.get_content()
    assert TOKEN not in message.as_string()
    assert capsys.readouterr() == ("", "")
    assert caplog.text == ""


@pytest.mark.parametrize("failure", ["starttls", "auth", "recipient", "timeout"])
def test_smtp_failure_redacts_details(failure, credential_file, monkeypatch, capsys, caplog):
    session = Mock()
    session.send_message.return_value = {}
    factory = Mock(return_value=session)
    monkeypatch.setattr(smtplib, "SMTP", factory)
    if failure == "starttls":
        session.starttls.side_effect = smtplib.SMTPNotSupportedError(DIAGNOSTIC)
    elif failure == "auth":
        session.login.side_effect = smtplib.SMTPAuthenticationError(535, DIAGNOSTIC.encode())
    elif failure == "recipient":
        session.send_message.side_effect = smtplib.SMTPRecipientsRefused(
            {RECIPIENT: (550, DIAGNOSTIC.encode())},
        )
    else:
        factory.side_effect = TimeoutError(DIAGNOSTIC)
    mailer = mail.build_mailer(smtp_settings(
        smtp_username="relay-user", smtp_password_file=credential_file,
    ))

    with pytest.raises(mail.MailDeliveryError, match="^SMTP delivery failed\\.$") as error:
        mailer.send_code(RECIPIENT, CODE)
    assert_redacted(error, capsys, caplog, credential_file)
    if failure == "starttls":
        session.login.assert_not_called()
    if failure in ("starttls", "auth", "timeout"):
        session.send_message.assert_not_called()
    if failure != "timeout":
        session.close.assert_called_once_with()


def test_injected_plaintext_loopback_fixture(monkeypatch):
    received = []

    class Relay(socketserver.StreamRequestHandler):
        def handle(self):
            self.wfile.write(b"220 localhost fixture\r\n")
            for line in self.rfile:
                received.append(line)
                if line == b"data\r\n":
                    self.wfile.write(b"354 End with a dot\r\n")
                    for body_line in self.rfile:
                        received.append(body_line)
                        if body_line == b".\r\n":
                            break
                    self.wfile.write(b"250 Accepted\r\n")
                else:
                    self.wfile.write(b"250 OK\r\n")

    with socketserver.TCPServer(("127.0.0.1", 0), Relay) as server:
        server.timeout = 2
        thread = threading.Thread(target=server.handle_request, daemon=True)
        thread.start()

        def inject_local_relay(_host, _port, *, timeout, context):
            return smtplib.SMTP(*server.server_address, timeout=timeout, local_hostname="localhost")

        monkeypatch.setattr(smtplib, "SMTP_SSL", inject_local_relay)
        try:
            assert mail.build_mailer(smtp_settings(smtp_security="tls")).send_code(
                RECIPIENT, CODE,
            ) is None
        finally:
            thread.join(timeout=3)
        assert not thread.is_alive()
    assert f"mail from:<{SENDER}>\r\n".encode() in received
    assert f"rcpt to:<{RECIPIENT}>\r\n".encode() in received
    assert any(CODE.encode() in line for line in received)


@pytest.mark.parametrize("result", [200, 302, 307, 429, 500, TimeoutError])
def test_resend_fixed_destination_and_redaction(
    result, credential_file, monkeypatch, capsys, caplog,
):
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example.test:3128")
    monkeypatch.setenv("SSLKEYLOGFILE", "must-not-be-opened")
    response = Mock(status=result, headers={"Location": "https://redirect.example.test/"})
    response.read.side_effect = AssertionError("Provider response body must stay unread")
    session = Mock()
    session.getresponse.return_value.__enter__ = Mock(return_value=response)
    session.getresponse.return_value.__exit__ = Mock(return_value=False)
    monkeypatch.setattr(http.client, "HTTPSConnection", factory := Mock(return_value=session))
    if result is TimeoutError:
        session.getresponse.side_effect = TimeoutError(DIAGNOSTIC)
    mailer = mail.build_mailer(resend_settings(credential_file))
    assert not factory.called
    assert TOKEN not in repr(mailer)

    if result == 200:
        assert mailer.send_code(RECIPIENT, CODE) is None
        assert capsys.readouterr() == ("", "")
        assert caplog.text == ""
    else:
        with pytest.raises(mail.MailDeliveryError, match="^Resend delivery failed\\.$") as error:
            mailer.send_code(RECIPIENT, CODE)
        assert_redacted(error, capsys, caplog, credential_file, "redirect.example.test")

    assert factory.call_count == 1
    assert factory.call_args.args == ("api.resend.com",)
    assert 0 < factory.call_args.kwargs["timeout"] <= 10
    context = factory.call_args.kwargs["context"]
    assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
    assert context.keylog_filename is None
    assert [call[0] for call in session.method_calls if call[0] in {
        "request", "getresponse", "close", "set_tunnel",
    }] == ["request", "getresponse", "close"]
    method, path, body = session.request.call_args.args
    assert (method, path) == ("POST", "/emails")
    assert session.request.call_args.kwargs["headers"]["Authorization"] == f"Bearer {TOKEN}"
    payload = json.loads(body)
    assert payload == {
        "from": SENDER, "to": [RECIPIENT], "subject": "DB Explorer sign-in code",
        "text": f"Your DB Explorer sign-in code is: {CODE}\n",
    }
    response.read.assert_not_called()


@pytest.mark.parametrize("override", [
    {"provider": "fixture"},
    {"smtp_security": "plain", "smtp_host": "127.0.0.1"},
    {"smtp_security": None},
    {"smtp_port": 0},
    {"smtp_password": TOKEN},
    {"smtp_username": "relay-user"},
    {"smtp_password_file": "secret-looking-path"},
    {"from_email": f"{SENDER}, {RECIPIENT}"},
    {"from_email": f"{SENDER}\r\nBcc: {RECIPIENT}"},
])
def test_rejects_unsafe_smtp_settings(override, capsys, caplog):
    with pytest.raises(mail.MailConfigurationError) as error:
        mail.build_mailer(smtp_settings(**override))
    assert_redacted(error, capsys, caplog, "secret-looking-path")


@pytest.mark.parametrize("override", [
    {"resend_api_key": TOKEN},
    {"resend_api_key_file": None},
    {"resend_url": "https://redirect.example.test/"},
])
def test_rejects_inline_resend_secret_or_custom_url(override, credential_file, capsys, caplog):
    settings = resend_settings(credential_file) | override
    with pytest.raises(mail.MailConfigurationError) as error:
        mail.build_mailer(settings)
    assert_redacted(error, capsys, caplog, "redirect.example.test")


@pytest.mark.parametrize("contents", [None, b"", b"token\nInjected: header", b"a" * 4097])
def test_missing_or_invalid_secret_fails_before_network(contents, tmp_path, capsys, caplog):
    path = tmp_path / TOKEN
    if contents is not None:
        path.write_bytes(contents)
    mailer = mail.build_mailer(resend_settings(str(path)))
    with pytest.raises(mail.MailDeliveryError, match="credential file") as error:
        mailer.send_code(RECIPIENT, CODE)
    assert_redacted(error, capsys, caplog, str(path), "Injected: header")


@pytest.mark.parametrize("recipient", [
    "recipient@example.test, other@example.test",
    "recipient@example.test\r\nBcc: other@example.test",
    "recipient-only",
])
def test_invalid_recipient_never_reaches_transport(recipient, monkeypatch, capsys, caplog):
    factory = Mock()
    monkeypatch.setattr(smtplib, "SMTP", factory)
    with pytest.raises(mail.MailDeliveryError, match="^SMTP delivery failed\\.$") as error:
        mail.build_mailer(smtp_settings()).send_code(recipient, CODE)
    factory.assert_not_called()
    assert_redacted(error, capsys, caplog, recipient)

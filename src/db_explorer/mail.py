"""Deliver a sign-in code supplied by the authentication layer."""

import http.client
import json
import os
import smtplib
import socket
import ssl
import stat
from contextlib import closing
from dataclasses import dataclass
from email.errors import MessageError
from email.headerregistry import Address
from email.message import EmailMessage
from pathlib import Path

_TIMEOUT_SECONDS = 10
_SECRET_LIMIT = 4096
_SUBJECT = "DB Explorer sign-in code"
_RESEND_HOST = "api.resend.com"
_RESEND_SUBJECT = "Sign-in code"
_COMMON_SETTINGS = {"provider", "from_email"}
_SMTP_SETTINGS = _COMMON_SETTINGS | {
    "smtp_host", "smtp_port", "smtp_security", "smtp_username", "smtp_password_file",
}
_RESEND_SETTINGS = _COMMON_SETTINGS | {"resend_api_key_file"}


class MailConfigurationError(ValueError):
    """Invalid mail settings."""


class MailDeliveryError(RuntimeError):
    """Delivery failed. Safe to report without provider diagnostics."""


def _mailbox(value: object) -> str:
    if isinstance(value, str) and value and all(ord(c) >= 32 and ord(c) != 127 for c in value):
        try:
            address = Address(addr_spec=value)
            if address.username and address.domain and address.addr_spec == value:
                return value
        except (ValueError, IndexError, MessageError):
            pass
    raise ValueError("Expected a single mailbox.")


def _secret_path(value: object) -> Path:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise MailConfigurationError("A mail credential file path is required.")
    return Path(value)


def _read_secret(path: Path, *, require_private_file: bool = False) -> str:
    try:
        # A nonblocking open lets us reject special files such as FIFOs before reading.
        flags = os.O_RDONLY | os.O_NONBLOCK
        if require_private_file:
            flags |= os.O_NOFOLLOW
        descriptor = os.open(path, flags)
        try:
            info = os.fstat(descriptor)
            if stat.S_ISREG(info.st_mode) and (
                not require_private_file
                or (info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) in (0o600, 0o400))
            ):
                with os.fdopen(descriptor, "rb", closefd=False) as secret_file:
                    data = secret_file.read(_SECRET_LIMIT + 1)
                if len(data) <= _SECRET_LIMIT:
                    secret = data.decode("ascii").rstrip("\r\n")
                    if secret and secret.strip() and all(32 <= ord(c) <= 126 for c in secret):
                        return secret
        finally:
            os.close(descriptor)
    except (OSError, ValueError):
        pass
    raise MailDeliveryError("Mail credential file is unavailable or invalid.")


def _tls_context() -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    return context


def _open_relay(
    path: str, timeout: float, host: str, context: ssl.SSLContext | None,
) -> socket.socket:
    stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        stream.settimeout(timeout)
        stream.connect(path)
        if context is not None:
            return context.wrap_socket(stream, server_hostname=host)
        return stream
    except BaseException:
        stream.close()
        raise


class _RelaySMTP(smtplib.SMTP):
    def __init__(
        self, host: str, port: int, path: str, context: ssl.SSLContext | None,
    ) -> None:
        self._relay_path = path
        self._relay_context = context
        # A fixed EHLO identity skips smtplib's local hostname lookup.
        super().__init__(local_hostname="[127.0.0.1]", timeout=_TIMEOUT_SECONDS)
        try:
            code, reply = self.connect(host, port)
            if code != 220:
                raise smtplib.SMTPConnectError(code, reply)
        except BaseException:
            self.close()
            raise

    def _get_socket(self, host: str, port: int, timeout: float) -> socket.socket:
        return _open_relay(self._relay_path, timeout, host, self._relay_context)


class _RelayHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, path: str, context: ssl.SSLContext) -> None:
        super().__init__(_RESEND_HOST, timeout=_TIMEOUT_SECONDS, context=context)
        self._relay_path = path

    def connect(self) -> None:
        self.sock = _open_relay(self._relay_path, self.timeout, self.host, self._context)


def _body(code: str) -> str:
    return f"Your DB Explorer sign-in code is: {code}\n"


@dataclass(frozen=True, repr=False)
class _SMTPMailer:
    sender: str
    host: str
    port: int
    security: str
    username: str | None
    password_file: Path | None
    relay_socket: str | None

    def send_code(self, email: str, code: str) -> None:
        password = _read_secret(self.password_file) if self.password_file is not None else None
        try:
            recipient = _mailbox(email)
            message = EmailMessage()
            message["From"] = self.sender
            message["To"] = recipient
            message["Subject"] = _SUBJECT
            message.set_content(_body(code))
            context = _tls_context()
            if self.relay_socket is not None:
                client = _RelaySMTP(
                    self.host, self.port, self.relay_socket,
                    context if self.security == "tls" else None,
                )
            elif self.security == "tls":
                client = smtplib.SMTP_SSL(
                    self.host, self.port, timeout=_TIMEOUT_SECONDS, context=context,
                )
            else:
                client = smtplib.SMTP(self.host, self.port, timeout=_TIMEOUT_SECONDS)
            with closing(client):
                if self.security == "starttls":
                    client.starttls(context=context)
                if self.username is not None:
                    client.login(self.username, password)
                refused = client.send_message(
                    message, from_addr=self.sender, to_addrs=[recipient],
                )
                if not refused:
                    return
        except (OSError, ValueError):
            # SMTPException inherits from OSError.
            pass
        raise MailDeliveryError("SMTP delivery failed.")


@dataclass(frozen=True, repr=False)
class _ResendMailer:
    sender: str
    api_key_file: Path
    relay_socket: str | None

    def send_code(self, email: str, code: str) -> None:
        if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdecimal():
            raise MailDeliveryError("Invalid sign-in code.")
        api_key = _read_secret(self.api_key_file, require_private_file=True)
        if " " in api_key:
            raise MailDeliveryError("Mail credential file is unavailable or invalid.")
        try:
            payload = json.dumps({
                "from": self.sender,
                "to": [_mailbox(email)],
                "subject": _RESEND_SUBJECT,
                "text": code,
            }).encode("utf-8")
            context = _tls_context()
            if self.relay_socket is not None:
                client = _RelayHTTPSConnection(self.relay_socket, context)
            else:
                client = http.client.HTTPSConnection(
                    _RESEND_HOST, timeout=_TIMEOUT_SECONDS, context=context,
                )
            with closing(client):
                client.request("POST", "/emails", payload, headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                    "User-Agent": "db-explorer",
                })
                with client.getresponse() as response:
                    if 200 <= response.status < 300:
                        return
        except (OSError, ValueError, http.client.HTTPException):
            pass
        raise MailDeliveryError("Resend delivery failed.")


def _relay_socket_path(
    path: str | os.PathLike[str] | None, require_relay: bool,
) -> str | None:
    if path is None and not require_relay:
        return None
    try:
        value = os.fspath(path)
        if isinstance(value, str) and os.path.isabs(value) and "\x00" not in value:
            os.fsencode(value)
            return value
    except (TypeError, ValueError):
        pass
    raise MailConfigurationError("An absolute mail relay socket path is required.")


def build_mailer(
    settings: dict, *, relay_socket: str | os.PathLike[str] | None = None,
    require_relay: bool = False,
) -> _SMTPMailer | _ResendMailer:
    """Build a mailer from a flat settings dictionary.

    Both providers require `provider` and a bare `from_email`.
    SMTP uses `smtp_host`, `smtp_security` (tls or starttls), and optionally
    `smtp_port` (defaults to 465 or 587 respectively). Authenticated SMTP
    requires both `smtp_username` and `smtp_password_file`.
    Resend requires `resend_api_key_file`, a regular file owned by the service
    user with mode 0600 or 0400. Credentials are read at delivery.

    The installer supplies `relay_socket` separately as an absolute path to
    a raw Unix stream relay for the configured provider. Production callers
    should set `require_relay=True` to reject missing relay configuration.
    Any supplied path selects Unix-only delivery and is dialed at send time.
    """
    if not isinstance(settings, dict):
        raise MailConfigurationError("Invalid mail settings.")
    provider = settings.get("provider")
    if provider == "smtp":
        allowed = _SMTP_SETTINGS
    elif provider == "resend":
        allowed = _RESEND_SETTINGS
    else:
        raise MailConfigurationError("Unsupported mail provider.")
    if settings.keys() - allowed:
        raise MailConfigurationError("Unsupported mail settings.")
    relay_path = _relay_socket_path(relay_socket, require_relay)

    try:
        sender = _mailbox(settings.get("from_email"))
    except ValueError:
        sender = None
    if sender is None:
        raise MailConfigurationError("Invalid mail sender.")
    if provider == "resend":
        return _ResendMailer(sender, _secret_path(settings.get("resend_api_key_file")), relay_path)
    return _build_smtp_mailer(settings, sender, relay_path)


def _build_smtp_mailer(settings: dict, sender: str, relay_socket: str | None) -> _SMTPMailer:
    host = settings.get("smtp_host")
    if not isinstance(host, str) or not host or any(
        not (c.isascii() and (c.isalnum() or c in ".-_:")) for c in host
    ):
        raise MailConfigurationError("Invalid SMTP host.")
    security = settings.get("smtp_security")
    if security not in ("tls", "starttls"):
        raise MailConfigurationError("SMTP requires TLS or STARTTLS.")
    port = settings.get("smtp_port", 465 if security == "tls" else 587)
    if type(port) is not int or not 1 <= port <= 65535:
        raise MailConfigurationError("Invalid SMTP port.")

    username = settings.get("smtp_username")
    password_file = None
    if "smtp_username" in settings or "smtp_password_file" in settings:
        if not isinstance(username, str) or not username.strip() or any(
            not 32 <= ord(c) <= 126 for c in username
        ):
            raise MailConfigurationError("Invalid SMTP username.")
        password_file = _secret_path(settings.get("smtp_password_file"))
    # A terminal root dot is DNS syntax and is excluded from the TLS name.
    if relay_socket is not None:
        host = host.removesuffix(".")
        if not host:
            raise MailConfigurationError("Invalid SMTP host.")
    return _SMTPMailer(sender, host, port, security, username, password_file, relay_socket)

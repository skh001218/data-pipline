"""Open viewer-owned PostgreSQL leases through the isolated egress gateway."""

from contextlib import ExitStack, contextmanager
from dataclasses import replace
import fcntl
from ipaddress import ip_address
import json
import os
from pathlib import Path
import re
import socket
from threading import Event, Thread
from time import monotonic

from . import postgres
from .admission import Rejected
from .db_relay import _copy
from .relay_connector import _PostgresLease
from .targets import Target


_SOCKET = "user-postgres.sock"
_TIMEOUT = 8
_POLL = 0.2
_MAX_PEM = 65_536
_WIRE_ERRORS = {"destination_denied", "dns_failed", "timeout", "connection_busy"}
# Linux uapi values for Python builds that omit the sealing constants.
_F_ADD_SEALS = getattr(fcntl, "F_ADD_SEALS", 1033)
_CA_SEALS = (getattr(fcntl, "F_SEAL_SEAL", 0x01) | getattr(fcntl, "F_SEAL_SHRINK", 0x02)
             | getattr(fcntl, "F_SEAL_GROW", 0x04) | getattr(fcntl, "F_SEAL_WRITE", 0x08))
_CERTIFICATE = re.compile(
    rb"-----BEGIN CERTIFICATE-----[\r\n]+[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----"
)


def _target_fields(target):
    if type(target) is not Target or target.engine != "postgresql":
        raise Rejected("connection_failed")
    try:
        host = str(ip_address(target.host))
    except ValueError:
        host = target.host.removesuffix(".").lower()
    return {"host": host, "port": target.port, "tls": target.tls}


def _pin(value):
    if type(value) is not str or not 1 <= len(value) <= 45 or "%" in value:
        raise ValueError("Invalid PostgreSQL pin.")
    return str(ip_address(value))


def _read_status(stream, deadline):
    response = bytearray()
    while len(response) <= 45:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError
        stream.settimeout(remaining)
        byte = stream.recv(1)
        if byte == b"\n":
            result = response.decode("ascii")
            if result in _WIRE_ERRORS:
                raise Rejected(result)
            return result
        if not byte:
            break
        response.extend(byte)
    raise ValueError("Invalid PostgreSQL egress response.")


def _exchange(stream, path, request):
    deadline = monotonic() + _TIMEOUT
    stream.settimeout(_TIMEOUT)
    try:
        stream.connect(str(path))
    except BlockingIOError:
        raise Rejected("connection_busy") from None
    if _read_status(stream, deadline) != "ready":
        raise ValueError("Invalid PostgreSQL egress response.")
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError
    stream.settimeout(remaining)
    stream.sendall(json.dumps(request, separators=(",", ":")).encode("ascii") + b"\n")
    return _read_status(stream, deadline)


def _ca_bundle(pem):
    from cryptography import x509

    data = pem.encode("ascii").strip()
    certificates = []
    while data:
        match = _CERTIFICATE.match(data)
        if match is None or len(certificates) == 32:
            raise ValueError("Invalid PostgreSQL root certificate.")
        certificates.append(match.group())
        data = data[match.end():].lstrip()
    bundle = b"\n".join(certificates) + b"\n"
    x509.load_pem_x509_certificates(bundle)
    return bundle


@contextmanager
def _root_certificate(tls, pem):
    if pem is None:
        yield "system" if tls == "verify-full" else None
        return
    if tls != "verify-full" or type(pem) is not str or not 1 <= len(pem) <= _MAX_PEM:
        raise Rejected("invalid_ca")
    try:
        bundle = _ca_bundle(pem)
    except ValueError:
        bundle = None
    if bundle is None:
        raise Rejected("invalid_ca")

    fd = os.memfd_create("dbx-pg-ca", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        with os.fdopen(os.dup(fd), "wb") as handle:
            handle.write(bundle)
        os.fchmod(fd, 0o400)
        fcntl.fcntl(fd, _F_ADD_SEALS, _CA_SEALS)
        yield f"/proc/self/fd/{fd}"
    finally:
        os.close(fd)


@contextmanager
def _bridge(upstream):
    """Give libpq a one-shot local TCP socket while retaining the TLS peer name."""
    stop = Event()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(_POLL)

        def serve():
            try:
                while not stop.is_set():
                    try:
                        client, _ = listener.accept()
                    except TimeoutError:
                        continue
                    break
                else:
                    return
                with client:
                    listener.close()
                    client.settimeout(_POLL)
                    upstream.settimeout(_POLL)
                    reverse = Thread(target=_copy, args=(upstream, client, stop),
                                     name="user-postgres-reverse", daemon=True)
                    reverse.start()
                    try:
                        _copy(client, upstream, stop)
                    finally:
                        reverse.join()
            except OSError:
                stop.set()

        address = listener.getsockname()
        worker = Thread(target=serve, name="user-postgres-bridge", daemon=True)
        worker.start()
        try:
            yield address
        finally:
            stop.set()
            worker.join()


class _UserTransport:
    def __init__(self, path):
        self.path = path

    def resolve(self, target: Target) -> str:
        fields = _target_fields(target)
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
                return _pin(_exchange(stream, self.path, {"op": "resolve", **fields}))
        except TimeoutError:
            reason = "timeout"
        except (OSError, ValueError):
            reason = "connection_failed"
        raise Rejected(reason)

    def connect(self, target: Target, pin: str, ca_pem: str | None,
                username: str, password: str) -> _PostgresLease:
        fields = _target_fields(target)
        if any(type(value) is not str or not 1 <= len(value) <= limit or not value.isprintable()
               for value, limit in ((username, 256), (password, 1024))):
            raise Rejected("permission_denied")
        try:
            request = {"op": "connect", **fields, "pin": _pin(pin)}
            with ExitStack() as resources:
                with _root_certificate(target.tls, ca_pem) as sslrootcert:
                    stream = resources.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
                    if _exchange(stream, self.path, request) != "ok":
                        raise ValueError("Invalid PostgreSQL egress response.")
                    address = resources.enter_context(_bridge(stream))
                    warnings = []
                    connection = postgres.connect(
                        replace(target, host=fields["host"]), username, password, relay_address=address,
                        sslrootcert=sslrootcert, on_public_warnings=warnings.extend,
                    )
                    resources.callback(connection.close)
                return _PostgresLease(connection, resources.pop_all(), warnings=tuple(warnings))
        except postgres.PostgresConnectionError as error:
            reason = error.reason
        except TimeoutError:
            reason = "timeout"
        except (OSError, ValueError):
            reason = "connection_failed"
        finally:
            del password
        raise Rejected(reason)


def user_transport(directory) -> _UserTransport:
    """Build the external transport. The caller owns pin storage and exact static routing."""
    root = Path(directory)
    if not root.is_absolute():
        raise ValueError("egress relay directory must be absolute")
    return _UserTransport(root / _SOCKET)

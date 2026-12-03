"""Fixed-destination TCP relay candidate for an isolated Explorer."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from functools import partial
from ipaddress import IPv4Address, IPv6Address, ip_address
from pathlib import Path
import re
from select import select
import socket
from socketserver import BaseRequestHandler, ThreadingUnixStreamServer
from threading import Thread
from types import MappingProxyType


_DB_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,39}")
_DNS_LABEL = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_NUMERIC_HOST_PART = re.compile(r"(?:[0-9]+|0[xX][0-9a-fA-F]+)")


class PolicyError(ValueError):
    """The installer-supplied destination policy cannot be enabled."""


@dataclass(frozen=True)
class Destination:
    hostname: str
    address: IPv4Address | IPv6Address
    port: int

    def connect(self, timeout):
        family = socket.AF_INET if self.address.version == 4 else socket.AF_INET6
        stream = socket.socket(family, socket.SOCK_STREAM)
        try:
            stream.settimeout(timeout)
            stream.connect((str(self.address), self.port))
        except BaseException:
            stream.close()
            raise
        return stream


def _mail_target(mail):
    provider = mail.get("provider")
    if provider == "resend":
        return "api.resend.com", 443
    if provider == "smtp":
        security = mail.get("smtp_security")
        if security in ("tls", "starttls"):
            return mail.get("smtp_host"), mail.get("smtp_port", 465 if security == "tls" else 587)
    raise PolicyError("Unsupported mail destination.")


def _destination(host, port, pin, allow_loopback):
    if type(port) is not int or not 1 <= port <= 65535:
        raise PolicyError("Destination requires a valid TCP port.")
    if not isinstance(pin, str) or "%" in pin:
        raise PolicyError("Destination requires a literal IP pin.")
    try:
        address = ip_address(pin)
    except ValueError:
        raise PolicyError("Destination requires a literal IP pin.") from None
    if (
        address.is_unspecified or address.is_multicast or address.is_link_local
        or address == IPv4Address("255.255.255.255")
        or (isinstance(address, IPv6Address) and address.ipv4_mapped is not None)
        or (address.is_loopback and not allow_loopback)
    ):
        raise PolicyError("Prohibited destination IP pin.")

    if not isinstance(host, str) or "%" in host:
        raise PolicyError("Invalid registered host.")
    try:
        literal = ip_address(host)
    except ValueError:
        name = host.removesuffix(".")
        labels = name.split(".")
        if (
            len(name) > 253 or not all(_DNS_LABEL.fullmatch(label) for label in labels)
            or all(_NUMERIC_HOST_PART.fullmatch(label) for label in labels)
        ):
            raise PolicyError("Invalid registered host.") from None
    else:
        if literal != address:
            raise PolicyError("IP pin differs from registered IP.")
    return Destination(host, address, port)


def compile_policy(install, pins, *, allow_loopback=False):
    """Compile one exact IP pin per registered DB and selected mail provider."""
    if not isinstance(install, dict) or not isinstance(pins, dict):
        raise PolicyError("Expected installation and IP pin objects.")
    connections, mail = install.get("connections"), install.get("mail")
    if not isinstance(connections, list) or not isinstance(mail, dict):
        raise PolicyError("Installation requires connections and mail.")

    targets = {}
    for entry in connections:
        if not isinstance(entry, dict):
            raise PolicyError("Invalid DB registration.")
        identifier = entry.get("id")
        if not isinstance(identifier, str) or not _DB_ID.fullmatch(identifier):
            raise PolicyError("Invalid DB registration ID.")
        route = f"db-{identifier}"
        if route in targets:
            raise PolicyError("Duplicate DB registration ID.")
        targets[route] = entry.get("host"), entry.get("port")
    if mail:
        targets["mail"] = _mail_target(mail)

    if pins.keys() != targets.keys():
        raise PolicyError("IP pins must match the registered routes exactly.")
    return MappingProxyType({
        route: _destination(host, port, pins[route], allow_loopback)
        for route, (host, port) in targets.items()
    })


class _Relay(BaseRequestHandler):
    def handle(self):
        # The listener fixes the destination before reading any client bytes.
        timeout = self.server.relay_timeout
        try:
            with self.server.destination.connect(timeout) as upstream:
                self.request.settimeout(timeout)
                peers = {self.request: upstream, upstream: self.request}
                while peers:
                    readable, _, _ = select(list(peers), [], [], timeout)
                    if not readable:
                        return
                    for source in readable:
                        data = source.recv(65536)
                        if data:
                            peers[source].sendall(data)
                        else:
                            peers.pop(source).shutdown(socket.SHUT_WR)
        except OSError:
            # A failed dial or stream ends this connection with no fallback.
            return


@contextmanager
def relay_sockets(directory: Path, install, pins, *, timeout=3, allow_loopback=False):
    """Start fixture relays in a new private directory and remove them on exit."""
    policy = compile_policy(install, pins, allow_loopback=allow_loopback)
    with ExitStack() as cleanup:
        directory.mkdir(mode=0o700)
        cleanup.callback(directory.rmdir)
        servers = []
        for route, destination in policy.items():
            path = directory / f"{route}.sock"
            server = ThreadingUnixStreamServer(str(path), _Relay, bind_and_activate=False)
            cleanup.callback(server.server_close)
            server.destination = destination
            server.relay_timeout = timeout
            server.server_bind()
            cleanup.callback(partial(path.unlink, missing_ok=True))
            path.chmod(0o600)
            servers.append(server)

        for server in servers:
            server.server_activate()
        for server in servers:
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
            thread.start()
            cleanup.callback(thread.join)
            cleanup.callback(server.shutdown)
        yield

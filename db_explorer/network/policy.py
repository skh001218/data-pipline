"""Fixed-destination TCP relay candidate for an isolated Explorer."""

from contextlib import ExitStack, contextmanager
import ctypes
from dataclasses import dataclass
from functools import partial
from ipaddress import IPv4Address, IPv6Address, ip_address, ip_network
import json
import os
from pathlib import Path
import re
from select import select
import socket
from socketserver import BaseRequestHandler, ThreadingUnixStreamServer
import stat
import sys
from threading import BoundedSemaphore, Event, Lock, Thread
from time import monotonic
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


def _host_identity(host):
    if type(host) is not str or not 1 <= len(host) <= 254 or "%" in host:
        raise PolicyError("Invalid registered host.")
    try:
        literal = ip_address(host)
    except ValueError:
        name = host.removesuffix(".").lower()
        labels = name.split(".")
        if (
            len(name) > 253 or not all(_DNS_LABEL.fullmatch(label) for label in labels)
            or all(_NUMERIC_HOST_PART.fullmatch(label) for label in labels)
        ):
            raise PolicyError("Invalid registered host.") from None
        return name
    return literal


def _literal_pin(pin):
    if type(pin) is not str or not 1 <= len(pin) <= 45 or "%" in pin:
        raise PolicyError("Destination requires a literal IP pin.")
    try:
        return ip_address(pin)
    except ValueError:
        raise PolicyError("Destination requires a literal IP pin.") from None


def _destination(host, port, pin, allow_loopback):
    if type(port) is not int or not 1 <= port <= 65535:
        raise PolicyError("Destination requires a valid TCP port.")
    address = _literal_pin(pin)
    if (
        address.is_unspecified or address.is_multicast or address.is_link_local
        or address == IPv4Address("255.255.255.255")
        or (isinstance(address, IPv6Address) and address.ipv4_mapped is not None)
        or (address.is_loopback and not allow_loopback)
    ):
        raise PolicyError("Prohibited destination IP pin.")
    identity = _host_identity(host)
    if not isinstance(identity, str) and identity != address:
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


# The gateway image ships this module and deploy.py. Keep the dynamic listener
# here so the standard gateway and host wrapper use the same policy.
_USER_SOCKET = "user-postgres.sock"
_CONTROL_BYTES = 1024
_CONTROL_TIMEOUT = 7
_DIAL_TIMEOUT = 3
_STREAM_IDLE = 300
_STREAM_LIFETIME = 43_200
_MAX_ACTIVE = 32
_ATTEMPTS_PER_SECOND = 4
_ATTEMPT_BURST = 16
_MAX_ANSWERS = 64
_PRIVATE = tuple(map(ip_network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fd00::/8")))
_PUBLIC_V6 = ip_network("2000::/3")
# Explicit special-use ranges keep behavior stable across Python ipaddress versions.
_BLOCKED = tuple(map(ip_network, (
    "0.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16",
    "168.63.129.16/32", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24",
    "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3",
    "2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20",
    "fd00:ec2::/32", "fd20:ce::/32",
)))
_BLOCKED_NAMES = frozenset({
    "localhost", "local", "localdomain", "home.arpa", "metadata", "metadata.google.internal",
    "metadata.google", "metadata.azure.internal", "metadata.aws.internal",
    "instance-data", "instance-data.ec2.internal",
})


class _DestinationDenied(PolicyError):
    """A destination is outside installer policy."""


class _DnsFailed(PolicyError):
    """The resolver did not return a complete usable answer."""


class _Interface(ctypes.Structure):
    pass


_InterfacePointer = ctypes.POINTER(_Interface)
_Interface._fields_ = [
    ("next", _InterfacePointer), ("name", ctypes.c_char_p),
    ("flags", ctypes.c_uint), ("address", ctypes.c_void_p),
    ("netmask", ctypes.c_void_p), ("broadcast", ctypes.c_void_p),
]


def _local_addresses():
    """Read all interface addresses and IPv4 broadcasts in this Linux network namespace."""
    if sys.platform != "linux":
        raise PolicyError("User PostgreSQL egress requires Linux interface enumeration.")

    libc = ctypes.CDLL(None, use_errno=True)
    libc.getifaddrs.argtypes = [ctypes.POINTER(_InterfacePointer)]
    libc.getifaddrs.restype = ctypes.c_int
    libc.freeifaddrs.argtypes = [_InterfacePointer]
    libc.freeifaddrs.restype = None
    first = _InterfacePointer()
    if libc.getifaddrs(ctypes.byref(first)):
        raise PolicyError("Could not enumerate local interface addresses.")
    addresses = set()
    try:
        item = first
        while item:
            interface = item.contents
            if interface.address:
                family = ctypes.c_ushort.from_address(interface.address).value
                if family == socket.AF_INET:
                    addresses.add(IPv4Address(ctypes.string_at(interface.address + 4, 4)))
                    if interface.flags & 0x2 and interface.broadcast:  # IFF_BROADCAST
                        addresses.add(IPv4Address(ctypes.string_at(interface.broadcast + 4, 4)))
                elif family == socket.AF_INET6:
                    addresses.add(IPv6Address(ctypes.string_at(interface.address + 8, 16)))
            item = interface.next
    finally:
        libc.freeifaddrs(first)
    if not addresses:
        raise PolicyError("No local interface addresses were available.")
    return addresses


def _config_list(config, name):
    values = config.get(name, [])
    if (type(values) is not list or len(values) > 128
            or any(type(value) is not str or not 1 <= len(value) <= 254 for value in values)):
        raise PolicyError("Invalid user PostgreSQL egress configuration list.")
    return values


@dataclass(frozen=True)
class _UserPolicy:
    private_cidrs: tuple
    deny_cidrs: tuple
    deny_hostnames: frozenset
    protected_addresses: frozenset

    def host(self, raw_host, port, tls):
        if type(port) is not int or not 1 <= port <= 65535 or tls not in ("verify-full", "disable"):
            raise PolicyError("Invalid user PostgreSQL destination.")
        host = _host_identity(raw_host)
        if isinstance(host, str):
            labels = host.split(".")
            if any(".".join(labels[index:]) in self.deny_hostnames for index in range(len(labels))):
                raise _DestinationDenied("Prohibited user PostgreSQL hostname.")
        return host

    def check_address(self, address, tls, local):
        # ISATAP embeds IPv4 in the interface ID under arbitrary IPv6 prefixes.
        is_isatap = address.version == 6 and ((int(address) >> 32) & 0xffffffff) in (0x00005efe, 0x02005efe)
        if (address in local or address in self.protected_addresses
                or is_isatap
                or any(address in cidr for cidr in self.deny_cidrs)
                or any(address in cidr for cidr in _BLOCKED)):
            raise _DestinationDenied("Prohibited user PostgreSQL address.")
        if any(address in cidr for cidr in _PRIVATE):
            if any(address in cidr for cidr in self.private_cidrs):
                return
        elif (tls == "verify-full" and address.is_global
              and (address.version == 4 or address in _PUBLIC_V6)):
            return
        raise _DestinationDenied("Prohibited user PostgreSQL address.")

    def resolve(self, host, port, tls):
        addresses = _resolve_dns(host, port) if isinstance(host, str) else [host]
        local = _local_addresses()
        for address in addresses:
            self.check_address(address, tls, local)
        return str(min(addresses, key=lambda address: (address.version, int(address))))

    def destination(self, host, port, tls, pin):
        address = _literal_pin(pin)
        if not isinstance(host, str) and host != address:
            raise _DestinationDenied("IP pin differs from the user PostgreSQL host.")
        self.check_address(address, tls, _local_addresses())
        return Destination(str(host), address, port)


def _compile_user_policy(config, protected_addresses):
    if config is None:
        return None
    fields = {"enabled", "allow_private", "private_cidrs", "deny_cidrs", "deny_hostnames"}
    if (type(config) is not dict or config.keys() - fields
            or type(config.get("enabled", False)) is not bool
            or type(config.get("allow_private", False)) is not bool):
        raise PolicyError("Invalid user PostgreSQL egress configuration.")
    try:
        private = tuple(map(ip_network, _config_list(config, "private_cidrs")))
        denied = tuple(map(ip_network, _config_list(config, "deny_cidrs")))
        names = frozenset(map(_host_identity, _config_list(config, "deny_hostnames")))
        if any(not isinstance(name, str) for name in names):
            raise ValueError
        if any(not any(network.version == block.version and network.subnet_of(block)
                       for block in _PRIVATE) for network in private):
            raise ValueError
    except ValueError:
        raise PolicyError("Invalid user PostgreSQL egress allow or deny list.") from None
    if not config.get("enabled", False):
        return None
    protected = frozenset(map(_literal_pin, protected_addresses))
    return _UserPolicy(private if config.get("allow_private", False) else (),
                       denied, names | _BLOCKED_NAMES, protected)


def _resolve_dns(host, port):
    """Use the gateway's OS resolver for both address families and validate every result."""
    addresses = set()
    count = 0
    no_data = {socket.EAI_NONAME, getattr(socket, "EAI_NODATA", socket.EAI_NONAME)}
    for family in (socket.AF_INET, socket.AF_INET6):
        try:
            records = socket.getaddrinfo(host + ".", port, family, socket.SOCK_STREAM, socket.IPPROTO_TCP)
        except socket.gaierror as error:
            if error.errno not in no_data:
                raise _DnsFailed("User PostgreSQL DNS resolution failed.") from None
            continue
        count += len(records)
        if count > _MAX_ANSWERS:
            raise _DnsFailed("Too many user PostgreSQL DNS addresses.")
        for result_family, kind, protocol, _, endpoint in records:
            address = _literal_pin(endpoint[0])
            expected_version = 4 if family == socket.AF_INET else 6
            if (result_family != family or kind != socket.SOCK_STREAM or protocol != socket.IPPROTO_TCP
                    or address.version != expected_version or endpoint[1] != port
                    or (family == socket.AF_INET6 and endpoint[2:] != (0, 0))):
                raise _DnsFailed("Invalid user PostgreSQL DNS address.")
            addresses.add(address)
    if not addresses:
        raise _DnsFailed("No user PostgreSQL DNS addresses.")
    return addresses


def _read_user_request(stream, deadline):
    data = bytearray()
    while len(data) < _CONTROL_BYTES:
        stream.settimeout(max(0.001, deadline - monotonic()))
        chunk = stream.recv(_CONTROL_BYTES - len(data))
        if monotonic() >= deadline:
            raise TimeoutError
        if not chunk:
            raise PolicyError("Incomplete user PostgreSQL request.")
        data.extend(chunk)
        if b"\n" in chunk:
            if data.count(b"\n") != 1 or not data.endswith(b"\n"):
                raise PolicyError("Invalid user PostgreSQL request.")
            break
    else:
        raise PolicyError("User PostgreSQL request exceeds its size limit.")

    def unique(pairs):
        values = dict(pairs)
        if len(values) != len(pairs):
            raise PolicyError("Duplicate user PostgreSQL request field.")
        return values

    return json.loads(data.decode("ascii"), object_pairs_hook=unique)


def _relay_user_stream(client, upstream):
    deadline = monotonic() + _STREAM_LIFETIME
    peers = {client: upstream, upstream: client}
    while peers and monotonic() < deadline:
        readable, _, _ = select(peers, [], [], min(_STREAM_IDLE, max(0, deadline - monotonic())))
        if not readable:
            return
        for source in readable:
            remaining = deadline - monotonic()
            if remaining <= 0:
                return
            data = source.recv(65536)
            if data:
                destination = peers[source]
                destination.settimeout(min(_DIAL_TIMEOUT, remaining))
                destination.sendall(data)
            else:
                peers.pop(source).shutdown(socket.SHUT_WR)


class _UserRequest(BaseRequestHandler):
    def handle(self):
        deadline = monotonic() + _CONTROL_TIMEOUT
        try:
            self._respond(b"ready\n", deadline)
            request = _read_user_request(self.request, deadline)
            if type(request) is not dict:
                return
            operation = request.get("op")
            fields = {"op", "host", "port", "tls"}
            if operation == "connect":
                fields.add("pin")
            if request.keys() != fields or operation not in ("resolve", "connect"):
                return
            policy = self.server.policy
            port, tls = request["port"], request["tls"]
            host = policy.host(request["host"], port, tls)
            if operation == "resolve":
                pin = policy.resolve(host, port, tls)
                self._respond(pin.encode("ascii") + b"\n", deadline)
                return

            # The app supplies its previously approved pin. Recheck current interface
            # addresses and policy without performing any lookup in this operation.
            destination = policy.destination(host, port, tls, request["pin"])
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            if self.server.stopping.is_set():
                return
            with destination.connect(min(remaining, _DIAL_TIMEOUT)) as upstream:
                if not self.server.track_upstream(upstream):
                    return
                try:
                    self._respond(b"ok\n", deadline)
                    try:
                        _relay_user_stream(self.request, upstream)
                    except OSError:
                        return  # The stream now carries only PostgreSQL bytes.
                finally:
                    with self.server.active_lock:
                        self.server.active.discard(upstream)
        except _DestinationDenied:
            _send_status(self.request, b"destination_denied\n")
        except _DnsFailed:
            _send_status(self.request, b"dns_failed\n")
        except TimeoutError:
            _send_status(self.request, b"timeout\n")
        except (ValueError, OSError, RecursionError):
            # Avoid disclosing raw resolver, parser and socket diagnostics.
            return

    def _respond(self, response, deadline):
        remaining = deadline - monotonic()
        if remaining <= 0 or self.server.stopping.is_set():
            raise TimeoutError
        self.request.settimeout(remaining)
        self.request.sendall(response)


def _send_status(stream, status):
    try:
        stream.setblocking(False)
        stream.sendall(status)
    except OSError:
        pass


class _UserServer(ThreadingUnixStreamServer):
    daemon_threads = True
    request_queue_size = _MAX_ACTIVE

    def __init__(self, path, policy):
        super().__init__(path, _UserRequest, bind_and_activate=False)
        self.policy = policy
        self.stopping = Event()
        self.slots = BoundedSemaphore(_MAX_ACTIVE)
        self.active = set()
        self.active_lock = Lock()
        self.tokens = _ATTEMPT_BURST
        self.last_attempt = monotonic()

    def verify_request(self, request, client_address):
        now = monotonic()
        self.tokens = min(_ATTEMPT_BURST, self.tokens + (now - self.last_attempt) * _ATTEMPTS_PER_SECOND)
        self.last_attempt = now
        if self.stopping.is_set():
            return False
        if self.tokens < 1:
            _send_status(request, b"connection_busy\n")
            return False
        self.tokens -= 1
        return True

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            _send_status(request, b"connection_busy\n")
            self.shutdown_request(request)
            return
        with self.active_lock:
            self.active.add(request)
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._release(request)
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._release(request)

    def _release(self, request):
        with self.active_lock:
            self.active.discard(request)
        self.slots.release()

    def track_upstream(self, upstream):
        with self.active_lock:
            if self.stopping.is_set():
                return False
            self.active.add(upstream)
            return True

    def stop(self):
        self.stopping.set()
        self.shutdown()
        with self.active_lock:
            for request in self.active:
                try:
                    request.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


@contextmanager
def start_user_egress(directory, config, *, protected_addresses=()):
    """Serve dynamic PostgreSQL in a profile's existing private relay directory.

    Installer config: enabled (default false), allow_private (default false),
    private_cidrs (RFC 1918 or fd00::/8 subsets), deny_cidrs, and deny_hostnames
    (case-insensitive DNS names and their descendants). Each list defaults to
    empty. Add addresses or CIDRs for installation services outside this network
    namespace. The standard gateway also protects all of its static pins.
    """
    policy = _compile_user_policy(config, protected_addresses)
    if policy is None:
        yield
        return
    directory = Path(directory)
    info = directory.lstat()
    if (not directory.is_absolute() or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid() or info.st_mode & 0o077):
        raise PolicyError("User PostgreSQL egress requires an existing private socket directory.")
    _local_addresses()
    path = directory / _USER_SOCKET
    with ExitStack() as cleanup:
        server = _UserServer(str(path), policy)
        cleanup.callback(server.server_close)
        server.server_bind()
        cleanup.callback(path.unlink, missing_ok=True)
        path.chmod(0o600)
        server.server_activate()
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05},
                        name="user-postgres-egress")
        thread.start()
        cleanup.callback(thread.join)
        cleanup.callback(server.stop)
        yield

from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import errno
from ipaddress import ip_address
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from db_explorer.admission import Rejected
from db_explorer.network import policy
from db_explorer.network.user_egress import start_user_egress
from db_explorer.targets import Target
from db_explorer import user_transport as transport


PRIVATE = "10.42.8.4"
PRIVATE_V6 = "fd12:3456::9"
CONFIG = {"enabled": True, "allow_private": True, "private_cidrs": ["10.42.8.0/24", "fd12:3456::/48"]}


@pytest.fixture
def directory():
    with TemporaryDirectory(prefix="dbxu-") as path:
        yield Path(path)


@pytest.fixture
def target():
    return Target("ux-1", "Fixture", "postgresql", "operational", "Pg-Fixture.Example.",
                  5432, "fixture", "verify-full")


def dns_records(family, *addresses):
    return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "",
             (address, 5432) if family == socket.AF_INET else (address, 5432, 0, 0))
            for address in addresses]


def test_resolve_checks_both_families_and_revalidates_saved_pin_without_dns(directory, target, monkeypatch):
    records = {socket.AF_INET: dns_records(socket.AF_INET, PRIVATE, "10.42.8.2"),
               socket.AF_INET6: dns_records(socket.AF_INET6, PRIVATE_V6)}

    def lookup(name, port, family, kind, protocol):
        assert (name, port, kind, protocol) == ("pg-fixture.example.", 5432, socket.SOCK_STREAM,
                                                socket.IPPROTO_TCP)
        return records[family]

    resolver = Mock(side_effect=lookup)
    monkeypatch.setattr(policy.socket, "getaddrinfo", resolver)
    active_addresses = {ip_address("192.0.2.50")}
    monkeypatch.setattr(policy, "_local_addresses", lambda: active_addresses.copy())

    upstream, peer = socket.socketpair()
    dials = []

    def dial(destination, timeout):
        dials.append((destination.hostname, str(destination.address), destination.port))
        assert 0 < timeout <= policy._DIAL_TIMEOUT
        return upstream

    monkeypatch.setattr(policy.Destination, "connect", dial)

    def pg_connect(pg_target, username, password, *, relay_address, sslrootcert, on_public_warnings):
        assert pg_target.host == "pg-fixture.example"
        assert (username, password, sslrootcert) == ("reader", "fixture password", "system")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
            client.settimeout(2)
            client.connect(relay_address)
            peer.settimeout(2)
            client.sendall(b"fixture startup")
            assert peer.recv(100) == b"fixture startup"
            peer.sendall(b"fixture response")
            assert client.recv(100) == b"fixture response"
        on_public_warnings(("public_temp_inherited",))
        return Mock()

    monkeypatch.setattr(transport.postgres, "connect", pg_connect)
    with closing(upstream), closing(peer), start_user_egress(directory, CONFIG):
        adapter = transport.user_transport(directory)
        path = directory / "user-postgres.sock"
        assert path.stat().st_mode & 0o777 == 0o600
        pin = adapter.resolve(target)
        assert pin == "10.42.8.2"
        assert [call.args[2] for call in resolver.call_args_list] == [socket.AF_INET, socket.AF_INET6]
        resolver.side_effect = AssertionError("dial must never resolve DNS")
        active_addresses.add(ip_address(pin))
        with pytest.raises(Rejected, match="^destination_denied$"):
            adapter.connect(target, pin, None, "reader", "fixture password")
        assert not dials
        active_addresses.remove(ip_address(pin))
        with closing(adapter.connect(target, pin, None, "reader", "fixture password")) as lease:
            assert lease.warnings == ("public_temp_inherited",)
            assert dials == [("pg-fixture.example", pin, 5432)]
        lease.connection.close.assert_called_once_with()
        assert resolver.call_count == 2
    assert not path.exists()


@pytest.mark.parametrize("bad", [
    "127.0.0.1", "127.9.8.7", "::1", "0.0.0.0", "::", "169.254.169.254",
    "168.63.129.16", "100.100.100.200", "192.0.0.192",
    "fd00:ec2::254", "fd20:ce::254", "fe80::1", "::ffff:10.42.8.4", "::10.42.8.4",
    "64:ff9b::a2a:804", "2001::1", "2002:a2a:804::1", "2001:db8::1", "3fff::1",
    "192.0.2.10", "203.0.113.10", "198.18.0.1", "255.255.255.255", "224.0.0.1",
    "ff02::1", "10.99.0.1", "fc00::1", "fd12:3456::5efe:a2a:804", "fd12:3456::200:5efe:a2a:804",
])
def test_non_dns_and_dial_reject_unsafe_addresses(bad):
    rules = policy._compile_user_policy({**CONFIG, "private_cidrs": CONFIG["private_cidrs"] + [
        "fd00:ec2::/32", "fd20:ce::/32",
    ]}, ())
    address = ip_address(bad)
    with pytest.raises(policy.PolicyError):
        rules.resolve(address, 5432, "verify-full")
    with pytest.raises(policy.PolicyError):
        rules.destination("pg-fixture.example", 5432, "verify-full", bad)


def test_allowlists_deny_lists_and_literal_binding(monkeypatch):
    monkeypatch.setattr(policy, "_local_addresses", lambda: {ip_address("10.42.8.9")})
    rules = policy._compile_user_policy(
        {**CONFIG, "deny_cidrs": ["10.42.8.6/32"], "deny_hostnames": ["Blocked.Example."]}, ["10.42.8.7"]
    )
    assert rules.destination("pg-fixture.example", 5432, "disable", PRIVATE).address == ip_address(PRIVATE)
    assert rules.destination("pg-fixture.example", 5432, "verify-full", PRIVATE_V6).address == ip_address(PRIVATE_V6)
    for address in ("10.42.8.6", "10.42.8.7", "10.42.8.9"):
        with pytest.raises(policy.PolicyError):
            rules.destination("pg-fixture.example", 5432, "verify-full", address)
    with pytest.raises(policy.PolicyError):
        rules.destination(ip_address(PRIVATE), 5432, "verify-full", PRIVATE_V6)
    for hostname in ("LOCALHOST.", "PG.BLOCKED.EXAMPLE.", "Metadata.Google.Internal"):
        with pytest.raises(policy.PolicyError):
            rules.host(hostname, 5432, "verify-full")

    disabled = policy._compile_user_policy({**CONFIG, "allow_private": False}, ())
    with pytest.raises(policy.PolicyError):
        disabled.destination("pg-fixture.example", 5432, "disable", PRIVATE)


@pytest.mark.parametrize("family,address", [(socket.AF_INET, "192.0.2.4"), (socket.AF_INET6, "2001:db8::4")])
def test_destination_dial_passes_only_the_numeric_pin(monkeypatch, family, address):
    factory = Mock()
    monkeypatch.setattr(policy.socket, "socket", factory)
    destination = policy.Destination("unresolved.example", ip_address(address), 15432)
    assert destination.connect(2) is factory.return_value
    factory.assert_called_once_with(family, socket.SOCK_STREAM)
    factory.return_value.settimeout.assert_called_once_with(2)
    factory.return_value.connect.assert_called_once_with((address, 15432))


@pytest.mark.parametrize("bad_ipv6", [dns_records(socket.AF_INET6, "::1"), socket.gaierror(socket.EAI_AGAIN, "raw")])
def test_mixed_dns_answers_or_failure_in_one_family_are_never_approved(directory, target, monkeypatch, bad_ipv6):
    def lookup(_host, _port, family, *_args):
        if family == socket.AF_INET:
            return dns_records(family, PRIVATE)
        if isinstance(bad_ipv6, socket.gaierror):
            raise bad_ipv6
        return bad_ipv6

    monkeypatch.setattr(policy.socket, "getaddrinfo", lookup)
    reason = "dns_failed" if isinstance(bad_ipv6, socket.gaierror) else "destination_denied"
    with start_user_egress(directory, CONFIG):
        with pytest.raises(Rejected, match=f"^{reason}$"):
            transport.user_transport(directory).resolve(target)


def test_missing_ipv6_is_allowed_but_dial_failure_has_no_fallback(directory, target, monkeypatch):
    def lookup(_host, _port, family, *_args):
        if family == socket.AF_INET6:
            raise socket.gaierror(socket.EAI_NONAME, "fixture has only an A record")
        return dns_records(family, PRIVATE, "10.42.8.12")

    monkeypatch.setattr(policy.socket, "getaddrinfo", lookup)
    dial = Mock(side_effect=OSError("raw host diagnostics"))
    monkeypatch.setattr(policy.Destination, "connect", lambda destination, timeout: dial(destination, timeout))
    with start_user_egress(directory, CONFIG):
        adapter = transport.user_transport(directory)
        pin = adapter.resolve(target)
        monkeypatch.setattr(policy.socket, "getaddrinfo", Mock(side_effect=AssertionError("unexpected lookup")))
        with pytest.raises(Rejected, match="^connection_failed$") as caught:
            adapter.connect(target, pin, None, "reader", "fixture password")
        assert caught.value.__context__ is None
    dial.assert_called_once()
    assert str(dial.call_args.args[0].address) == PRIVATE


@pytest.mark.parametrize("wire", [
    b"{" + b" " * 1024,
    b'{"op":"connect","op":"resolve","host":"fixture.example","port":5432,"tls":"disable"}\n',
    b'{"op":"connect","host":"fixture.example","port":5432,"tls":"disable","pin":"10.42.8.4","password":"x"}\n',
    b'{"op":"connect","host":"fixture.example","port":true,"tls":"disable","pin":"10.42.8.4"}\n',
])
def test_control_rejects_oversized_or_invalid_requests(directory, monkeypatch, wire):
    dial = Mock(side_effect=AssertionError("unexpected dial"))
    monkeypatch.setattr(policy.Destination, "connect", dial)
    with start_user_egress(directory, CONFIG), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(2)
        client.connect(str(directory / "user-postgres.sock"))
        assert client.recv(6) == b"ready\n"
        client.sendall(wire)
        try:
            assert client.recv(100) == b""
        except ConnectionResetError:
            pass
    dial.assert_not_called()


def test_rate_limit_returns_busy_before_reading_a_request(directory, target, monkeypatch):
    monkeypatch.setattr(policy, "_ATTEMPT_BURST", 1)
    monkeypatch.setattr(policy, "_ATTEMPTS_PER_SECOND", 0)
    with start_user_egress(directory, CONFIG):
        adapter = transport.user_transport(directory)
        literal = replace(target, host=PRIVATE)
        assert adapter.resolve(literal) == PRIVATE
        with pytest.raises(Rejected, match="^connection_busy$"):
            adapter.resolve(literal)


def test_concurrent_attempts_are_bounded_and_slots_reused(directory, target, monkeypatch):
    monkeypatch.setattr(policy, "_MAX_ACTIVE", 1)
    with start_user_egress(directory, CONFIG), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as pending:
        pending.settimeout(2)
        pending.connect(str(directory / "user-postgres.sock"))
        assert pending.recv(6) == b"ready\n"
        adapter = transport.user_transport(directory)
        literal = replace(target, host=PRIVATE)
        with pytest.raises(Rejected, match="^connection_busy$"):
            adapter.resolve(literal)
        pending.shutdown(socket.SHUT_RDWR)
        for _ in range(10):
            try:
                assert adapter.resolve(literal) == PRIVATE
                break
            except Rejected as error:
                assert str(error) == "connection_busy"
                Event().wait(0.01)
        else:
            pytest.fail("Concurrent request did not release its slot")


def test_control_deadline_returns_fixed_timeout(directory, target, monkeypatch):
    monkeypatch.setattr(policy, "_CONTROL_TIMEOUT", 0.05)
    release = Event()

    def lookup(_host, _port, family, *_args):
        release.wait(0.10)
        return dns_records(family, PRIVATE) if family == socket.AF_INET else []

    monkeypatch.setattr(policy.socket, "getaddrinfo", lookup)
    with start_user_egress(directory, CONFIG):
        with pytest.raises(Rejected, match="^timeout$"):
            transport.user_transport(directory).resolve(target)


def test_disabled_user_socket_leaves_existing_static_routes_alone(directory):
    with start_user_egress(directory, None):
        assert not list(directory.iterdir())
    assert directory.is_dir()
    with pytest.raises(policy.PolicyError):
        with start_user_egress(directory, {**CONFIG, "private_cidrs": ["0.0.0.0/0"]}):
            pytest.fail("Unsafe private allowlist was accepted.")


def test_gateway_shutdown_closes_active_streams(directory, target, monkeypatch):
    upstream, peer = socket.socketpair()
    monkeypatch.setattr(policy.Destination, "connect", Mock(return_value=upstream))
    with closing(upstream), closing(peer), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        with start_user_egress(directory, CONFIG):
            request = {"op": "connect", "host": target.host, "port": target.port,
                       "tls": target.tls, "pin": PRIVATE}
            assert transport._exchange(stream, directory / "user-postgres.sock", request) == "ok"
        stream.settimeout(2)
        peer.settimeout(2)
        assert stream.recv(1) == b""
        assert peer.recv(1) == b""


def test_local_address_enumeration_includes_loopback():
    assert ip_address("127.0.0.1") in policy._local_addresses()


@pytest.fixture
def certificate_pem():
    from cryptography import x509
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.x509.oid import NameOID

    key = Ed25519PrivateKey.generate()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Test CA")])
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(1).not_valid_before(now).not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, None)
    )
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def test_custom_ca_is_sealed_memory_only_and_connection_scoped(directory, target, monkeypatch, certificate_pem):
    upstream, peer = socket.socketpair()
    paths = []

    def pg_connect(_target, _username, _password, *, relay_address, sslrootcert, on_public_warnings):
        assert sslrootcert.startswith("/proc/self/fd/")
        path = Path(sslrootcert)
        paths.append(path)
        assert path.read_text() == certificate_pem
        assert path.stat().st_mode & 0o777 == 0o400
        fd = int(path.name)
        with pytest.raises(OSError) as caught:
            os.ftruncate(fd, 0)
        assert caught.value.errno == errno.EPERM
        return Mock()

    monkeypatch.setattr(transport.postgres, "connect", pg_connect)
    monkeypatch.setattr(policy.Destination, "connect", Mock(return_value=upstream))
    with closing(upstream), closing(peer), start_user_egress(directory, CONFIG):
        adapter = transport.user_transport(directory)
        with closing(adapter.connect(target, PRIVATE, certificate_pem, "reader", "fixture password")):
            assert paths and not paths[0].exists()


@pytest.mark.parametrize("pem", [
    "not a certificate", "-----BEGIN CERTIFICATE-----\nYmFk\n-----END CERTIFICATE-----\n",
    "-----BEGIN PRIVATE KEY-----\nYmFk\n-----END PRIVATE KEY-----\n", "", " ",
])
def test_invalid_ca_is_rejected_before_egress(directory, target, monkeypatch, pem):
    exchange = Mock(side_effect=AssertionError("unexpected control request"))
    monkeypatch.setattr(transport, "_exchange", exchange)
    adapter = transport.user_transport(directory)
    with pytest.raises(Rejected, match="^invalid_ca$") as caught:
        adapter.connect(target, PRIVATE, pem, "reader", "fixture password")
    assert caught.value.__context__ is None
    exchange.assert_not_called()

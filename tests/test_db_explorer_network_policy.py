"""F-29 candidate verification using only temporary files and loopback sockets."""

from ipaddress import ip_address
from pathlib import Path
from select import select
import socket
from socketserver import ThreadingUnixStreamServer
import sys
from tempfile import TemporaryDirectory

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from db_explorer.network.policy import PolicyError, compile_policy, relay_sockets
from db_explorer.network.verify_policy import verify


@pytest.fixture
def registration():
    return {"connections": [{"id": "source", "host": "source.test", "port": 5432}], "mail": {}}


def test_real_unix_to_loopback_relays(monkeypatch):
    def unexpected_lookup(*args, **kwargs):
        pytest.fail("Relay attempted DNS resolution.")

    monkeypatch.setattr(socket, "getaddrinfo", unexpected_lookup)
    verify()


@pytest.mark.parametrize(
    ("mail", "target"),
    [
        ({"provider": "smtp", "smtp_security": "tls", "smtp_host": "mail.test"}, ("mail.test", 465)),
        ({"provider": "smtp", "smtp_security": "starttls", "smtp_host": "mail.test"}, ("mail.test", 587)),
        ({"provider": "resend"}, ("api.resend.com", 443)),
    ],
)
def test_mail_target_uses_selected_provider(mail, target):
    policy = compile_policy({"connections": [], "mail": mail}, {"mail": "2001:db8::10"})
    destination = policy["mail"]
    assert (destination.hostname, destination.port) == target
    assert destination.address == ip_address("2001:db8::10")


@pytest.mark.parametrize("mail", [{"provider": "unknown"}, {"provider": "smtp", "smtp_security": "plain"}])
def test_invalid_mail_blocks_entire_policy(registration, mail):
    registration["mail"] = mail
    with pytest.raises(PolicyError):
        compile_policy(registration, {"db-source": "192.0.2.1", "mail": "192.0.2.2"})


@pytest.mark.parametrize(
    "pins",
    [
        {},
        {"db-source": "192.0.2.1", "mail": "192.0.2.2"},
        {"db-source": "192.0.2.1", "db-extra": "192.0.2.1"},
        {"db-source": "source.test"},
        {"db-source": "192.0.2.0/24"},
        {"db-source": "127.0.0.1"},
        {"db-source": "0.0.0.0"},
        {"db-source": "255.255.255.255"},
        {"db-source": "169.254.169.254"},
        {"db-source": "ff02::1"},
        {"db-source": "fe80::1%eth0"},
        {"db-source": "::ffff:192.0.2.1"},
    ],
)
def test_missing_extra_or_invalid_pins_fail_closed(registration, pins):
    with pytest.raises(PolicyError):
        compile_policy(registration, pins)


@pytest.mark.parametrize(
    "invalid",
    [
        {"id": "../source"}, {"id": ""}, {"host": ""}, {"host": "192.0.2.2"},
        {"host": "https://source.test"}, {"host": "0x7f.1"}, {"port": 0},
        {"port": 65536}, {"port": True}, {"port": "5432"},
    ],
)
def test_invalid_registration_fails_closed(registration, invalid):
    registration["connections"][0].update(invalid)
    with pytest.raises(PolicyError):
        compile_policy(registration, {"db-source": "192.0.2.1"})


def test_duplicate_id_cannot_override_registration(registration):
    registration["connections"].append({"id": "source", "host": "other.test", "port": 5433})
    with pytest.raises(PolicyError, match="Duplicate"):
        compile_policy(registration, {"db-source": "192.0.2.1"})


def test_policy_is_a_snapshot(registration):
    pins = {"db-source": "192.0.2.1"}
    policy = compile_policy(registration, pins)
    registration["connections"][0]["port"] = 9999
    pins["db-source"] = "192.0.2.2"
    assert policy["db-source"].port == 5432
    assert policy["db-source"].address == ip_address("192.0.2.1")
    with pytest.raises(TypeError):
        policy["db-extra"] = policy["db-source"]


def test_empty_install_exposes_no_routes(tmp_path):
    directory = tmp_path / "relay"
    with relay_sockets(directory, {"connections": [], "mail": {}}, {}):
        assert list(directory.iterdir()) == []
    assert not directory.exists()


def test_invalid_install_creates_no_relay_directory(tmp_path, registration):
    directory = tmp_path / "relay"
    registration["connections"].append({"id": "mart", "host": "mart.test", "port": 5433})
    with pytest.raises(PolicyError):
        with relay_sockets(directory, registration, {"db-source": "192.0.2.1", "db-mart": "bad"}):
            pytest.fail("Invalid policy was started.")
    assert not directory.exists()


def test_startup_preserves_existing_socket_directory(tmp_path):
    directory = tmp_path / "relay"
    directory.mkdir()
    marker = directory / "marker"
    marker.touch()
    with pytest.raises(FileExistsError):
        with relay_sockets(directory, {"connections": [], "mail": {}}, {}):
            pytest.fail("Reused an existing relay directory.")
    assert marker.is_file()


def test_bind_failure_removes_partial_policy(monkeypatch, registration):
    bind = ThreadingUnixStreamServer.server_bind

    def fail_source(self):
        if self.server_address.endswith("db-source.sock"):
            raise OSError("synthetic bind failure")
        bind(self)

    registration["connections"].insert(0, {"id": "mart", "host": "mart.test", "port": 5433})
    pins = {"db-mart": "192.0.2.1", "db-source": "192.0.2.2"}
    monkeypatch.setattr(ThreadingUnixStreamServer, "server_bind", fail_source)
    with TemporaryDirectory(prefix="dbx-") as temporary:
        directory = Path(temporary) / "relay"
        with pytest.raises(OSError, match="synthetic bind failure"):
            with relay_sockets(directory, registration, pins):
                pytest.fail("Partially bound policy was started.")
        assert not directory.exists()


def test_failed_dial_does_not_fall_back(registration):
    with (
        TemporaryDirectory(prefix="dbx-") as temporary,
        socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unavailable,
        socket.socket(socket.AF_INET, socket.SOCK_STREAM) as trap,
        socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client,
    ):
        unavailable.bind(("127.0.0.1", 0))
        port = unavailable.getsockname()[1]
        trap.bind(("127.0.0.2", port))
        trap.listen()
        registration["connections"][0]["port"] = port
        directory = Path(temporary) / "relay"
        with relay_sockets(directory, registration, {"db-source": "127.0.0.1"}, allow_loopback=True):
            client.settimeout(3)
            client.connect(str(directory / "db-source.sock"))
            assert client.recv(1) == b""
            assert not select([trap], [], [], 0)[0]

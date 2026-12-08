import logging
import socket
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock

import psycopg
import pytest

from db_explorer import postgres, source_transport
from db_explorer.admission import Rejected
from db_explorer.relay_connector import relay_connector
from db_explorer.source_transport import source_connector
from db_explorer.targets import TargetRegistry


@pytest.fixture
def target():
    return TargetRegistry([{
        "id": "source", "name": "Source", "engine": "postgresql", "tab": "operational",
        "host": "pg-fixture.invalid", "port": 5432, "database": "source", "tls": "verify-full",
    }]).resolve("source")


@pytest.fixture
def driver(monkeypatch):
    monkeypatch.delenv("PGSERVICE", raising=False)
    driver = MagicMock()
    monkeypatch.setattr(psycopg, "connect", driver)
    connection = driver.return_value
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (True, False)
    return driver, connection, cursor


@pytest.fixture
def relay(monkeypatch):
    events = []

    @contextmanager
    def bridge(path):
        events.append(path)
        try:
            yield "127.0.0.1", 15432
        finally:
            events.append("bridge closed")

    monkeypatch.setattr(source_transport, "loopback_bridge", bridge)
    monkeypatch.setattr("db_explorer.db_relay.loopback_bridge", bridge)
    return events


def test_source_startup_and_direct_replication_exception(tmp_path, target, driver, relay):
    dial, connection, cursor = driver
    original = postgres._PRIVILEGES
    source_sql = original.replace(
        " OR r.rolreplication OR ", " OR (r.rolreplication AND r.rolname <> session_user) OR ",
    )
    assert source_sql != original

    def check_replication_login(query, params):
        assert connection.read_only is True
        assert params == ("collector",)
        assert query in (original, source_sql)
        cursor.fetchone.return_value = (True, query == original)

    cursor.execute.side_effect = check_replication_login
    connection.close.side_effect = lambda: relay.append("connection closed")
    resource = source_connector(tmp_path)(target, "collector", "fake password host=elsewhere")
    try:
        assert resource.connection is connection
        dial.assert_called_once_with(
            host=target.host, hostaddr="127.0.0.1", port=15432, dbname=target.database,
            user="collector", password="fake password host=elsewhere", connect_timeout=10,
            sslmode="verify-full", gssencmode="disable", sslsni="1", target_session_attrs="any",
            require_auth="scram-sha-256,md5,password", application_name="db_explorer",
            replication="false", options="-c default_transaction_read_only=on -c statement_timeout=10000 "
            "-c search_path=pg_catalog -c role=none",
        )
        cursor.execute.assert_called_once_with(source_sql, ("collector",))
        connection.rollback.assert_called_once_with()
        assert relay == [tmp_path / "db-source.sock"]
    finally:
        resource.close()
    resource.close()
    assert relay == [tmp_path / "db-source.sock", "connection closed", "bridge closed"]

    with pytest.raises(Rejected, match="^read_only_required$"):
        relay_connector(tmp_path)(target, "collector", "fake password")
    cursor.execute.assert_called_with(original, ("collector",))


@pytest.mark.parametrize(("row", "reason"), [
    ((True, True), "read_only_required"),
    ((False, False), "connection_failed"),
    ((True, None), "connection_failed"),
    (None, "connection_failed"),
])
def test_rejected_privileges_or_settings_close_resources(tmp_path, target, driver, relay, row, reason):
    _, connection, cursor = driver
    cursor.fetchone.return_value = row
    connection.close.side_effect = lambda: relay.append("connection closed")
    with pytest.raises(Rejected, match=f"^{reason}$"):
        source_connector(tmp_path)(target, "collector", "fake password")
    connection.rollback.assert_not_called()
    assert relay == [tmp_path / "db-source.sock", "connection closed", "bridge closed"]


@pytest.mark.parametrize(("stage", "error_type", "reason"), [
    ("open", psycopg.OperationalError, "connection_failed"),
    ("open", psycopg.errors.InvalidPassword, "permission_denied"),
    ("open", psycopg.errors.ConnectionTimeout, "timeout"),
    ("check", psycopg.errors.QueryCanceled, "timeout"),
    ("check", psycopg.errors.InsufficientPrivilege, "permission_denied"),
    ("rollback", psycopg.OperationalError, "connection_failed"),
])
def test_startup_failures_are_sanitized(tmp_path, target, driver, relay, caplog, stage, error_type, reason):
    dial, connection, cursor = driver
    caplog.set_level(logging.DEBUG, logger="psycopg")
    secret = "fake private driver diagnostic"

    def fail(*args, **kwargs):
        logging.getLogger("psycopg").debug(secret)
        raise error_type(secret)

    {"open": dial, "check": cursor.execute, "rollback": connection.rollback}[stage].side_effect = fail
    with pytest.raises(Rejected, match=f"^{reason}$") as error:
        source_connector(tmp_path)(target, "collector", secret)
    assert error.value.__context__ is None
    assert error.value.__cause__ is None
    assert secret not in caplog.text
    assert connection.close.call_count == (0 if stage == "open" else 1)
    assert relay == [tmp_path / "db-source.sock", "bridge closed"]
    logging.getLogger("psycopg").debug("driver logging resumed")
    assert "driver logging resumed" in caplog.text


def test_public_temp_is_diagnosed_but_never_admitted(tmp_path, target, driver, relay):
    _, connection, cursor = driver
    cursor.fetchone.side_effect = [(True, True), (True,)]
    with pytest.raises(Rejected, match='^public_temp_required_revoke$'):
        source_connector(tmp_path)(target, 'collector', 'disposable credential')
    cursor.execute.assert_called_with(source_transport._PUBLIC_TEMP)
    connection.close.assert_called_once()
    assert relay[-1] == 'bridge closed'


def test_invalid_inputs_and_libpq_service_fail_before_dial(tmp_path, target, driver, relay, monkeypatch):
    dial, _, _ = driver
    with pytest.raises(ValueError, match="absolute"):
        source_connector("relative/path")
    connect = source_connector(tmp_path)
    for candidate in ({"id": target.id}, replace(target, engine="clickhouse", tab="mart")):
        with pytest.raises(Rejected, match="^connection_failed$"):
            connect(candidate, "collector", "fake password")
    for user, password in (("", "secret"), ("collector", ""), ("collector", "bad\x00password")):
        with pytest.raises(Rejected, match="^permission_denied$"):
            connect(target, user, password)
    monkeypatch.setenv("PGSERVICE", "outside-installation")
    with pytest.raises(Rejected, match="^connection_failed$"):
        connect(target, "collector", "fake password")
    assert relay == []
    dial.assert_not_called()


def test_relay_failure_is_sanitized_without_fallback(tmp_path, target, driver, monkeypatch):
    dial, _, _ = driver

    def broken_bridge(path):
        raise OSError(f"private relay path {path}")

    monkeypatch.setattr(source_transport, "loopback_bridge", broken_bridge)
    with pytest.raises(Rejected, match="^connection_failed$") as error:
        source_connector(tmp_path)(target, "collector", "fake password")
    assert error.value.__context__ is None
    dial.assert_not_called()


@pytest.mark.parametrize("address", [(None, 15432), ("192.0.2.1", 15432), ("127.0.0.1", 0)])
def test_invalid_relay_address_never_reaches_driver(tmp_path, target, driver, monkeypatch, address):
    dial, _, _ = driver
    bridge = MagicMock()
    bridge.return_value.__enter__.return_value = address
    monkeypatch.setattr(source_transport, "loopback_bridge", bridge)
    with pytest.raises(Rejected, match="^connection_failed$"):
        source_connector(tmp_path)(target, "collector", "fake password")
    dial.assert_not_called()
    bridge.return_value.__exit__.assert_called_once()


def test_connector_routes_through_installer_socket(target, driver):
    dial, connection, _ = driver
    with TemporaryDirectory(prefix="dbx-source-", dir="/tmp") as directory:
        path = Path(directory) / "db-source.sock"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(str(path))
            listener.listen()
            listener.settimeout(3)

            def establish(**kwargs):
                assert kwargs["hostaddr"] == "127.0.0.1"
                with socket.create_connection((kwargs["hostaddr"], kwargs["port"]), timeout=3) as client:
                    peer, _ = listener.accept()
                    with peer:
                        peer.sendall(b"x")
                        assert client.recv(1) == b"x"
                return connection

            dial.side_effect = establish
            resource = source_connector(directory)(target, "collector", "fake password")
            resource.close()
    connection.close.assert_called_once_with()

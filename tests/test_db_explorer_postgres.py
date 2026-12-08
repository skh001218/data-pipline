import logging
import os
import secrets
import shutil
import socket
import subprocess
import traceback
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock

import psycopg
import pytest
from psycopg import errors, sql

from db_explorer import postgres
from db_explorer.postgres import PostgresConnectionError, connect
from db_explorer.targets import Target


@pytest.fixture
def target():
    return Target("operational", "Test PostgreSQL", "postgresql", "operational",
                  "pg-fixture.invalid", 5432, "postgres", "verify-full")


@pytest.fixture
def driver(monkeypatch):
    driver = MagicMock()
    driver.return_value.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        True, False
    )
    monkeypatch.setattr(postgres.psycopg, "connect", driver)
    return driver


def test_connect_uses_registered_tls_identity_and_validates_before_return(target, driver):
    password = secrets.token_urlsafe(24) + " host=elsewhere '\\"
    connection = connect(target, "quoted user", password, relay_address=("127.0.0.1", 15432))

    kwargs = driver.call_args.kwargs
    assert driver.call_args.args == ()
    assert kwargs["host"] == target.host
    assert kwargs["hostaddr"] == "127.0.0.1"
    assert kwargs["port"] == 15432
    assert kwargs["dbname"] == target.database
    assert kwargs["user"] == "quoted user"
    assert kwargs["password"] == password
    assert kwargs["sslmode"] == "verify-full"
    assert kwargs["gssencmode"] == "disable"
    assert kwargs["sslsni"] == "1"
    assert kwargs["connect_timeout"] == 10
    assert "sslrootcert" not in kwargs
    assert connection.read_only is True
    cursor = connection.cursor.return_value.__enter__.return_value
    assert cursor.execute.call_args.args[1] == ("quoted user",)
    connection.rollback.assert_called_once_with()
    connection.close.assert_not_called()


def test_explicit_root_and_public_grants_are_opt_in(target, driver):
    cursor = driver.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [(True, False), (True, True)]
    warnings = []
    connect(target, "reader", "fixture password", relay_address=("127.0.0.1", 5432),
            sslrootcert="system", on_public_warnings=warnings.extend)
    assert driver.call_args.kwargs["sslrootcert"] == "system"
    assert driver.call_args.kwargs["sslcertmode"] == "disable"
    assert driver.call_args.kwargs["sslnegotiation"] == "postgres"
    assert warnings == ["public_temp_inherited", "public_large_object_inherited"]
    assert cursor.execute.call_count == 2


def test_invalid_public_grants_result_closes_the_connection(target, driver):
    connection = driver.return_value
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [(True, False), (True, None)]
    warnings = []
    with pytest.raises(PostgresConnectionError, match="^connection_failed$"):
        connect(target, "reader", "fixture password", on_public_warnings=warnings.extend)
    assert not warnings
    connection.close.assert_called_once_with()


def test_invalid_target_relay_and_credentials_fail_before_dialing(target, driver):
    for candidate, user, password, relay, reason in (
        ({"host": target.host}, "reader", "pass", None, "connection_failed"),
        (replace(target, engine="clickhouse", tab="mart"), "reader", "pass", None, "connection_failed"),
        (target, "reader", "pass", ("192.0.2.1", 5432), "connection_failed"),
        (target, "reader", "pass", ("127.0.0.1", 0), "connection_failed"),
        (target, "reader", "pass", ("localhost", 5432), "connection_failed"),
        (target, "reader", "pass", ("127.0.0.1",), "connection_failed"),
        (target, "reader", "", None, "permission_denied"),
        (target, "reader", "bad\x00pass", None, "permission_denied"),
    ):
        with pytest.raises(PostgresConnectionError, match=f"^{reason}$") as exc:
            connect(candidate, user, password, relay_address=relay)
        assert exc.value.reason == reason
    driver.assert_not_called()


def test_libpq_service_definitions_are_not_used(target, driver, monkeypatch):
    monkeypatch.setenv("PGSERVICE", "another-service")
    with pytest.raises(PostgresConnectionError, match="^connection_failed$"):
        connect(target, "reader", "pass")
    driver.assert_not_called()


@pytest.mark.parametrize(
    ("row", "reason"),
    [((True, True), "read_only_required"), ((False, False), "connection_failed"),
     ((True, None), "connection_failed"), (None, "connection_failed")],
)
def test_close_when_privileges_or_session_settings_fail(target, driver, row, reason):
    connection = driver.return_value
    connection.cursor.return_value.__enter__.return_value.fetchone.return_value = row
    with pytest.raises(PostgresConnectionError) as exc:
        connect(target, "reader", "pass")
    assert exc.value.reason == reason
    connection.close.assert_called_once_with()


@pytest.mark.parametrize(
    ("error_class", "opening", "reason"),
    [
        (psycopg.OperationalError, True, "connection_failed"),
        (errors.InvalidPassword, True, "permission_denied"),
        (errors.ConnectionTimeout, True, "timeout"),
        (errors.InsufficientPrivilege, False, "permission_denied"),
        (errors.QueryCanceled, False, "timeout"),
    ],
)
def test_failures_are_closed_and_redacted(target, driver, caplog, error_class, opening, reason):
    secret = secrets.token_urlsafe(24)
    caplog.set_level(logging.DEBUG, logger="psycopg")

    def fail(*args, **kwargs):
        logging.getLogger("psycopg").debug("raw driver diagnostic %s", secret)
        raise error_class(secret)

    if opening:
        driver.side_effect = fail
    else:
        driver.return_value.cursor.return_value.__enter__.return_value.execute.side_effect = fail
    with pytest.raises(PostgresConnectionError) as exc:
        connect(target, "reader", secret)
    assert exc.value.reason == reason
    assert exc.value.__context__ is None
    assert exc.value.__cause__ is None
    assert secret not in "".join(traceback.format_exception(exc.value))
    assert secret not in caplog.text
    logging.getLogger("psycopg").debug("normal driver logging resumed")
    assert "normal driver logging resumed" in caplog.text
    assert driver.return_value.close.call_count == (0 if opening else 1)


@pytest.fixture(scope="module")
def cluster():
    """Start a disposable PostgreSQL cluster, with a private admin socket."""
    bin_dir = os.environ.get("DB_EXPLORER_TEST_PG_BIN")
    initdb = str(Path(bin_dir) / "initdb") if bin_dir else shutil.which("initdb")
    if initdb is None or os.geteuid() == 0:
        pytest.skip("requires local PostgreSQL binaries and a non-root test user")
    pg_ctl = str(Path(initdb).with_name("pg_ctl"))
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("requires OpenSSL for the disposable PostgreSQL certificate")

    with TemporaryDirectory(prefix="dbxpg-") as path:
        root = Path(path)
        data = root / "data"
        cert = root / "certificate.pem"
        key = root / "key.pem"
        subprocess.run(
            [openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=pg-fixture.invalid", "-addext", "subjectAltName=DNS:pg-fixture.invalid",
             "-out", str(cert), "-keyout", str(key)],
            check=True, capture_output=True, timeout=10,
        )
        key.chmod(0o600)
        subprocess.run(
            [initdb, "-D", str(data), "--no-locale", "--encoding=UTF8", "--username=dbx_admin",
             "--auth-local=trust", "--auth-host=scram-sha-256"],
            check=True, capture_output=True, timeout=20,
        )
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            port = reserve.getsockname()[1]
        options = (
            f"-h 127.0.0.1 -p {port} -k {root} -c ssl=on "
            f"-c ssl_cert_file={cert} -c ssl_key_file={key} -c lc_messages=C"
        )
        try:
            start = subprocess.run(
                [pg_ctl, "-D", str(data), "-l", str(root / "server.log"),
                 "-o", options, "-w", "-t", "5", "start"],
                capture_output=True, text=True, timeout=8,
            )
            if start.returncode:
                pytest.fail(start.stderr + (root / "server.log").read_text())
            with psycopg.connect(host=str(root), port=port, dbname="postgres",
                                 user="dbx_admin", autocommit=True) as admin:
                yield admin, port, cert
        finally:
            subprocess.run([pg_ctl, "-D", str(data), "-m", "immediate", "-w", "-t", "5", "stop"],
                           capture_output=True, timeout=8)


@pytest.fixture(scope="module")
def roles(cluster):
    admin, _, _ = cluster
    password = secrets.token_urlsafe(24) + " host='elsewhere'\\"
    grants = {
        "reader": "GRANT read_group TO reader",
        "direct_writer": "GRANT INSERT ON public.items TO direct_writer",
        "inherited_writer": "GRANT write_group TO inherited_writer",
        "set_role_writer NOINHERIT": "GRANT write_group TO set_role_writer",
        "column_writer": "GRANT UPDATE (id) ON public.items TO column_writer",
        "schema_creator": "GRANT CREATE ON SCHEMA public TO schema_creator",
        "database_creator": "GRANT CREATE ON DATABASE postgres TO database_creator",
        "temp_creator": "GRANT TEMP ON DATABASE postgres TO temp_creator",
        "sequence_writer": "GRANT USAGE ON SEQUENCE public.counter TO sequence_writer",
        "large_object_writer": "GRANT UPDATE ON LARGE OBJECT 42421 TO large_object_writer",
        "role_admin": "GRANT read_group TO role_admin WITH ADMIN OPTION",
        "object_owner": "ALTER TABLE public.owned_object OWNER TO object_owner",
        "server_admin SUPERUSER": "",
        "role_creator CREATEROLE": "",
        "builtin_writer": "GRANT pg_write_all_data TO builtin_writer",
        "blocked": "REVOKE CONNECT ON DATABASE postgres FROM blocked",
    }
    admin.execute("REVOKE TEMP, CONNECT ON DATABASE postgres FROM PUBLIC")
    admin.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
    admin.execute("CREATE TABLE public.items (id integer)")
    admin.execute("INSERT INTO public.items VALUES (42)")
    admin.execute("CREATE SEQUENCE public.counter")
    admin.execute("SELECT lo_create(42421)")
    admin.execute("CREATE TABLE public.owned_object (id integer)")
    admin.execute("CREATE ROLE write_group")
    admin.execute("GRANT DELETE ON public.items TO write_group")
    admin.execute("CREATE ROLE read_group")
    admin.execute("GRANT SELECT ON public.items TO read_group")
    for role_spec, grant in grants.items():
        name, _, attributes = role_spec.partition(" ")
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} {}").format(
            sql.Identifier(name), sql.Literal(password), sql.SQL(attributes)
        ))
        admin.execute(sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(sql.Identifier(name)))
        if grant:
            admin.execute(grant)
    admin.execute("REVOKE ALL ON public.owned_object FROM object_owner")
    return password


def test_real_reader_has_server_read_only_and_ten_second_timeout(target, cluster, roles, monkeypatch):
    _, port, _ = cluster
    # Startup and routing-related environment values must yield to explicit admission settings.
    monkeypatch.setenv("PGHOSTADDR", "192.0.2.1")
    monkeypatch.setenv("PGOPTIONS", "-c statement_timeout=0 -c default_transaction_read_only=off")
    target = replace(target, host="127.0.0.1", port=port, tls="disable")
    with closing(connect(target, "reader", roles)) as connection:
        assert connection.execute("SELECT id FROM public.items").fetchone() == (42,)
        assert connection.execute("SHOW transaction_read_only").fetchone() == ("on",)
        assert connection.execute("SHOW statement_timeout").fetchone() == ("10s",)
        with pytest.raises(errors.ReadOnlySqlTransaction):
            connection.execute("CREATE TEMP TABLE read_only_probe (id integer)")
        connection.rollback()
        with pytest.raises(errors.QueryCanceled, match="statement timeout"):
            connection.execute("SELECT pg_sleep(11)")
    assert connection.closed


@pytest.mark.parametrize(
    "username",
    ["direct_writer", "inherited_writer", "set_role_writer", "column_writer", "schema_creator",
     "database_creator", "temp_creator", "sequence_writer", "large_object_writer", "role_admin", "object_owner",
     "server_admin", "role_creator", "builtin_writer"],
)
def test_real_writable_or_privileged_roles_are_denied(target, cluster, roles, username):
    _, port, _ = cluster
    target = replace(target, host="127.0.0.1", port=port, tls="disable")
    with pytest.raises(PostgresConnectionError, match="^read_only_required$"):
        connect(target, username, roles)


def test_public_temp_only_admitted_but_temp_creation_stays_blocked(target, cluster, roles):
    from db_explorer.select_policy import SelectRejected, parse_select

    admin, port, _ = cluster
    target = replace(target, host="127.0.0.1", port=port, tls="disable")
    large_objects = admin.execute("SELECT count(*) FROM pg_largeobject_metadata").fetchone()
    admin.execute("GRANT TEMP ON DATABASE postgres TO PUBLIC")
    admin.execute("GRANT TEMP ON DATABASE postgres TO read_group")
    try:
        with pytest.raises(PostgresConnectionError, match="^read_only_required$"):
            connect(target, "reader", roles)
        with pytest.raises(PostgresConnectionError, match="^read_only_required$"):
            connect(target, "temp_creator", roles)
        admin.execute("REVOKE TEMP ON DATABASE postgres FROM read_group")
        admin.execute("GRANT EXECUTE ON FUNCTION pg_catalog.lo_create(oid) TO read_group")
        try:
            with pytest.raises(PostgresConnectionError, match="^read_only_required$"):
                connect(target, "reader", roles)
        finally:
            admin.execute("REVOKE EXECUTE ON FUNCTION pg_catalog.lo_create(oid) FROM read_group")
        with closing(connect(target, "reader", roles)) as connection:
            assert connection.execute("SHOW transaction_read_only").fetchone() == ("on",)
            assert connection.execute("SELECT id FROM public.items").fetchone() == (42,)
            with pytest.raises(errors.ReadOnlySqlTransaction):
                connection.execute("CREATE TEMP TABLE read_only_probe (id integer)")
            connection.rollback()
            # No new LO exception: the read-only transaction and SQL pane both block creation.
            with pytest.raises(errors.ReadOnlySqlTransaction):
                connection.execute("SELECT pg_catalog.lo_create(0)")
            connection.rollback()
        with pytest.raises(SelectRejected):
            parse_select("CREATE TEMP TABLE read_only_probe (id integer)", {})
        with pytest.raises(SelectRejected):
            parse_select("SELECT pg_catalog.lo_create(0)", {})
        assert admin.execute("SELECT count(*) FROM pg_largeobject_metadata").fetchone() == large_objects
    finally:
        admin.execute("REVOKE TEMP ON DATABASE postgres FROM PUBLIC, read_group")


def test_real_public_write_grant_applies_to_reader(target, cluster, roles):
    admin, port, _ = cluster
    target = replace(target, host="127.0.0.1", port=port, tls="disable")
    admin.execute("GRANT TRUNCATE ON public.items TO PUBLIC")
    try:
        with pytest.raises(PostgresConnectionError, match="^read_only_required$"):
            connect(target, "reader", roles)
    finally:
        admin.execute("REVOKE TRUNCATE ON public.items FROM PUBLIC")


def test_real_tls_and_authentication_errors_are_redacted(target, cluster, roles, monkeypatch, caplog):
    _, port, cert = cluster
    relay = ("127.0.0.1", port)
    monkeypatch.setenv("PGSSLROOTCERT", str(cert))
    caplog.set_level(logging.DEBUG, logger="psycopg")
    with closing(connect(target, "reader", roles, relay_address=relay)) as connection:
        assert connection.pgconn.ssl_in_use
    with pytest.raises(PostgresConnectionError, match="^connection_failed$"):
        connect(replace(target, host="wrong-name.invalid"), "reader", roles, relay_address=relay)
    with pytest.raises(PostgresConnectionError, match="^permission_denied$"):
        connect(target, "blocked", roles, relay_address=relay)
    with pytest.raises(PostgresConnectionError, match="^permission_denied$"):
        connect(target, "reader", roles + "wrong", relay_address=relay)
    assert roles not in caplog.text
    assert "authentication failed" not in caplog.text


def test_real_memfd_root_over_pinned_tcp_preserves_tls_identity(target, cluster, roles, monkeypatch):
    from db_explorer.user_transport import _root_certificate

    _, port, certificate = cluster
    relay = ("127.0.0.1", port)
    monkeypatch.setenv("PGSSLROOTCERT", "/does-not-exist")
    warnings = []
    with _root_certificate("verify-full", certificate.read_text()) as root:
        with closing(connect(replace(target, host="PG-FIXTURE.INVALID"), "reader", roles,
                             relay_address=relay, sslrootcert=root,
                             on_public_warnings=warnings.extend)) as connection:
            assert connection.pgconn.ssl_in_use
        with pytest.raises(PostgresConnectionError, match="^connection_failed$"):
            connect(replace(target, host="wrong.invalid"), "reader", roles,
                    relay_address=relay, sslrootcert=root)
    assert not Path(root).exists()
    assert warnings == ["public_large_object_inherited"]

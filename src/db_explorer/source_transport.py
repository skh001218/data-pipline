"""Admit collection-only PostgreSQL connections through installer relay sockets."""

import os
from contextlib import ExitStack
from pathlib import Path
from threading import get_ident

from db_explorer import postgres
from db_explorer.admission import Rejected
from db_explorer.db_relay import loopback_bridge
from db_explorer.relay_connector import _PostgresLease
from db_explorer.targets import Target


# Browser registration uses the same privilege boundary as Explorer leases.
_SOURCE_PRIVILEGES = postgres._PRIVILEGES


# Observe only PUBLIC grants; report them separately from admission.
_PUBLIC_WARNINGS = f"""
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_database d
    CROSS JOIN LATERAL pg_catalog.aclexplode(
        COALESCE(d.datacl, pg_catalog.acldefault('d', d.datdba))) AS a
    WHERE d.datname = current_database() AND a.grantee = 0
      AND a.privilege_type = 'TEMPORARY'
), EXISTS (
    SELECT 1 FROM pg_catalog.pg_proc p
    CROSS JOIN LATERAL pg_catalog.aclexplode(
        COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))) AS a
    WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.proname IN ({postgres._LO_CREATORS})
      AND a.grantee = 0 AND a.privilege_type = 'EXECUTE'
)
"""


def source_connector(directory):
    """Build a connector for installer-registered targets and trusted collection queries."""
    root = Path(directory)
    if not root.is_absolute():
        raise ValueError("egress relay directory must be absolute")

    def connect(target, username, password):
        connection = None
        # Match the explorer startup settings and suppress raw psycopg diagnostics
        # for this thread while opening, checking, and cleaning up the connection.
        thread = get_ident()

        def log_filter(record):
            return get_ident() != thread

        postgres._DRIVER_LOG.addFilter(log_filter)
        try:
            if type(target) is not Target or target.engine != "postgresql" or "PGSERVICE" in os.environ:
                raise Rejected("connection_failed")
            if any(type(value) is not str or not value or "\x00" in value for value in (username, password)):
                raise Rejected("permission_denied")

            with ExitStack() as resources:
                hostaddr, port = resources.enter_context(loopback_bridge(root / f"db-{target.id}.sock"))
                if hostaddr != "127.0.0.1" or type(port) is not int or not 1 <= port <= 65535:
                    raise Rejected("connection_failed")

                connection = postgres.psycopg.connect(
                    host=target.host,
                    hostaddr=hostaddr,
                    port=port,
                    dbname=target.database,
                    user=username,
                    password=password,
                    connect_timeout=postgres._TIMEOUT_SECONDS,
                    sslmode=target.tls,
                    gssencmode="disable",
                    sslsni="1",
                    target_session_attrs="any",
                    require_auth="scram-sha-256,md5,password",
                    application_name="db_explorer",
                    replication="false",
                    options=postgres._STARTUP_OPTIONS,
                )
                resources.callback(connection.close)
                connection.read_only = True
                with connection.cursor() as cursor:
                    cursor.execute(_SOURCE_PRIVILEGES, (username,))
                    checks = cursor.fetchone()
                    warnings = ()
                    if checks == (True, False):
                        cursor.execute(_PUBLIC_WARNINGS)
                        public_grants = cursor.fetchone()
                        if public_grants is None:
                            raise Rejected("connection_failed")
                        public_temp, public_lo = public_grants
                        warnings = tuple(code for flag, code in (
                            (public_temp, "public_temp_inherited"),
                            (public_lo, "public_large_object_inherited"),
                        ) if flag)

                if checks == (True, False):
                    connection.rollback()
                    return _PostgresLease(connection, resources.pop_all(), warnings=warnings)
                reason = "read_only_required" if checks == (True, True) else "connection_failed"
        except postgres.psycopg.Error as error:
            reason = postgres._failure_reason(error, opening=connection is None)
        except (OSError, RuntimeError, ValueError):
            reason = "connection_failed"
        finally:
            del password
            postgres._DRIVER_LOG.removeFilter(log_filter)

        raise Rejected(reason)

    return connect

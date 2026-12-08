"""Admit PostgreSQL connections from server-side target registrations."""

from collections.abc import Callable
import logging
import os
import re
from ipaddress import ip_address
from threading import get_ident
from typing import Literal

import psycopg

from .targets import Target


FailureReason = Literal["read_only_required", "connection_failed", "permission_denied", "timeout"]


class PostgresConnectionError(Exception):
    """The public error carries only a stable failure reason."""

    def __init__(self, reason: FailureReason) -> None:
        self.reason = reason
        super().__init__(reason)


_TIMEOUT_SECONDS = 10
_STARTUP_OPTIONS = (
    "-c default_transaction_read_only=on -c statement_timeout=10000 "
    "-c search_path=pg_catalog -c role=none"
)
_DRIVER_LOG = logging.getLogger("psycopg")
# libpq can discard SQLSTATE during login. Recognize its English auth diagnostics
# without copying them to an application error.
_STARTUP_PERMISSION = re.compile(
    r"(?:^|\n)[^\n]*\bFATAL:\s+(?:password authentication failed for user |"
    r"no pg_hba\.conf entry for host |pg_hba\.conf rejects connection for host |"
    r"role \"[^\n]*\" (?:does not exist|is not permitted to log in)|"
    r"permission denied for database )"
)
# Built-in creators normally have PUBLIC EXECUTE; user-specific grants are not an exception.
_LO_CREATORS = "'lo_creat', 'lo_create', 'lo_from_bytea', 'lo_import'"
_PRIVILEGES = f"""
WITH database AS (
    SELECT oid, datacl, datdba FROM pg_database WHERE datname = current_database()
), roles AS (
    SELECT r.* FROM pg_roles AS r
    WHERE r.rolname = session_user
       OR pg_has_role(session_user, r.oid,
            CASE WHEN current_setting('server_version_num')::integer >= 160000
                 THEN 'SET' ELSE 'MEMBER' END)
)
SELECT
    current_user = session_user AND session_user::text = %s
    AND current_setting('default_transaction_read_only') = 'on'
    AND current_setting('transaction_read_only') = 'on'
    AND current_setting('statement_timeout') = '10s',
    EXISTS (
        SELECT FROM roles AS r CROSS JOIN database AS db
        WHERE r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls
           OR has_database_privilege(r.oid, db.oid, 'CREATE')
           -- ACL entries are additive. PUBLIC is the only permitted TEMP source;
           -- separately reject direct, inherited and SET ROLE grants even when PUBLIC also grants it.
           OR EXISTS (
               SELECT FROM aclexplode(COALESCE(db.datacl, acldefault('d', db.datdba))) AS a
               WHERE a.privilege_type = 'TEMPORARY' AND a.grantee <> 0
                 AND CASE WHEN a.grantee = 0 THEN false ELSE
                     a.grantee = r.oid OR pg_has_role(r.oid, a.grantee, 'USAGE') END
           )
           OR EXISTS (
               SELECT FROM pg_roles AS elevated
               WHERE elevated.rolname IN (
                   'pg_write_all_data', 'pg_maintain', 'pg_read_server_files',
                   'pg_write_server_files', 'pg_execute_server_program', 'pg_signal_backend',
                   'pg_signal_autovacuum_worker', 'pg_checkpoint', 'pg_create_subscription'
               )
                 AND pg_has_role(r.oid, elevated.oid, 'USAGE')
           )
           OR EXISTS (
               SELECT FROM pg_auth_members AS m
               WHERE m.admin_option AND pg_has_role(r.oid, m.roleid, 'MEMBER WITH ADMIN OPTION')
           )
           OR EXISTS (
               SELECT FROM pg_shdepend AS d
               WHERE d.refclassid = 'pg_authid'::regclass AND d.deptype = 'o'
                 AND (d.dbid = db.oid
                      OR (d.dbid = 0 AND (d.classid = 'pg_tablespace'::regclass
                          OR (d.classid = 'pg_database'::regclass AND d.objid = db.oid))))
                 AND pg_has_role(r.oid, d.refobjid, 'USAGE')
           )
           OR EXISTS (
               SELECT FROM pg_namespace AS n WHERE has_schema_privilege(r.oid, n.oid, 'CREATE')
           )
           OR EXISTS (
               SELECT FROM pg_tablespace AS t WHERE has_tablespace_privilege(r.oid, t.oid, 'CREATE')
           )
           OR EXISTS (
               SELECT FROM pg_foreign_data_wrapper AS f
               WHERE has_foreign_data_wrapper_privilege(r.oid, f.oid, 'USAGE')
           )
           OR EXISTS (
               SELECT FROM pg_largeobject_metadata AS l CROSS JOIN LATERAL aclexplode(l.lomacl) AS a
               WHERE a.privilege_type = 'UPDATE'
                 AND CASE WHEN a.grantee = 0 THEN true ELSE pg_has_role(r.oid, a.grantee, 'USAGE') END
           )
           OR EXISTS (
               SELECT FROM pg_proc AS p CROSS JOIN LATERAL aclexplode(p.proacl) AS a
               WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.proname IN ({_LO_CREATORS})
                 AND a.privilege_type = 'EXECUTE'
                 AND CASE WHEN a.grantee = 0 THEN false ELSE
                     a.grantee = r.oid OR pg_has_role(r.oid, a.grantee, 'USAGE') END
           )
           OR EXISTS (
               SELECT FROM pg_class AS c
               -- pg_settings has PUBLIC UPDATE for session-local GUCs.
               WHERE c.oid <> 'pg_catalog.pg_settings'::regclass AND CASE
                   WHEN c.relkind = 'S' THEN has_sequence_privilege(r.oid, c.oid, 'USAGE, UPDATE')
                   WHEN c.relkind IN ('r', 'p', 'v', 'm', 'f') THEN
                       has_table_privilege(r.oid, c.oid,
                           CASE WHEN current_setting('server_version_num')::integer >= 170000
                                THEN 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN'
                                ELSE 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER' END)
                       OR has_any_column_privilege(r.oid, c.oid, 'INSERT, UPDATE, REFERENCES')
                   ELSE false
               END
           )
    )
"""

_PUBLIC_WARNINGS = f"""
SELECT EXISTS (
    SELECT FROM pg_database AS d
    CROSS JOIN LATERAL aclexplode(COALESCE(d.datacl, acldefault('d', d.datdba))) AS a
    WHERE d.datname = current_database() AND a.grantee = 0 AND a.privilege_type = 'TEMPORARY'
), EXISTS (
    SELECT FROM pg_proc AS p
    CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) AS a
    WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.proname IN ({_LO_CREATORS})
      AND a.grantee = 0 AND a.privilege_type = 'EXECUTE'
)
"""


def _failure_reason(error: psycopg.Error, *, opening: bool) -> FailureReason:
    if isinstance(error, psycopg.errors.ConnectionTimeout) or error.sqlstate in ("57014", "55P03"):
        return "timeout"
    if error.sqlstate == "42501" or (error.sqlstate or "").startswith("28"):
        return "permission_denied"
    if opening and _STARTUP_PERMISSION.search(str(error)):
        return "permission_denied"
    return "connection_failed"


def connect(
    target: Target,
    username: str,
    password: str,
    *,
    relay_address: tuple[str, int] | None = None,
    sslrootcert: str | None = None,
    on_public_warnings: Callable[[tuple[str, ...]], None] | None = None,
) -> psycopg.Connection:
    """Return an admitted connection for trusted, app-owned queries.

    A server-owned relay address can override the TCP destination while the
    registered host remains the TLS peer name. Request handlers resolve the
    connection ID before calling this function. Explicit trust material also
    disables automatic client certificate selection. The optional callback
    receives stable codes for effective PUBLIC TEMP and large-object grants.
    """
    # libpq can merge a service file into explicit connection parameters.
    if type(target) is not Target or target.engine != "postgresql" or "PGSERVICE" in os.environ:
        del password
        raise PostgresConnectionError("connection_failed")
    if any(type(value) is not str or not value or "\x00" in value for value in (username, password)):
        del password
        raise PostgresConnectionError("permission_denied")

    hostaddr, port = "", target.port
    if relay_address is not None:
        try:
            address, port = relay_address
            if type(address) is str and "%" not in address and type(port) is int and 1 <= port <= 65535:
                ip = ip_address(address)
                if ip.is_loopback:
                    hostaddr = str(ip)
        except (TypeError, ValueError):
            pass
        if not hostaddr:
            del password
            raise PostgresConnectionError("connection_failed")

    connection = None
    admitted = False
    tls_options = {}
    if sslrootcert is not None:
        if target.tls != "verify-full" or type(sslrootcert) is not str or not sslrootcert:
            del password
            raise PostgresConnectionError("connection_failed")
        tls_options = {"sslrootcert": sslrootcert, "sslcertmode": "disable", "sslnegotiation": "postgres"}
    # psycopg's DEBUG messages can include raw startup diagnostics. Filter this
    # synchronous attempt even when application or test logging enables DEBUG.
    thread = get_ident()

    def log_filter(record: logging.LogRecord) -> bool:
        return get_ident() != thread

    _DRIVER_LOG.addFilter(log_filter)
    try:
        connection = psycopg.connect(
            host=target.host,
            hostaddr=hostaddr,
            port=port,
            dbname=target.database,
            user=username,
            password=password,
            connect_timeout=_TIMEOUT_SECONDS,
            sslmode=target.tls,
            gssencmode="disable",
            sslsni="1",
            target_session_attrs="any",
            require_auth="scram-sha-256,md5,password",
            application_name="db_explorer",
            replication="false",
            options=_STARTUP_OPTIONS,
            **tls_options,
        )
        connection.read_only = True
        with connection.cursor() as cursor:
            cursor.execute(_PRIVILEGES, (username,))
            checks = cursor.fetchone()
            if checks == (True, False) and on_public_warnings is not None:
                cursor.execute(_PUBLIC_WARNINGS)
                grants = cursor.fetchone()
                if grants is None or len(grants) != 2 or any(type(flag) is not bool for flag in grants):
                    raise PostgresConnectionError("connection_failed")
                warnings = tuple(code for allowed, code in zip(
                    grants, ("public_temp_inherited", "public_large_object_inherited"),
                ) if allowed)

        reason: FailureReason = "connection_failed"
        if checks == (True, True):
            reason = "read_only_required"
        elif checks == (True, False):
            connection.rollback()
            if on_public_warnings is not None:
                on_public_warnings(warnings)
            admitted = True
            return connection
    except psycopg.Error as error:
        reason = _failure_reason(error, opening=connection is None)
    except (UnicodeError, ValueError):
        reason = "connection_failed"
    finally:
        del password
        try:
            if connection is not None and not admitted:
                connection.close()
        finally:
            _DRIVER_LOG.removeFilter(log_filter)

    # Raise outside the handler so the driver error is not chained.
    raise PostgresConnectionError(reason)

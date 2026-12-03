"""Authenticate a registered ClickHouse HTTP(S) target for fixed Explorer reads."""

import base64
from decimal import Decimal
import http.client
import json
import os
import re
import socket
import ssl
from threading import Timer
from time import monotonic
from urllib.parse import urlencode

from .db_relay import _socket_path
from .targets import Target


_SOCKET_TIMEOUT = 10
_RESPONSE_BYTES = 1024 * 1024
_LIMITS = {
    "max_execution_time": 5,
    "max_execution_time_leaf": 5,
    "max_result_rows": 1000,
    "max_result_bytes": _RESPONSE_BYTES,
    "max_rows_to_read": 1_000_000,
    "max_rows_to_read_leaf": 1_000_000,
    "max_bytes_to_read": 64 * 1024 * 1024,
    "max_bytes_to_read_leaf": 64 * 1024 * 1024,
    "max_memory_usage": 128 * 1024 * 1024,
}
_OVERFLOW_MODES = {
    "timeout_overflow_mode": "throw",
    "timeout_overflow_mode_leaf": "throw",
    "result_overflow_mode": "throw",
    "read_overflow_mode": "throw",
    "read_overflow_mode_leaf": "throw",
}
_SETTING_NAMES = ("readonly", *_LIMITS, *_OVERFLOW_MODES)
_SETTINGS_QUERY = "SELECT currentUser(), currentDatabase(), " + ", ".join(
    f"toString(getSetting('{name}'))" for name in _SETTING_NAMES
)
_NUMBER = re.compile(r"[0-9]+(?:\.[0-9]+)?")

# SHOW GRANTS serializes column identifiers with ClickHouse identifier quoting.
_COLUMN = r'(?:[a-zA-Z_][a-zA-Z_0-9]*|`(?:[^`\\]|\\.)+`|"(?:[^"\\]|\\.)+")'
_READ_PRIVILEGE = (
    rf"(?:SELECT|SHOW COLUMNS)(?:\({_COLUMN}(?:, {_COLUMN})*\))?"
    r"|SHOW (?:DATABASES|TABLES|DICTIONARIES)"
)
_READ_GRANT = re.compile(rf"GRANT (?:{_READ_PRIVILEGE})(?:, (?:{_READ_PRIVILEGE}))* ON .+")
_CONNECTION_FAILURE = "Could not establish a verified ClickHouse connection."
_READONLY_FAILURE = "Use a read-only ClickHouse account."
_LIMIT_FAILURE = "Use a read-only ClickHouse account that enforces the Explorer query limits."


class ClickHouseConnectionError(RuntimeError):
    """A sanitized authentication, transport, or admission verification failure."""


class ClickHouseReadOnlyError(ClickHouseConnectionError):
    """The account failed the read-only policy."""


class _QueryTimeout(ClickHouseConnectionError):
    """A query exceeded its client deadline or ClickHouse execution limit."""


class ClickHouseClient:
    """Authenticated handle for future fixed read methods. Close when finished."""

    def __init__(self, target: Target, connection: http.client.HTTPConnection, authorization: str):
        self._database = target.database
        self._connection = connection
        self._authorization = authorization
        self._query_settings: dict[str, str] = {}
        self._admitted = False

    def close(self) -> None:
        connection = self._connection
        self._connection = None
        self._authorization = None
        self._admitted = False
        if connection is not None:
            try:
                connection.close()
            except OSError:
                pass

    def _request(self, statement: str) -> list:
        try:
            return self._request_document(statement)["data"]
        except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, RecursionError):
            pass

        self.close()
        raise ClickHouseConnectionError(_CONNECTION_FAILURE)

    def _request_document(self, statement: str, *, query: bool = False) -> dict:
        connection = self._connection
        if connection is None:
            raise ClickHouseConnectionError("ClickHouse connection is closed.")

        parameters = {
            "database": self._database,
            "wait_end_of_query": "1",
            **self._query_settings,
        }
        connection.request(
            "POST",
            "/?" + urlencode(parameters),
            (statement + " FORMAT JSONCompact").encode("utf-8"),
            {"Authorization": self._authorization, "Content-Type": "text/plain; charset=UTF-8"},
        )
        with connection.getresponse() as response:
            code = response.getheader("X-ClickHouse-Exception-Code")
            if query and code == "159":  # ClickHouse TIMEOUT_EXCEEDED
                raise _QueryTimeout("ClickHouse query timed out.")
            if (
                response.status != 200 or code is not None
                or response.getheader("X-ClickHouse-Format") != "JSONCompact"
            ):
                raise ValueError
            body = response.read(_RESPONSE_BYTES + 1)
            if len(body) > _RESPONSE_BYTES or (query and response.length):
                raise ValueError
        document = json.loads(body)
        rows = document["data"]
        if type(rows) is not list or type(document["rows"]) is not int or document["rows"] != len(rows):
            raise ValueError
        return document

    def _query_row_cap(self) -> int:
        if not self._admitted:
            raise ClickHouseConnectionError(_CONNECTION_FAILURE)
        return int(self._query_settings["max_result_rows"])

    def _query(self, statement: str, deadline: float) -> dict:
        if not self._admitted or self._connection is None:
            raise ClickHouseConnectionError(_CONNECTION_FAILURE)
        connection = self._connection
        previous_timeout = connection.timeout
        timer = None
        document = None
        timed_out = False
        try:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            connection.timeout = remaining
            if connection.sock is None:
                connection.connect()
            stream = connection.sock
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            stream.settimeout(remaining)

            def interrupt():
                # An idle socket timeout alone does not bound a trickling response.
                try:
                    stream.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

            timer = Timer(remaining, interrupt)
            timer.daemon = True
            timer.start()
            document = self._request_document(statement, query=True)
        except (TimeoutError, _QueryTimeout):
            timed_out = True
        except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, RecursionError):
            timed_out = monotonic() >= deadline
        finally:
            if timer is not None:
                timer.cancel()
                timer.join()
            connection.timeout = previous_timeout
            if connection.sock is not None:
                connection.sock.settimeout(previous_timeout)

        timed_out = timed_out or monotonic() >= deadline
        if document is not None and not timed_out:
            return document
        self.close()
        if timed_out:
            raise _QueryTimeout("ClickHouse query timed out.")
        raise ClickHouseConnectionError(_CONNECTION_FAILURE)

    def _settings(self, username: str) -> dict[str, str]:
        rows = self._request(_SETTINGS_QUERY)
        if len(rows) == 1 and type(rows[0]) is list and rows[0][:2] == [username, self._database]:
            values = rows[0][2:]
            if len(values) == len(_SETTING_NAMES) and all(type(value) is str for value in values):
                return dict(zip(_SETTING_NAMES, values))
        raise ClickHouseConnectionError(_CONNECTION_FAILURE)

    def _admit(self, username: str) -> None:
        # POST sees the account's session defaults, including its active role
        # profiles. GET can supply an HTTP-imposed readonly value.
        effective = self._settings(username)
        if effective["readonly"] not in ("1", "2"):
            raise ClickHouseReadOnlyError(_READONLY_FAILURE)

        self._query_settings = _bounded_settings(effective)
        try:
            verified = self._settings(username)
        except ClickHouseConnectionError:
            verified = None
        if verified != self._query_settings:
            raise ClickHouseConnectionError(_LIMIT_FAILURE)
        self._check_grants()
        self._admitted = True

    def _check_grants(self) -> None:
        # FINAL merges explicit access rights from all assigned roles,
        # including inactive roles and their inherited roles.
        for grant in self._grants("SHOW GRANTS FINAL"):
            if grant.endswith(" WITH GRANT OPTION") or (
                not grant.startswith("REVOKE ") and not _READ_GRANT.fullmatch(grant)
            ):
                raise ClickHouseReadOnlyError(_READONLY_FAILURE)

        if any(grant.endswith(" WITH ADMIN OPTION") for grant in self._grants("SHOW GRANTS")):
            raise ClickHouseReadOnlyError(_READONLY_FAILURE)
        if self._request("SELECT with_admin_option FROM system.enabled_roles WHERE with_admin_option != 0 LIMIT 1"):
            raise ClickHouseReadOnlyError(_READONLY_FAILURE)

    def _grants(self, statement: str) -> list[str]:
        rows = self._request(statement)
        if any(type(row) is not list or len(row) != 1 or type(row[0]) is not str for row in rows):
            raise ClickHouseConnectionError(_CONNECTION_FAILURE)
        return [row[0] for row in rows]


def _bounded_settings(effective: dict[str, str]) -> dict[str, str]:
    bounded = {"readonly": effective["readonly"], **_OVERFLOW_MODES}
    for name, ceiling in _LIMITS.items():
        value = effective[name]
        if len(value) > 32 or not _NUMBER.fullmatch(value):
            raise ClickHouseConnectionError(_CONNECTION_FAILURE)
        bounded[name] = value if 0 < Decimal(value) <= ceiling else str(ceiling)
    return bounded


class _RelayConnection(http.client.HTTPConnection):
    def __init__(self, target: Target, path: str, context: ssl.SSLContext | None):
        self.default_port = 443 if context is not None else 80
        super().__init__(target.host, target.port, timeout=_SOCKET_TIMEOUT)
        self._path = path
        self._context = context

    def connect(self) -> None:
        stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            stream.settimeout(self.timeout)
            stream.connect(self._path)
            if self._context is not None:
                stream = self._context.wrap_socket(stream, server_hostname=self.host)
        except BaseException:
            stream.close()
            raise
        self.sock = stream


def connect(
    target: Target,
    username: str,
    password: str,
    *,
    relay_socket: str | os.PathLike[str] | None = None,
) -> ClickHouseClient:
    """Verify read-only admission, optionally through a fixed installation relay."""
    if type(target) is not Target or target.engine != "clickhouse":
        raise ClickHouseConnectionError(_CONNECTION_FAILURE)
    if type(username) is not str or not username or ":" in username or type(password) is not str:
        raise ClickHouseConnectionError(_CONNECTION_FAILURE)

    try:
        token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        context = None
        if target.tls == "verify-full":
            context = ssl.create_default_context()
            context.keylog_filename = None
        if relay_socket is not None:
            connection = _RelayConnection(target, _socket_path(relay_socket), context)
        elif context is not None:
            connection = http.client.HTTPSConnection(
                target.host, target.port, timeout=_SOCKET_TIMEOUT, context=context
            )
        else:
            connection = http.client.HTTPConnection(target.host, target.port, timeout=_SOCKET_TIMEOUT)
        connection.set_debuglevel(0)
    except (OSError, TypeError, ValueError):
        pass
    else:
        client = ClickHouseClient(target, connection, f"Basic {token}")
        try:
            client._admit(username)
        except BaseException:
            client.close()
            raise
        return client

    raise ClickHouseConnectionError(_CONNECTION_FAILURE)

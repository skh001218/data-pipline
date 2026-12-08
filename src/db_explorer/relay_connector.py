"""Build DB connectors that can use only installer-owned relay sockets."""
from contextlib import ExitStack
from pathlib import Path

from db_explorer.admission import Rejected


class _PostgresLease:
    def __init__(self, connection, resources, *, warnings=()):
        self.connection = connection
        self._resources = resources
        self.warnings = warnings

    def close(self):
        self._resources.close()


def relay_connector(directory):
    root = Path(directory)
    if not root.is_absolute():
        raise ValueError('egress relay directory must be absolute')

    def connect(target, username, password):
        # TargetRegistry validated the ID as a single safe filename component.
        path = root / f'db-{target.id}.sock'
        if target.engine == 'postgresql':
            from db_explorer.db_relay import loopback_bridge
            from db_explorer.postgres import PostgresConnectionError, connect as postgres_connect

            try:
                with ExitStack() as resources:
                    address = resources.enter_context(loopback_bridge(path))
                    connection = postgres_connect(target, username, password, relay_address=address)
                    resources.callback(connection.close)
                    return _PostgresLease(connection, resources.pop_all())
            except PostgresConnectionError as error:
                raise Rejected(error.reason) from None
        if target.engine == 'clickhouse':
            from db_explorer.clickhouse import ClickHouseConnectionError, ClickHouseReadOnlyError
            from db_explorer.clickhouse import connect as clickhouse_connect

            try:
                return clickhouse_connect(target, username, password, relay_socket=path)
            except ClickHouseReadOnlyError:
                raise Rejected('read_only_required') from None
            except ClickHouseConnectionError:
                raise Rejected('connection_failed') from None
        raise Rejected('connection_failed')

    return connect

"""Core observation INSERTs for a caller-owned, isolated demo transaction only."""
import json
import re
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from .demo_bulk_offline import DemoBulkError

# Column order is also parameter order. None-only mapper fields have no inferred SQL type.
# Each entry records the existing output column, PostgreSQL type, and nullability.
_CORE = {
    'rees46': ('app_events', (
        ('source_id', 'text', False), ('event_id', 'text', False),
        ('created_at', 'timestamptz', False), ('event_type', 'text', False),
        ('product_id', 'text', False), ('category_id', 'text', True),
        ('category_code', 'text', True), ('brand', 'text', True),
        ('price', 'numeric', True), ('user_id', 'text', False),
        ('user_session', 'text', False), ('session_key', 'text', False),
        ('quality_flags', 'text[]', False),
    )),
    'nasa_http': ('access_log', (
        ('source_id', 'text', False), ('event_id', 'text', False),
        ('event_ts_utc', 'timestamptz', False), ('event_date', 'date', False),
        ('actor_id', 'text', True), ('session_key', 'text', True),
        ('action', 'text', False), ('object_id', 'text', False),
        ('attributes', 'jsonb', False), ('quality_flags', 'text[]', False),
    )),
    'online_retail_ii': ('order_items', (
        ('order_id', 'text', False), ('line_no', 'bigint', False),
        ('event_id', 'text', False), ('product_id', 'text', False),
        ('created_at', 'timestamptz', False), ('quantity', 'numeric', False),
        ('unit_price', 'numeric', False),
    )),
}
_EXCLUDED = {
    'rees46': ('products', 'categories'),
    'nasa_http': (),
    'online_retail_ii': ('orders', 'customers', 'products'),
}


def _bind(value: Any, pg_type: str, nullable: bool) -> object:
    # Refuse lossy coercions; let the driver bind Python-native scalar values.
    if value is None and nullable:
        return None
    if pg_type == 'text' and isinstance(value, str):
        return value
    if pg_type == 'timestamptz' and isinstance(value, datetime) and value.utcoffset() == timedelta(0):
        return value
    if pg_type == 'date' and type(value) is date:
        return value
    if pg_type == 'numeric' and isinstance(value, Decimal) and value.is_finite():
        return value
    if pg_type == 'bigint' and type(value) is int and 0 < value < 2**63:
        return value
    if pg_type == 'text[]' and isinstance(value, list) and all(isinstance(x, str) for x in value):
        return value
    if (pg_type == 'jsonb' and isinstance(value, dict)
            and set(value) == {'method', 'protocol', 'bytes'}
            and isinstance(value['bytes'], str)
            and all(value[k] is None or isinstance(value[k], str) for k in ('method', 'protocol'))):
        return json.dumps(value, ensure_ascii=True)
    raise DemoBulkError('unsupported_demo_value')


class CoreDemoPostgresWriter:
    """Opt-in partial-scope writer for #153. Never installs a default provider.

    Caller must supply an already active, dedicated psycopg-style transaction on
    the approved isolated DB and prove ownership/layout of the generated namespaces.
    This adapter neither opens nor closes the cursor/connection and never issues DDL.
    """

    def __init__(self, cursor: Any, run_id: str):
        if not isinstance(run_id, str) or re.fullmatch(r'[0-9a-f]{32}', run_id) is None:
            raise DemoBulkError('invalid_demo_run_id')
        self._cursor = cursor
        self._connection = cursor.connection
        self._run_id = run_id
        self._seen: set[str] = set()
        self._failed = False
        self._closed = False
        self._require_transaction()

    def _require_transaction(self) -> None:
        # Do not let autocommit or an implicit new transaction defeat atomicity.
        if (self._connection.autocommit is not False
                or self._connection.info.transaction_status.name != 'INTRANS'):
            raise DemoBulkError('demo_transaction_required')

    def write(self, source_id: str, tables: Mapping[str, object]) -> None:
        if self._closed or self._failed:
            raise DemoBulkError('demo_writer_unavailable')
        try:
            self._require_transaction()
            if source_id not in _CORE or source_id in self._seen:
                raise DemoBulkError('unsupported_demo_source')
            table, columns = _CORE[source_id]
            if set(tables) != {table, *_EXCLUDED[source_id]}:
                raise DemoBulkError('unsupported_demo_tables')
            rows = tables[table]
            if not isinstance(rows, list):
                raise DemoBulkError('unsupported_demo_rows')

            # Only constant source/table/column tokens and a validated run ID enter SQL.
            names = ', '.join(f'"{name}"' for name, _, _ in columns)
            placeholders = ', '.join('%s::'+pg_type for _, pg_type, _ in columns)
            sql = f'INSERT INTO "elp_demo_{self._run_id}_{source_id}"."{table}" ({names}) VALUES ({placeholders})'
            expected = {name for name, _, _ in columns}
            if source_id == 'nasa_http':
                expected.update(('amount', 'quantity'))
            for row in rows:
                if not isinstance(row, dict) or row.keys() != expected:
                    raise DemoBulkError('unsupported_demo_columns')
                if ('source_id' in row and row['source_id'] != source_id) or (
                    source_id == 'nasa_http' and (row['amount'] is not None or row['quantity'] is not None)
                ):
                    raise DemoBulkError('unsupported_demo_value')
                self._cursor.execute(sql, tuple(_bind(row[n], t, null) for n, t, null in columns))
            self._seen.add(source_id)
        except BaseException:
            self._failed = True  # A failed transaction cannot be committed through this adapter.
            raise

    def commit(self) -> None:
        if self._closed or self._failed or self._seen != _CORE.keys():
            raise DemoBulkError('demo_commit_refused')
        self._require_transaction()
        # If acknowledgement is lost, the upstream flow reports unknown without retry.
        self._closed = True
        return self._connection.commit()

    def rollback(self) -> None:
        if self._closed:
            raise DemoBulkError('demo_rollback_refused')
        self._closed = True
        return self._connection.rollback()

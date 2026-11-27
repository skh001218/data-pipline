"""Core observation INSERTs for a caller-owned, isolated demo transaction only."""
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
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


Column = tuple[str, str, bool]


@dataclass(frozen=True)
class DemoCreation:
    """One new schema, its run marker, and its sole permanent plain table."""

    source_id: str
    schema: str
    marker: str
    table: str
    columns: tuple[Column, ...]


def _require_run_id(run_id: str) -> None:
    if not isinstance(run_id, str) or re.fullmatch(r'[0-9a-f]{32}', run_id) is None:
        raise DemoBulkError('invalid_demo_run_id')


def _schema(run_id: str, source_id: str) -> str:
    return f'elp_demo_{run_id}_{source_id}'


def plan_demo_creation(run_id: str) -> tuple[DemoCreation, ...]:
    """Describe exactly what to create; no SQL execution or existing-object adoption."""
    _require_run_id(run_id)
    return tuple(DemoCreation(source, _schema(run_id, source), f'elp_demo_run:{run_id}', table, columns)
                 for source, (table, columns) in _CORE.items())


@dataclass(frozen=True)
class DemoOwnership:
    """Independent creation receipt pins, in plan order; never copied from readback."""

    run_id: str
    database: str
    database_oid: int
    owner: str
    object_oids: tuple[tuple[int, int], ...]  # (schema OID, table OID) per plan entry


@dataclass(frozen=True)
class DemoRelationObservation:
    schema: str
    schema_oid: int
    schema_owner: str
    schema_marker: str
    table: str
    table_oid: int
    table_owner: str
    kind: str
    persistence: str
    plain_insert_target: bool
    columns: tuple[Column, ...]


@dataclass(frozen=True)
class DemoObservation:
    """Snapshot from the supplied cursor; rows ordered by the creation plan."""

    database: str
    database_oid: int
    database_owner: str
    current_role: str
    relations: tuple[DemoRelationObservation, ...]


def _check_target(cursor: Any, run_id: str, pins: DemoOwnership | None,
                  observe: Callable[[Any], DemoObservation] | None) -> None:
    # Match creation pins to independently observed OIDs/owners/markers, as in the
    # existing publication guards. Their SQL hardcodes Stage 2/3 scopes and is not used here.
    if not isinstance(pins, DemoOwnership) or not callable(observe):
        raise DemoBulkError('demo_ownership_unconfirmed')
    plan = plan_demo_creation(run_id)
    if (pins.run_id != run_id or not isinstance(pins.database, str) or not pins.database
            or not isinstance(pins.owner, str) or not pins.owner
            or not isinstance(pins.object_oids, tuple) or len(pins.object_oids) != len(plan)
            or any(not isinstance(pair, tuple) or len(pair) != 2 for pair in pins.object_oids)):
        raise DemoBulkError('invalid_demo_ownership')
    oids = (pins.database_oid, *(oid for pair in pins.object_oids for oid in pair))
    if (any(type(oid) is not int or not 0 < oid < 2**32 for oid in oids)
            or len({pair[0] for pair in pins.object_oids}) != len(plan)
            or len({pair[1] for pair in pins.object_oids}) != len(plan)):
        raise DemoBulkError('invalid_demo_ownership')
    expected = DemoObservation(pins.database, pins.database_oid, pins.owner, pins.owner, tuple(
        DemoRelationObservation(item.schema, ns, pins.owner, item.marker, item.table, rel,
                                pins.owner, 'r', 'p', True, item.columns)
        for item, (ns, rel) in zip(plan, pins.object_oids, strict=True)
    ))
    try:
        observed = observe(cursor)
    except Exception:
        raise DemoBulkError('demo_ownership_unconfirmed') from None
    if not isinstance(observed, DemoObservation):
        raise DemoBulkError('demo_ownership_unconfirmed')
    if observed != expected or any(row.plain_insert_target is not True for row in observed.relations):
        raise DemoBulkError('demo_target_mismatch')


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
    the separately approved isolated DB, independent creation pins, and a trusted
    observer reading the exact objects using this cursor in that transaction.
    The observer must confirm an exact inventory (no extra/missing tables), exact
    columns/types/nullability, and no triggers, rules, inheritance or RLS. The
    caller must prevent concurrent DDL and keep this transaction until completion.
    This adapter neither opens nor closes the cursor/connection and never issues DDL.
    No native observer is registered by this offline candidate.
    """

    def __init__(self, cursor: Any, run_id: str, *, ownership: DemoOwnership | None = None,
                 observe: Callable[[Any], DemoObservation] | None = None):
        _require_run_id(run_id)
        self._cursor = cursor
        self._connection = cursor.connection
        self._run_id = run_id
        self._seen: set[str] = set()
        self._failed = False
        self._closed = False
        self._require_transaction()
        _check_target(cursor, run_id, ownership, observe)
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
            sql = f'INSERT INTO "{_schema(self._run_id, source_id)}"."{table}" ({names}) VALUES ({placeholders})'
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

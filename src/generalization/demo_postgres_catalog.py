"""Read the fixed demo catalog through a caller-owned cursor, without authorization."""
from typing import Any

from .demo_bulk_offline import DemoBulkError
from .demo_postgres_writer import Column, DemoObservation, DemoRelationObservation, plan_demo_creation

# The existing staging guards pin namespace OIDs and read attributes by relation
# OID. Their helpers require a Stage 2/3 layout; here the existing demo plan is
# the only name allowlist and all catalog input is bound as values.
_DATABASE = """
SELECT d.datname::text, d.oid::bigint, pg_catalog.pg_get_userbyid(d.datdba), current_user::text
FROM pg_catalog.pg_database AS d
WHERE d.datname = pg_catalog.current_database()
"""
_RELATIONS = """
SELECT n.nspname::text, n.oid::bigint, pg_catalog.pg_get_userbyid(n.nspowner),
       pg_catalog.obj_description(n.oid, 'pg_namespace'), c.relname::text, c.oid::bigint,
       pg_catalog.pg_get_userbyid(c.relowner), c.relkind::text, c.relpersistence::text,
       NOT c.relrowsecurity AND NOT c.relforcerowsecurity AND NOT c.relhasrules
       AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger AS t WHERE t.tgrelid = c.oid)
       AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits AS i
                       WHERE i.inhrelid = c.oid OR i.inhparent = c.oid)
FROM pg_catalog.pg_namespace AS n
JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid
WHERE n.nspname::text = ANY(%s::text[])
"""
_COLUMNS = """
SELECT a.attrelid::bigint, a.attname::text, ns.nspname::text, t.typname::text,
       a.atttypmod, a.attnotnull, a.attgenerated::text, a.attidentity::text, a.atthasdef
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
JOIN pg_catalog.pg_namespace AS ns ON ns.oid = t.typnamespace
WHERE a.attrelid = ANY(%s::oid[]) AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum
"""
_RelationRow = tuple[str, int, str, str, str, int, str, str, str, bool]
_TYPES = {'text': 'text', '_text': 'text[]', 'numeric': 'numeric', 'timestamptz': 'timestamptz',
          'date': 'date', 'jsonb': 'jsonb', 'int8': 'bigint'}


def _oid(value: object) -> bool:
    return type(value) is int and 0 < value < 2**32


def _require_transaction(cursor: Any) -> None:
    connection = cursor.connection
    if connection.autocommit is not False or connection.info.transaction_status.name != 'INTRANS':
        raise DemoBulkError('demo_transaction_required')


def observe_demo_catalog(cursor: Any, *, run_id: str) -> DemoObservation:
    """Supply the existing writer's observer via partial(..., run_id=run_id).

    Requires tuple rows and an already-active transaction. The caller must keep
    concurrent DDL out of scope and use a trusted search_path; this code does
    not acquire locks, authorize a run, resolve a connection, or infer
    independent creation pins from readback.
    """
    plans = plan_demo_creation(run_id)
    _require_transaction(cursor)
    cursor.execute(_DATABASE, ())
    database_rows = cursor.fetchall()
    if len(database_rows) != 1:
        raise DemoBulkError('demo_catalog_database_unconfirmed')
    database, database_oid, owner, role = database_rows[0]
    if not _oid(database_oid) or any(not isinstance(v, str) or not v for v in (database, owner, role)):
        raise DemoBulkError('demo_catalog_database_unconfirmed')

    # Read every relation in the exact namespaces so extras cannot be filtered away.
    cursor.execute(_RELATIONS, ([p.schema for p in plans],))
    relation_rows = cursor.fetchall()
    scoped = {p.schema: p.table for p in plans}
    by_schema: dict[str, _RelationRow] = {}
    for row in relation_rows:
        schema, schema_oid, _, _, table, relation_oid, _, _, _, _ = row
        if (schema not in scoped or table != scoped[schema] or schema in by_schema
                or not _oid(schema_oid) or not _oid(relation_oid)):
            raise DemoBulkError('demo_catalog_inventory_mismatch')
        by_schema[schema] = row
    schema_oids = {row[1] for row in by_schema.values()}
    relation_oids = [by_schema[p.schema][5] for p in plans if p.schema in by_schema]
    if len(schema_oids) != len(plans) or len(set(relation_oids)) != len(plans):
        raise DemoBulkError('demo_catalog_inventory_mismatch')

    # Resolve actual built-in PostgreSQL types, not aliases based on expected columns.
    cursor.execute(_COLUMNS, (relation_oids,))
    columns: dict[int, list[Column]] = {oid: [] for oid in relation_oids}
    for oid, name, namespace, typ, mod, not_null, generated, identity, default in cursor.fetchall():
        if (oid not in columns or not isinstance(name, str) or namespace != 'pg_catalog'
                or typ not in _TYPES or mod != -1 or type(not_null) is not bool
                or generated != '' or identity != '' or default is not False):
            raise DemoBulkError('demo_catalog_column_unconfirmed')
        columns[oid].append((name, _TYPES[typ], not not_null))

    _require_transaction(cursor)
    return DemoObservation(database, database_oid, owner, role, tuple(
        DemoRelationObservation(*by_schema[p.schema], tuple(columns[by_schema[p.schema][5]]))
        for p in plans
    ))

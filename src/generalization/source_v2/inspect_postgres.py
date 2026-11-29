"""Read-only PostgreSQL catalog adapter for a caller-owned cursor (not a CLI)."""
import json

from psycopg import Error

from .inspect_decision import decide
from .inspect_offline import _relationship_drafts, _requirements
from .validator import validate


_TRANSACTION = "SELECT pg_catalog.current_setting('transaction_read_only') = 'on'"
# Resolve literal names in one approved schema, never through search_path or SQL interpolation.
_RELATION = """
SELECT c.oid, c.relkind,
       pg_catalog.pg_has_role(c.relowner, 'USAGE')
       OR pg_catalog.has_schema_privilege(n.oid, 'CREATE')
       OR pg_catalog.has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER')
       OR pg_catalog.has_any_column_privilege(c.oid, 'INSERT, UPDATE')
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relname = %s
"""
_COLUMNS = """
SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod),
       pg_catalog.has_schema_privilege(c.relnamespace, 'USAGE')
       AND pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT')
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
WHERE a.attrelid = %s::oid AND a.attnum > 0 AND NOT a.attisdropped
  AND a.attname::text = ANY(%s::text[])
"""
# Only a validated, immediate unique constraint on the exact ordered non-null tuple
# proves no duplicates here. No sample or base-table scan is issued.
_UNIQUE = """
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint AS k
    JOIN pg_catalog.pg_index AS i ON i.indexrelid = k.conindid AND i.indrelid = k.conrelid
    WHERE k.conrelid = %s::oid AND k.contype IN ('p', 'u') AND k.convalidated
      AND NOT k.condeferrable AND i.indisunique AND i.indisvalid AND i.indisready
      AND i.indislive AND i.indimmediate
      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits AS h WHERE h.inhparent = k.conrelid)
      AND ARRAY(
          SELECT CASE WHEN a.attnotnull AND NOT a.attisdropped THEN a.attname::text END
          FROM pg_catalog.unnest(k.conkey) WITH ORDINALITY AS x(attnum, pos)
          LEFT JOIN pg_catalog.pg_attribute AS a ON a.attrelid = k.conrelid AND a.attnum = x.attnum
          ORDER BY x.pos
      ) = %s::text[] AND pg_catalog.cardinality(k.conkey) = i.indnkeyatts
)
"""

# Pair the FK's attnum arrays by position, never by column name or table key order.
# Both OIDs and complete column lists must be in the caller's observed scope.
_FOREIGN_KEYS = """
SELECT k.conrelid, k.confrelid, pair.source_columns, pair.target_columns
FROM pg_catalog.pg_constraint AS k
CROSS JOIN LATERAL (
    SELECT pg_catalog.array_agg(a.attname::text ORDER BY src.pos) AS source_columns,
           pg_catalog.array_agg(b.attname::text ORDER BY src.pos) AS target_columns
    FROM pg_catalog.unnest(k.conkey) WITH ORDINALITY AS src(attnum, pos)
    JOIN pg_catalog.unnest(k.confkey) WITH ORDINALITY AS dst(attnum, pos) ON dst.pos = src.pos
    JOIN pg_catalog.pg_attribute AS a ON a.attrelid = k.conrelid AND a.attnum = src.attnum
    JOIN pg_catalog.pg_attribute AS b ON b.attrelid = k.confrelid AND b.attnum = dst.attnum
    WHERE a.attnum > 0 AND b.attnum > 0 AND NOT a.attisdropped AND NOT b.attisdropped
) AS pair
WHERE k.contype = 'f' AND k.conrelid = ANY(%s::oid[]) AND k.confrelid = ANY(%s::oid[])
  AND pg_catalog.cardinality(pair.source_columns) = pg_catalog.cardinality(k.conkey)
  AND pg_catalog.cardinality(pair.target_columns) = pg_catalog.cardinality(k.confkey)
  AND pair.source_columns <@ ARRAY(
      SELECT pg_catalog.jsonb_array_elements_text(%s::jsonb -> (k.conrelid::text)))
  AND pair.target_columns <@ ARRAY(
      SELECT pg_catalog.jsonb_array_elements_text(%s::jsonb -> (k.confrelid::text)))
ORDER BY k.oid
"""


def _scoped_foreign_keys(cursor, relations, evidence):
    # Resolve output names from the exact approved OIDs, not names returned by FK metadata.
    tables_by_oid = {relation[0]: table for table, relation in relations.items() if relation is not None}
    oids = list(tables_by_oid)
    columns = json.dumps({oid: [column for column, obs in evidence[table]['columns'].items()
                                if obs['exists'] is True] for oid, table in tables_by_oid.items()})
    cursor.execute(_FOREIGN_KEYS, (oids, oids, columns, columns))
    return tuple(((tables_by_oid[left], tuple(left_cols)), (tables_by_oid[right], tuple(right_cols)))
                 for left, right, left_cols, right_cols in cursor.fetchall()
                 if left in tables_by_oid and right in tables_by_oid
                 and isinstance(left_cols, (list, tuple)) and isinstance(right_cols, (list, tuple)))


def _boolean(row):
    return row[0] if row and len(row) == 1 and type(row[0]) is bool else None


def inspect_catalog(config, cursor, *, schema, type_compatible=None, account_writes=None):
    """Run catalog SELECTs on a trusted caller's already-open transaction/cursor.

    Caller must pin session, role, schema and timeouts, prove account-wide write
    capability independently, and own rollback and close. A scoped ACL pass is
    not proof against writes elsewhere, role switching or executable functions.
    type_compatible is a trusted role/column policy, not a setting. The adapter
    does not resolve credentials, sample data, infer keys or admit execution.
    """
    errors = validate(config)
    report = {'scope': 'postgres_catalog_only', 'configuration_valid': not errors,
              'execution_ready': False, 'allowed_on_catalog_observations': False,
              'transaction_read_only': None, 'issues': errors, 'tables': {}, 'relationship_drafts': []}
    if errors:
        return report

    def refuse(path, code):
        report['issues'].append({'path': path, 'code': code})
        return report

    if not isinstance(schema, str) or not schema.strip():
        return refuse('tables', 'schema_scope_unconfirmed')
    requirements = _requirements(config)
    try:
        cursor.execute(_TRANSACTION)
        readonly = _boolean(cursor.fetchone())
        report['transaction_read_only'] = readonly
        if readonly is not True:
            return refuse('connection', 'transaction_writable' if readonly is False
                          else 'transaction_read_only_unconfirmed')
        # Fail before reading column/key metadata when any scoped ACL is unsafe or unproven.
        relations = {}
        scoped_writes = []
        for table in requirements:
            cursor.execute(_RELATION, (schema, table))
            row = cursor.fetchone()
            relations[table] = row
            if row is not None:
                scoped_writes.append(row[2])
        if account_writes is True or any(flag is True for flag in scoped_writes):
            effective_writes = True
        elif account_writes is False and all(flag is False for flag in scoped_writes):
            effective_writes = False
        else:
            effective_writes = None
        if effective_writes is not False:
            # Reuse the existing privilege decision; omit unrelated missing-table diagnostics.
            report['issues'] = [issue for issue in decide({}, {}, effective_writes)['issues']
                                if issue['path'] == 'connection.effective_write_capability']
            return report

        evidence = {}
        for table, spec in requirements.items():
            relation = relations[table]
            if relation is None:
                evidence[table] = {'exists': False}
                continue
            oid, kind, _ = relation
            evidence[table] = {'exists': True, 'columns': {}, 'duplicate_keys': None}
            obs = evidence[table]
            if kind != 'r':
                # Other relation kinds have no admitted catalog proof in this candidate.
                report['issues'].append({'path': f'tables.{table}', 'code': 'relation_kind_unconfirmed'})
                continue
            cursor.execute(_COLUMNS, (oid, list(spec['columns'])))
            rows = {name: (type_name, readable) for name, type_name, readable in cursor.fetchall()}
            for column in spec['columns']:
                if column not in rows:
                    obs['columns'][column] = {'exists': False}
                    continue
                type_name, readable = rows[column]
                if readable is not True:
                    report['issues'].append({'path': f'tables.{table}.columns.{column}',
                                             'code': 'select_capability_unconfirmed'})
                compatible = (type_compatible(table, spec['role'], column, type_name)
                              if callable(type_compatible) and isinstance(type_name, str) else None)
                obs['columns'][column] = {'exists': True, 'type_name': type_name,
                                          'role_type_compatible': compatible if type(compatible) is bool else None}
            if all(obs['columns'][key]['exists'] is True for key in spec['key']):
                cursor.execute(_UNIQUE, (oid, list(spec['key'])))
                if _boolean(cursor.fetchone()) is True:
                    obs['duplicate_keys'] = False
    except Error:
        # Do not echo driver messages, input values or queries. Caller owns recovery.
        return refuse('connection', 'catalog_read_failed')
    report['tables'] = evidence
    verdict = decide(requirements, evidence, effective_writes)
    report['issues'].extend(verdict['issues'])
    if not report['issues']:
        try:
            foreign_keys = _scoped_foreign_keys(cursor, relations, evidence)
        except Error:
            return refuse('connection', 'catalog_read_failed')
        report['relationship_drafts'] = _relationship_drafts(foreign_keys, evidence)
        report['allowed_on_catalog_observations'] = True
    return report

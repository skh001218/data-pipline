"""Read-only PostgreSQL catalog adapter for a caller-owned cursor (not a CLI)."""
from psycopg import Error, sql

from .inspect_decision import decide
from .inspect_offline import _requirements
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
# proves no duplicates on a catalog-only inspection.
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


def _boolean(row):
    return row[0] if row and len(row) == 1 and type(row[0]) is bool else None


def _duplicate_observation(cursor, oid, schema, table, columns, sample_limit):
    cursor.execute(_UNIQUE, (oid, list(columns)))
    if _boolean(cursor.fetchone()) is True:
        return False
    if sample_limit is None:
        return None
    identifiers = tuple(map(sql.Identifier, columns))
    names = sql.SQL(', ').join(identifiers)
    nonnull = sql.SQL(' AND ').join(sql.SQL('{} IS NOT NULL').format(col) for col in identifiers)
    cursor.execute(sql.SQL('''
        SELECT EXISTS (
            SELECT 1
            FROM (SELECT {names} FROM ONLY {relation} LIMIT %s) AS sample
            WHERE {nonnull}
            GROUP BY {names}
            HAVING count(*) > 1
        )
    ''').format(names=names, nonnull=nonnull, relation=sql.Identifier(schema, table)), (sample_limit,))
    # Nulls do not match a relationship; a clean sample never proves key uniqueness.
    return True if _boolean(cursor.fetchone()) is True else None


def inspect_catalog(config, cursor, *, schema, type_compatible=None, account_writes=None,
                    sample_limit=None):
    """Run catalog SELECTs for Postgres on a trusted caller's open transaction/cursor.

    Caller must pin session, role, schema and timeouts, prove account-wide write
    capability independently, and own rollback and close. A scoped ACL pass is
    not proof against writes elsewhere, role switching or executable functions.
    type_compatible is a trusted role/column policy, not a setting. A trusted
    caller can opt into a bounded key sample after authorizing base-table reads.
    The sample detects duplicates without returning keys or proving uniqueness.
    The adapter does not resolve credentials, infer keys or admit execution.
    """
    errors = validate(config)
    report = {'scope': 'postgres_catalog_only', 'configuration_valid': not errors,
              'execution_ready': False, 'allowed_on_catalog_observations': False,
              'transaction_read_only': None, 'issues': errors, 'tables': {}}
    if errors:
        return report

    def refuse(path, code):
        report['issues'].append({'path': path, 'code': code})
        return report

    if config['connection']['kind'] != 'postgres':
        return refuse('connection.kind', 'inspect_requires_postgres')
    if not isinstance(schema, str) or not schema.strip():
        return refuse('tables', 'schema_scope_unconfirmed')
    if sample_limit is not None:
        if type(sample_limit) is not int or not 2 <= sample_limit <= 10_000:
            return refuse('tables', 'key_sample_limit_invalid')
        report['scope'] = 'postgres_catalog_and_key_sample'
        report['allowed_on_catalog_and_sample_observations'] = False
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
        eligible_columns = set()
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
                if readable is True and compatible is True:
                    eligible_columns.add((table, column))
            if all(obs['columns'][key]['exists'] is True for key in spec['key']):
                key_limit = sample_limit if all(
                    (table, key) in eligible_columns for key in spec['key']) else None
                obs['duplicate_keys'] = _duplicate_observation(
                    cursor, oid, schema, table, spec['key'], key_limit)

        for index, relationship in enumerate(config.get('relationships', [])):
            left, right = (tuple(endpoint.strip().split('.')) for endpoint in relationship.split('->'))
            if left not in eligible_columns or right not in eligible_columns:
                report['issues'].append({'path': f'relationships[{index}]',
                                         'code': 'relationship_columns_unconfirmed'})
                continue
            table, column = right
            if requirements[table]['key'] == (column,):
                duplicates = evidence[table]['duplicate_keys']
            else:
                duplicates = _duplicate_observation(
                    cursor, relations[table][0], schema, table, (column,), sample_limit)
            if duplicates is not False:
                report['issues'].append({'path': f'relationships[{index}]',
                                         'code': 'relationship_target_not_unique' if duplicates is True
                                         else 'relationship_target_uniqueness_unknown'})
    except Error:
        # Do not echo driver messages, input values or queries. Caller owns recovery.
        return refuse('connection', 'catalog_read_failed')
    report['tables'] = evidence
    verdict = decide(requirements, evidence, effective_writes)
    report['issues'].extend(verdict['issues'])
    observation_flag = ('allowed_on_catalog_observations' if sample_limit is None
                        else 'allowed_on_catalog_and_sample_observations')
    report[observation_flag] = not report['issues']
    return report

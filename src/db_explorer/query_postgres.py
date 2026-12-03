"""Execute the DB Explorer PostgreSQL SELECT dialect against published B5 rows.

The NL Mart L4 checker (nl-mart.md §8) validates SQLite sample SQL over fixed
source tables, with arithmetic, several aggregate functions and static work
bounds. Explorer's parse_select binds schema-qualified relations and masked
columns, emits canonical PostgreSQL with ONLY and pg_catalog operators, and
supports COUNT, ORDER BY and LIMIT. Both dialects reuse bounded token scanning
and the SELECT/WITH single-statement envelope, but bind names and execute
according to their engine. PostgreSQL enforces the time and row bounds here.
"""

from collections.abc import Mapping
from math import ceil
from time import monotonic

import psycopg
from psycopg.adapt import Loader
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

from .mart_catalog import B5_SERVING_RELATION, _B5_COLUMNS, _B5_MART, _B5_MODEL_SHA256
from .select_policy import MAX_RESULT_ROWS, SelectRejected, parse_select


_MAX_TIMEOUT_MS = 10_000
_INT8, _INT4, _TEXT, _DATE, _TIMESTAMPTZ, _BOOL = 20, 23, 25, 1082, 1184, 16
_DEFAULT_COLLATION = 100
_GOLD_TYPES = {"date": _DATE, "bigint": _INT8}
_COLUMNS = {
    B5_SERVING_RELATION: {name: _GOLD_TYPES[kind] for name, (kind, _) in _B5_COLUMNS.items()},
    ("b5_fixture", "refresh_head"): {"singleton": _INT4, "version": _TEXT},
    ("ctl", "source_registry"): dict.fromkeys(
        ("binding_id", "source_id", "source_table", "model_config_sha256"), _TEXT
    ),
    ("ctl", "mart_registry"): dict.fromkeys(
        ("binding_id", "mart_id", "operation", "adapter_revision", "published_generation",
         "published_version"), _TEXT
    ),
    ("ctl", "refresh_run"): {
        **dict.fromkeys(("binding_id", "generation", "candidate_ref", "publish_ref"), _TEXT),
        "quality_passed": _BOOL, "published_at": _TIMESTAMPTZ,
    },
}
_LOCK = """
LOCK TABLE ONLY b5_fixture.gold, ONLY b5_fixture.refresh_head,
           ONLY ctl.source_registry, ONLY ctl.mart_registry, ONLY ctl.refresh_run
IN ACCESS SHARE MODE
"""
# Check by OID. In particular, a matching type/AM/collation name is insufficient.
# Index support procedures can run during planning as well as during execution.
_STRUCTURE = """
WITH wanted AS (
    SELECT * FROM unnest(%s::name[], %s::name[]) AS w(schema, relation)
)
SELECT n.nspname, c.relname, a.attname, a.atttypid, a.attcollation,
       a.atttypmod = -1 AND a.attgenerated = '' AND a.attndims = 0 AS scalar,
       has_column_privilege(c.oid, a.attnum, 'SELECT') AS readable,
       c.relkind = 'r' AND c.relpersistence = 'p' AND c.relam = 2
           AND NOT (c.relrowsecurity OR c.relforcerowsecurity OR c.relispartition
                    OR c.relhasrules OR c.relhassubclass)
           AND NOT EXISTS (SELECT FROM pg_policy WHERE polrelid = c.oid)
           AND NOT EXISTS (SELECT FROM pg_inherits WHERE c.oid IN (inhrelid, inhparent))
           AND NOT EXISTS (SELECT FROM pg_statistic_ext WHERE stxrelid = c.oid)
           AND NOT EXISTS (
               SELECT FROM pg_constraint
               WHERE conrelid = c.oid AND (contype = 'x' OR (c.relname = 'gold' AND contype = 'c'))
           )
           AND EXISTS (
               SELECT FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'relation'
                 AND relation = c.oid AND database = (SELECT oid FROM pg_database
                                                     WHERE datname = current_database())
                 AND mode = 'AccessShareLock' AND granted
           )
           AND NOT EXISTS (
               SELECT FROM pg_index AS i JOIN pg_class AS idx ON idx.oid = i.indexrelid
               WHERE i.indrelid = c.oid AND (
                   idx.relam <> 403 OR i.indexprs IS NOT NULL OR i.indpred IS NOT NULL
                   OR EXISTS (SELECT FROM unnest(i.indclass) AS opclass WHERE opclass >= 16384)
                   OR EXISTS (SELECT FROM unnest(i.indcollation) AS coll WHERE coll NOT IN (0, 100))
               )
           ) AS supported,
       has_schema_privilege(n.oid, 'USAGE') AND NOT has_schema_privilege(n.oid, 'CREATE')
           AND NOT pg_has_role(n.nspowner, 'MEMBER') AND NOT pg_has_role(c.relowner, 'MEMBER')
           AND has_table_privilege(c.oid, 'SELECT')
           AND NOT has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')
           AND NOT has_any_column_privilege(c.oid, 'INSERT, UPDATE, REFERENCES') AS acl_ok
FROM wanted AS w
JOIN pg_namespace AS n ON n.nspname = w.schema
JOIN pg_class AS c ON c.relnamespace = n.oid AND c.relname = w.relation
JOIN pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY n.nspname, c.relname, a.attnum
"""
_TRUSTED_NAMESPACE = """
SELECT current_user = session_user
   AND NOT (role.rolsuper OR role.rolbypassrls OR role.rolcreaterole OR role.rolreplication)
   AND NOT has_schema_privilege('pg_catalog', 'CREATE')
   AND NOT EXISTS (
       SELECT FROM pg_namespace AS n CROSS JOIN LATERAL aclexplode(n.nspacl) AS acl
       WHERE n.nspname IN ('pg_catalog', 'ctl', 'b5_fixture')
         AND acl.privilege_type = 'CREATE' AND acl.grantee <> n.nspowner
   )
   AND NOT EXISTS (
       SELECT FROM pg_operator
       WHERE oprnamespace = 'pg_catalog'::regnamespace AND oid >= 16384::oid
         AND oprname IN ('=', '<>', '!=', '<', '<=', '>', '>=')
   ) AND NOT EXISTS (
       SELECT FROM pg_proc
       WHERE pronamespace = 'pg_catalog'::regnamespace AND oid >= 16384::oid AND proname = 'count'
   )
FROM pg_roles AS role WHERE rolname = current_user
"""
_PUBLICATION = """
SELECT 1
FROM ONLY ctl.source_registry AS s
JOIN ONLY ctl.mart_registry AS m ON m.binding_id = s.binding_id
JOIN ONLY ctl.refresh_run AS r
  ON (r.binding_id, r.generation, r.candidate_ref) =
     (m.binding_id, m.published_generation, m.published_version)
JOIN ONLY b5_fixture.refresh_head AS h ON h.singleton = 1 AND h.version = m.published_version
WHERE (s.source_id, s.source_table, m.mart_id, m.adapter_revision) = (%s, %s, %s, %s)
  AND s.model_config_sha256 = %s AND m.operation = 'aggregate'
  AND r.quality_passed IS TRUE AND r.publish_ref IS NOT NULL AND r.published_at IS NOT NULL
LIMIT 2
"""


class _Stopped(Exception):
    def __init__(self, status, reason):
        self.status = status
        self.reason = reason


class _DateText(Loader):
    """Use the ISO text form, including PostgreSQL dates outside datetime.date."""

    def load(self, data):
        return bytes(data).decode("ascii")


def _visible_columns(masks):
    if not isinstance(masks, Mapping):
        raise _Stopped("rejected", "invalid_mask")
    protected = masks.get(B5_SERVING_RELATION, ())
    if not isinstance(protected, (tuple, list, set, frozenset)) or any(
        type(name) is not str or name not in _B5_COLUMNS for name in protected
    ):
        raise _Stopped("rejected", "invalid_mask")
    return tuple(name for name in _B5_COLUMNS if name not in protected)


def _execute(cursor, deadline, statement, params=None):
    remaining = ceil((deadline - monotonic()) * 1000)
    if remaining <= 0:
        raise _Stopped("timeout", "timeout")
    cursor.execute(f"SET LOCAL statement_timeout = {remaining}", prepare=False)
    return cursor.execute(statement, params, prepare=False)


def _verify_structure(rows):
    found = {relation: {} for relation in _COLUMNS}
    for schema, relation, name, oid, collation, scalar, readable, supported, acl_ok in rows:
        key = (schema, relation)
        if not supported:
            raise _Stopped("rejected", "relation")
        if not acl_ok:
            raise _Stopped("rejected", "permission_denied")
        if name in _COLUMNS[key] or key == B5_SERVING_RELATION:
            if not scalar or collation != (_DEFAULT_COLLATION if oid == _TEXT else 0):
                raise _Stopped("rejected", "relation")
            if not readable:
                raise _Stopped("rejected", "permission_denied")
            found[key][name] = oid
    if found != _COLUMNS or tuple(found[B5_SERVING_RELATION]) != tuple(_B5_COLUMNS):
        raise _Stopped("rejected", "relation")


def _run(connection, parsed, deadline):
    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise _Stopped("error", "connection_unavailable")
    with connection.transaction(), connection.cursor(row_factory=tuple_row, binary=False) as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cursor.execute("""
            SET LOCAL search_path = pg_catalog, pg_temp;
            SET LOCAL standard_conforming_strings = on;
            SET LOCAL DateStyle = 'ISO, YMD';
            SET LOCAL row_security = off;
            SET LOCAL constraint_exclusion = off;
            SET LOCAL jit = off;
            SET LOCAL lock_timeout = 0;
            SET LOCAL max_parallel_workers_per_gather = 0;
            SET LOCAL client_min_messages = error;
        """, prepare=False)
        # Pin all relation definitions before the first catalog/data snapshot.
        # MVCC keeps the registry, head and published rows in the same snapshot.
        _execute(cursor, deadline, _LOCK)
        if _execute(cursor, deadline, _TRUSTED_NAMESPACE).fetchone() != (True,):
            raise _Stopped("rejected", "relation")
        schemas, relations = zip(*_COLUMNS)
        structure = _execute(cursor, deadline, _STRUCTURE, (list(schemas), list(relations))).fetchall()
        _verify_structure(structure)
        if _execute(cursor, deadline, _PUBLICATION, (*_B5_MART, _B5_MODEL_SHA256)).fetchall() != [(1,)]:
            raise _Stopped("rejected", "relation")

        cursor.adapters.register_loader(_DATE, _DateText)
        _execute(cursor, deadline, parsed.sql)
        if (tuple(field.name for field in cursor.description) != parsed.columns
                or any(field.type_code not in (_DATE, _INT8) for field in cursor.description)):
            raise _Stopped("error", "query_failed")
        return [list(row) for row in cursor.fetchall()]


def run_query(connection, sql, *, masks, timeout_ms=_MAX_TIMEOUT_MS):
    """Return a bounded query result on an exclusively borrowed idle psycopg connection.

    The caller supplies an admitted reader of an administrator-maintained B5
    installation and its configured per-relation mask mapping. The PostgreSQL
    installation, catalog owners, schema owners and publisher are trusted.
    limitReached indicates that the result filled the Explorer-wide row cap.
    """
    started = monotonic()
    result = {"status": "error", "columns": [], "rows": [], "elapsedMs": 0,
              "limitReached": False, "reason": None}
    try:
        if type(timeout_ms) is not int or not 1 <= timeout_ms <= _MAX_TIMEOUT_MS:
            raise _Stopped("rejected", "invalid_timeout")
        visible = _visible_columns(masks)
        parsed = parse_select(sql, {B5_SERVING_RELATION: visible})
        deadline = started + timeout_ms / 1000
        rows = _run(connection, parsed, deadline)
        if monotonic() >= deadline:
            raise _Stopped("timeout", "timeout")
        result.update(status="success", columns=list(parsed.columns), rows=rows,
                      limitReached=len(rows) == MAX_RESULT_ROWS)
    except SelectRejected as error:
        result.update(status="rejected", reason=error.code)
    except _Stopped as error:
        result.update(status=error.status, reason=error.reason)
    except psycopg.Error as error:
        if error.sqlstate in ("57014", "55P03"):
            result.update(status="timeout", reason="timeout")
        elif error.sqlstate == "42501":
            result.update(status="rejected", reason="permission_denied")
        elif error.sqlstate in ("42P01", "3F000", "42809"):
            result.update(status="rejected", reason="relation")
        else:
            result.update(reason="query_failed")
    result["elapsedMs"] = int((monotonic() - started) * 1000)
    return result

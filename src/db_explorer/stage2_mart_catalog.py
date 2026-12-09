"""Read registered Stage 2 daily totals from an admitted PostgreSQL connection."""

from hashlib import sha256
import json
import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .mart_catalog import _pg_unavailable, _preview_options, _preview_page
from .pg_catalog import DEFAULT_ROWS, MAX_ROWS
from .retail_mart_catalog import _browser_integer


_STATE = "stage2_state"
_VERSIONS = "stage2_versions"
_DAILY = "stage2_daily"
_PREVIEW_COLUMNS = ("day", "total")
_COLUMN_TYPES = {
    _STATE: {
        "singleton": "boolean", "source_id": "text", "mart_name": "text", "metric_id": "text",
        "committed_version": "bigint", "registered_version": "bigint",
    },
    _VERSIONS: {
        "version": "bigint", "ref": "text", "checksum": "text", "idempotency_key": "text",
        "source_stamp": "text",
    },
    _DAILY: {"version": "bigint", "day": "date", "total": "numeric"},
}
_BINDING_ID = re.compile(r"stage2:[0-9a-f]{64}")
_CHECKSUM = re.compile(r"[0-9a-f]{64}")
_METRIC_ID = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_SOURCE_RELATION = re.compile(r"[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}")

_DISCOVER = """
SELECT n.nspname AS schema_name, c.relname AS table_name, a.attname AS column_name,
       pg_catalog.format_type(a.atttypid, a.atttypmod) AS column_type,
       pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT') AS readable
FROM pg_catalog.pg_namespace AS n
JOIN pg_catalog.pg_roles AS owner ON owner.oid = n.nspowner
JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid AND c.relowner = n.nspowner
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname::pg_catalog.text COLLATE pg_catalog."C" ~ %s
  AND owner.rolname::pg_catalog.text COLLATE pg_catalog."C" = n.nspname || '_owner'
  AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
  AND c.relname = ANY(%s::pg_catalog.name[])
  AND c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relispartition AND NOT c.relrowsecurity
ORDER BY n.nspname
"""
_READ_STATE = sql.SQL("""
SELECT singleton, source_id, mart_name, metric_id, committed_version, registered_version
FROM ONLY {} LIMIT 2
""")
_READ_PROOF = sql.SQL("""
SELECT ref, checksum, source_stamp FROM ONLY {} WHERE version = %s LIMIT 2
""")


def _schemas(cursor):
    layouts = {}
    unreadable = set()
    for row in cursor.execute(_DISCOVER, (r"^gold_src_[0-9a-f]{24}$", list(_COLUMN_TYPES))):
        schema, table, column = row["schema_name"], row["table_name"], row["column_name"]
        layouts.setdefault(schema, {}).setdefault(table, {})[column] = row["column_type"]
        if not row["readable"] and (table, column) != (_VERSIONS, "idempotency_key"):
            unreadable.add(schema)
    # Count publications use a separate contract (measure_names and counts).
    # Only the exact daily total layout is served here.
    return [schema for schema, layout in layouts.items() if layout == _COLUMN_TYPES and schema not in unreadable]


def _read_state(cursor, schema):
    rows = cursor.execute(_READ_STATE.format(sql.Identifier(schema, _STATE))).fetchall()
    if len(rows) != 1:
        return None
    state = rows[0]
    if (state["singleton"] is True and state["source_id"] == schema.removeprefix("gold_")
            and _exact_text(state["mart_name"]) and _METRIC_ID.fullmatch(state["metric_id"] or "")):
        return state
    return None


def _exact_text(value):
    return type(value) is str and bool(value) and value.isprintable() and value == value.strip()


def _source_relation(stamp):
    try:
        payload = json.loads(stamp)
        if type(payload) is not list or len(payload) != 3:
            return None
        source_version, relation, silver_identity = payload
        # Only the qualified source name is display evidence; never emit the artifact identity.
        if (type(source_version) is int and source_version > 0 and type(relation) is str
                and _SOURCE_RELATION.fullmatch(relation) and _exact_text(silver_identity)):
            return relation
        return None
    except (TypeError, ValueError, RecursionError):
        return None


def _read_head(cursor, schema, state):
    version = state["committed_version"]
    if version is None or version <= 0 or version != state["registered_version"]:
        return None
    rows = cursor.execute(_READ_PROOF.format(sql.Identifier(schema, _VERSIONS)), (version,)).fetchall()
    if len(rows) != 1:
        return None
    proof = rows[0]
    if not _exact_text(proof["ref"]) or not _CHECKSUM.fullmatch(proof["checksum"] or ""):
        return None
    mart_id = state["mart_name"]
    identity = json.dumps((schema, _DAILY, mart_id, version, proof["ref"], proof["checksum"]), separators=(",", ":"))
    return {
        "binding_id": "stage2:" + sha256(identity.encode()).hexdigest(),
        "mart_id": mart_id, "source_id": state["source_id"],
        "source_table": _source_relation(proof["source_stamp"]),
        "operation": "aggregate", "state": "published", "has_publication": True,
        "published_version": _browser_integer(version), "published_generation": None,
        "published_at": None, "published_quality_passed": None, "published_quality_ref": None,
    }


def _preview_query(relation, masked, sort_by, descending, filters, search):
    columns = {name: sql.Identifier(name) for name in _PREVIEW_COLUMNS}
    visible = {name: column for name, column in columns.items() if name not in masked}
    projections = [
        sql.SQL("NULL::pg_catalog.text AS {}").format(column) if name in masked else column
        for name, column in columns.items()
    ]
    query = sql.SQL("SELECT {} FROM ONLY {} WHERE version = %s").format(
        sql.SQL(", ").join(projections), sql.Identifier(*relation))
    predicates = [
        sql.SQL('({}::pg_catalog.text COLLATE pg_catalog."C") = %s').format(visible[name])
        for name in filters
    ]
    values = list(filters.values())
    if search:
        matches = [
            sql.SQL('pg_catalog.strpos(pg_catalog.lower({}::pg_catalog.text COLLATE pg_catalog."C"), '
                    'pg_catalog.lower(%s COLLATE pg_catalog."C")) > 0').format(column)
            for column in visible.values()
        ]
        predicates.append(sql.SQL("({})").format(sql.SQL(" OR ").join(matches)) if matches else sql.SQL("FALSE"))
        values.extend([search] * len(matches))
    if predicates:
        query += sql.SQL(" AND ") + sql.SQL(" AND ").join(predicates)
    order = []
    if sort_by is not None:
        order.append(sql.SQL("{} {}").format(visible[sort_by], sql.SQL("DESC" if descending else "ASC")))
    order.extend(column for name, column in visible.items() if name != sort_by)
    if order:
        query += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(order)
    return query + sql.SQL(" LIMIT %s OFFSET %s"), values


class Stage2MartCatalog:
    """Discover and read the published head of each authorized daily total store."""

    def __init__(self, connection, *, masks=None):
        self._connection = connection
        self._masks = {} if masks is None else masks

    def list_marts(self):
        result = self._read()
        return {"marts": [], "stage2_unpublished": False, **result}

    def overview(self, binding_id, mart_id):
        def read(cursor, relation, version, mart):
            query = sql.SQL("SELECT pg_catalog.count(version) AS row_count FROM ONLY {} WHERE version = %s")
            count = cursor.execute(query.format(sql.Identifier(*relation)), (version,)).fetchone()["row_count"]
            fields = dict.fromkeys(("description", "grain", "measures", "dimensions"))
            missing_mart_fields = tuple(name for name in ("source_table", "published_at") if mart[name] is None)
            return {
                "status": "ok", "mart": mart, **fields,
                "row_count": {"status": "ok", "value": _browser_integer(count)},
                "missing_fields": (*fields, *missing_mart_fields),
            }

        return self._detail(binding_id, mart_id, read)

    def lineage(self, binding_id, mart_id):
        def read(_cursor, _relation, _version, mart):
            source = mart["source_table"]
            missing = ["bronze_lineage_missing", "silver_lineage_missing"]
            if source is None:
                return {"status": "missing", "reason": "lineage_evidence_missing", "nodes": [], "edges": [],
                        "missing": ["source_lineage_missing", *missing]}
            name = mart["mart_id"]
            return {
                "status": "ok", "missing": missing,
                "nodes": [{"kind": "source_table", "name": source}, {"kind": "mart", "name": name}],
                "edges": [{"kind": "lineage", "from": source, "to": name}],
            }

        return self._detail(binding_id, mart_id, read)

    def build_sql(self, binding_id, mart_id):
        return self._detail(binding_id, mart_id, lambda *_: {
            "status": "missing", "reason": "execution_receipt_missing",
        })

    def structure(self, binding_id, mart_id):
        return self._detail(binding_id, mart_id, lambda *_: {"status": "unsupported"})

    def preview(self, binding_id, mart_id, *, limit=DEFAULT_ROWS, sort_by=None,
                descending=False, filters=None, offset=0, search=""):
        return self._preview(binding_id, mart_id, limit, sort_by, descending, filters, offset, search, simple=False)

    def simple_preview(self, binding_id, mart_id, *, offset, search, sort_by=None, descending=False):
        return self._preview(binding_id, mart_id, DEFAULT_ROWS, sort_by, descending, None, offset, search, simple=True)

    def _preview(self, binding_id, mart_id, limit, sort_by, descending, filters, offset, search, *, simple):
        def read(cursor, relation, version, mart):
            configured = self._masks.get(relation, ())
            mask = set(_PREVIEW_COLUMNS).intersection(configured)
            masked, checked_filters = _preview_options(
                _PREVIEW_COLUMNS, mask, limit, sort_by, descending, filters, offset, search,
            )
            query, values = _preview_query(relation, masked, sort_by, descending, checked_filters, search)
            cap = min(limit, MAX_ROWS)
            rows = cursor.execute(query, (version, *values, cap + 1, offset)).fetchall()
            page = _preview_page(_PREVIEW_COLUMNS, masked, rows, limit, cap)
            if simple:
                page.update(offset=offset, estimated_rows=None, publication={
                    "generation": mart["published_generation"], "published_at": mart["published_at"],
                    "quality_passed": mart["published_quality_passed"], "quality_ref": mart["published_quality_ref"],
                })
            return page

        return self._detail(binding_id, mart_id, read)

    def _detail(self, binding_id, mart_id, read):
        if type(binding_id) is not str or not _BINDING_ID.fullmatch(binding_id) or not _exact_text(mart_id):
            return {"status": "missing"}
        return self._read(read, binding_id, mart_id)

    def _read(self, detail=None, binding_id=None, mart_id=None):
        try:
            if self._connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                return {"status": "unavailable", "reason": "connection_failed"}
            with self._connection.transaction(), self._connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                cursor.execute("SET LOCAL search_path TO pg_catalog")
                marts = []
                initialized = False
                for schema in _schemas(cursor):
                    state = _read_state(cursor, schema)
                    if state is None:
                        continue
                    initialized = True
                    if detail is not None and state["mart_name"] != mart_id:
                        continue
                    mart = _read_head(cursor, schema, state)
                    if mart is None:
                        continue
                    if detail is None:
                        marts.append(mart)
                    elif mart["binding_id"] == binding_id:
                        return detail(cursor, (schema, _DAILY), state["committed_version"], mart)
                if detail is not None:
                    return {"status": "missing"}
                return {"status": "ok", "marts": marts, "stage2_unpublished": initialized and not marts}
        except psycopg.Error as error:
            return _pg_unavailable(error)

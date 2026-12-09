"""Read registered Stage 2 marts from an admitted PostgreSQL connection."""

from hashlib import sha256
import json
import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .mart_catalog import _pg_unavailable, _preview_options, _preview_page
from .pg_catalog import CatalogRequestError, DEFAULT_ROWS, MAX_ROWS
from .retail_mart_catalog import _browser_integer


_CATEGORY_PREFIX = "stage2_category"
_CATEGORY_SOURCE = "game_demo.purchases"
_CATEGORY_CONTRACT = {
    "mart_name": "dm_daily_payment_by_product_type",
    "metric_id": "dm_daily_payment_by_product_type.total",
    "category_column": "product_type",
}
_PREVIEW_COLUMNS = {
    "stage2_daily": {"day": "day", "total": "total"},
    "stage2_category_daily": {"day": "day", "product_type": "category", "total": "total"},
}
_MAX_CATEGORY_FILTER_LENGTH = 256
_COLUMN_TYPES = {
    "state": {
        "singleton": "boolean", "source_id": "text", "mart_name": "text", "metric_id": "text",
        "committed_version": "bigint", "registered_version": "bigint",
    },
    "versions": {
        "version": "bigint", "ref": "text", "checksum": "text", "idempotency_key": "text",
        "source_stamp": "text",
    },
    "daily": {"version": "bigint", "day": "date", "total": "numeric"},
}
_LAYOUTS = {
    "stage2": {f"stage2_{table}": columns for table, columns in _COLUMN_TYPES.items()},
    _CATEGORY_PREFIX: {
        "stage2_category_state": {**_COLUMN_TYPES["state"], "category_column": "text"},
        "stage2_category_versions": {
            **_COLUMN_TYPES["versions"], "data_as_of": "timestamp with time zone", "category_policy_sha256": "text",
        },
        "stage2_category_daily": {**_COLUMN_TYPES["daily"], "category": "text"},
    },
}
_TABLES = [table for layout in _LAYOUTS.values() for table in layout]
_PRIVATE_VERSION_COLUMNS = {"idempotency_key", "data_as_of", "category_policy_sha256"}
_REGISTRY = "stage2_mart_registry"
_REGISTRY_COLUMNS = {
    "mart_name": "text", "table_name": "text", "source_id": "text", "metric_id": "text",
    "version": "bigint", "ref": "text", "checksum": "text", "idempotency_key": "text",
    "source_stamp": "text", "column_roles": "jsonb", "data_as_of": "timestamp with time zone",
    "category_policy_sha256": "text", "published_at": "timestamp with time zone",
}
_LEGACY_SCHEMA = re.compile(r"gold_src_[0-9a-f]{24}")
_BINDING_ID = re.compile(r"stage2:[0-9a-f]{64}")
_CHECKSUM = re.compile(r"[0-9a-f]{64}")
_METRIC_ID = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_SOURCE_RELATION = re.compile(r"[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}")
_SQL_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
_SYSTEM_COLUMNS = frozenset({"tableoid", "xmin", "cmin", "xmax", "cmax", "ctid", "oid"})


def _identifier(value, *, reserved=()):
    # Keep the same identifier boundary without importing the publisher into the read-only image.
    if type(value) is not str or not _SQL_IDENTIFIER.fullmatch(value):
        raise ValueError("Invalid Stage 2 identifier")
    folded = value.lower()
    if folded.startswith(("stage2_", "pg_")) or folded in _SYSTEM_COLUMNS or folded in reserved:
        raise ValueError("Reserved Stage 2 identifier")

_DISCOVER = sql.SQL("""
SELECT n.nspname AS schema_name, c.relname AS table_name, c.oid AS table_oid, a.attname AS column_name,
       pg_catalog.format_type(a.atttypid, a.atttypmod) AS column_type,
       c.relowner = n.nspowner AS schema_owned,
       owner.rolname::pg_catalog.text COLLATE pg_catalog."C" = n.nspname || '_owner' AS legacy_owner,
       pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT') AS readable
FROM pg_catalog.pg_namespace AS n
JOIN pg_catalog.pg_roles AS owner ON owner.oid = n.nspowner
JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname::pg_catalog.text COLLATE pg_catalog."C" {} %s
  AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
  AND c.relname = ANY(%s::pg_catalog.name[])
  AND c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relispartition AND NOT c.relrowsecurity
ORDER BY n.nspname
""")
_READ_STATE = sql.SQL("""
SELECT singleton, source_id, mart_name, metric_id, committed_version, registered_version{}
FROM ONLY {} LIMIT 2
""")
_READ_PROOF = sql.SQL("""
SELECT ref, checksum, source_stamp FROM ONLY {} WHERE version = %s LIMIT 2
""")
_REGISTRY_KEYS = """
SELECT k.contype::text AS kind, pg_catalog.array_agg(a.attname::text ORDER BY key.position) AS columns
FROM pg_catalog.pg_constraint AS k
CROSS JOIN LATERAL pg_catalog.unnest(k.conkey) WITH ORDINALITY AS key(attnum, position)
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = k.conrelid AND a.attnum = key.attnum
WHERE k.conrelid = %s AND k.contype IN ('p', 'u')
GROUP BY k.oid
"""
_READ_REGISTRY = sql.SQL("""
SELECT DISTINCT ON (mart_name COLLATE pg_catalog."C")
       mart_name, table_name, source_id, metric_id, version, ref, checksum, source_stamp, column_roles,
       CASE WHEN pg_catalog.isfinite(published_at) THEN published_at END AS published_at
FROM ONLY {}
{}
ORDER BY mart_name COLLATE pg_catalog."C", version DESC
""")


def _discover(cursor, names, *, schema=None):
    layouts = {}
    # Exact schema lookup for the already discovered registry's physical relations.
    query = _DISCOVER.format(sql.SQL("~" if schema is None else "="))
    for row in cursor.execute(query, (schema if schema is not None else r"^gold_.+$", names)):
        tables = layouts.setdefault(row["schema_name"], {})
        table = tables.setdefault(row["table_name"], {
            "oid": row["table_oid"], "columns": {}, "unreadable": set(),
            "schema_owned": row["schema_owned"], "legacy_owner": row["legacy_owner"],
        })
        column = row["column_name"]
        table["columns"][column] = row["column_type"]
        if not row["readable"]:
            table["unreadable"].add(column)
    return layouts


def _legacy_stores(schema, tables):
    if not _LEGACY_SCHEMA.fullmatch(schema):
        return
    for prefix, expected in _LAYOUTS.items():
        for name, columns in expected.items():
            table = tables.get(name)
            if table is None or not (table["schema_owned"] and table["legacy_owner"]):
                break
            private = _PRIVATE_VERSION_COLUMNS if name.endswith("_versions") else set()
            if table["columns"] != columns or table["unreadable"] - private:
                break
        else:
            yield prefix


def _read_state(cursor, schema, prefix):
    category = sql.SQL(", category_column" if prefix == _CATEGORY_PREFIX else "")
    rows = cursor.execute(_READ_STATE.format(category, sql.Identifier(schema, f"{prefix}_state"))).fetchall()
    if len(rows) != 1:
        return None
    state = rows[0]
    if state["singleton"] is not True or state["source_id"] != schema.removeprefix("gold_"):
        return None
    if prefix == _CATEGORY_PREFIX:
        if any(state[key] != value for key, value in _CATEGORY_CONTRACT.items()):
            return None
    elif not _exact_text(state["mart_name"]) or not _METRIC_ID.fullmatch(state["metric_id"] or ""):
        return None
    return state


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


def _read_head(cursor, schema, prefix, state):
    version = state["committed_version"]
    if version is None or version <= 0 or version != state["registered_version"]:
        return None
    rows = cursor.execute(_READ_PROOF.format(sql.Identifier(schema, f"{prefix}_versions")), (version,)).fetchall()
    if len(rows) != 1:
        return None
    proof = rows[0]
    if not _exact_text(proof["ref"]) or not _CHECKSUM.fullmatch(proof["checksum"] or ""):
        return None
    source_relation = _source_relation(proof["source_stamp"])
    if prefix == _CATEGORY_PREFIX and source_relation != _CATEGORY_SOURCE:
        return None
    return _published_mart((schema, f"{prefix}_daily"), state, version, proof, source_relation)


def _published_mart(relation, state, version, proof, source_relation, published_at=None):
    mart_id = state["mart_name"]
    identity = json.dumps((*relation, mart_id, version, proof["ref"], proof["checksum"]),
                          separators=(",", ":"))
    return {
        "binding_id": "stage2:" + sha256(identity.encode()).hexdigest(),
        "mart_id": mart_id, "source_id": state["source_id"],
        "source_table": source_relation,
        "operation": "aggregate", "state": "published", "has_publication": True,
        "published_version": _browser_integer(version), "published_generation": None,
        "published_at": published_at, "published_quality_passed": None, "published_quality_ref": None,
    }


def _registry_heads(cursor, schema, tables, mart_id):
    registry = tables.get(_REGISTRY)
    if registry is None or not registry["schema_owned"]:
        return []
    source_id = schema.removeprefix("gold_")
    if any(not (char.isalnum() or char in "_-") for char in source_id):
        return []
    if registry["columns"] != _REGISTRY_COLUMNS or registry["unreadable"] - _PRIVATE_VERSION_COLUMNS:
        return []
    keys = {(row["kind"], tuple(row["columns"])) for row in cursor.execute(_REGISTRY_KEYS, (registry["oid"],))}
    if not {("p", ("mart_name", "version")), ("u", ("mart_name", "idempotency_key"))} <= keys:
        return []
    where = sql.SQL('WHERE mart_name COLLATE pg_catalog."C" = %s') if mart_id is not None else sql.SQL("")
    params = (mart_id,) if mart_id is not None else ()
    return cursor.execute(_READ_REGISTRY.format(sql.Identifier(schema, _REGISTRY), where), params).fetchall()


def _dynamic_columns(head, schema):
    name = head["mart_name"]
    if (head["table_name"] != name or head["source_id"] != schema.removeprefix("gold_")
            or not _METRIC_ID.fullmatch(head["metric_id"] or "") or head["version"] <= 0
            or not _exact_text(head["ref"]) or not _CHECKSUM.fullmatch(head["checksum"] or "")
            or head["published_at"] is None):
        return None
    roles = head["column_roles"]
    if type(roles) is not dict or roles.keys() != {"time", "category", "measures"} or roles["time"] != "day":
        return None
    measures, category = roles["measures"], roles["category"]
    if type(measures) is not list or not measures or (category is not None and measures != ["total"]):
        return None
    try:
        _identifier(name)
        for measure in measures:
            _identifier(measure, reserved=("day", "version"))
        if category is not None:
            _identifier(category, reserved=("day", "version", "total"))
    except ValueError:
        return None
    if len(set(measures)) != len(measures):
        return None
    columns = {"version": {"bigint"}, "day": {"date"}}
    if category is not None:
        columns[category] = {"text"}
    value_types = {"numeric"} if measures == ["total"] else {"numeric", "bigint"}
    columns.update(dict.fromkeys(measures, value_types))
    return columns


def _dynamic_marts(cursor, schema, heads):
    candidates = {}
    for head in heads:
        columns = _dynamic_columns(head, schema)
        source = _source_relation(head["source_stamp"])
        if columns is not None and source is not None:
            candidates[head["mart_name"]] = (head, columns, source)
    if not candidates:
        return
    tables = _discover(cursor, list(candidates), schema=schema).get(schema, {})
    for name, (head, columns, source) in candidates.items():
        table = tables.get(name)
        if table is None:
            continue
        actual = table["columns"]
        if table["unreadable"] or actual.keys() != columns.keys() or any(
            actual[column] not in types for column, types in columns.items()
        ):
            continue
        version = head["version"]
        relation = (schema, name)
        mart = _published_mart(relation, head, version, head, source, head["published_at"])
        projection = {column: column for column in columns if column != "version"}
        yield mart, relation, version, projection, head["column_roles"]


def _preview_projection(name, physical, masked):
    if name in masked:
        return sql.SQL("NULL::pg_catalog.text AS {}").format(sql.Identifier(name))
    column = sql.Identifier(physical)
    if name != physical:
        return sql.SQL("{} AS {}").format(column, sql.Identifier(name))
    return column


def _preview_query(relation, physical_columns, masked, sort_by, descending, filters, search):
    columns = {name: sql.Identifier(physical) for name, physical in physical_columns.items()}
    visible = {name: column for name, column in columns.items() if name not in masked}
    projections = [
        _preview_projection(name, physical, masked) for name, physical in physical_columns.items()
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
    """Discover and read the published head of each authorized Stage 2 store."""

    def __init__(self, connection, *, masks=None):
        self._connection = connection
        self._masks = {} if masks is None else masks

    def list_marts(self):
        result = self._read()
        return {"marts": [], "stage2_unpublished": False, **result}

    def overview(self, binding_id, mart_id):
        def read(cursor, relation, version, mart, _columns, roles):
            query = sql.SQL("SELECT pg_catalog.count(version) AS row_count FROM ONLY {} WHERE version = %s")
            count = cursor.execute(query.format(sql.Identifier(*relation)), (version,)).fetchone()["row_count"]
            fields = dict.fromkeys(("description", "grain", "measures", "dimensions"))
            if roles is not None:
                category = roles["category"]
                fields.update(grain=roles["time"], measures=roles["measures"],
                              dimensions=[] if category is None else [category])
            missing = tuple(name for name, value in fields.items() if value is None)
            missing += tuple(name for name in ("source_table", "published_at") if mart[name] is None)
            return {
                "status": "ok", "mart": mart, **fields,
                "row_count": {"status": "ok", "value": _browser_integer(count)},
                "missing_fields": missing,
            }

        return self._detail(binding_id, mart_id, read)

    def lineage(self, binding_id, mart_id):
        def read(_cursor, _relation, _version, mart, _columns, _category):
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
        def read(cursor, relation, version, mart, physical_columns, roles):
            columns = tuple(physical_columns)
            configured = self._masks.get(relation, ())
            mask = {name for name, physical in physical_columns.items() if physical in configured}
            masked, checked_filters = _preview_options(
                columns, mask, limit, sort_by, descending, filters, offset, search,
            )
            category = roles["category"] if roles is not None else relation[1] == "stage2_category_daily"
            if category and any(
                len(value) > _MAX_CATEGORY_FILTER_LENGTH for value in checked_filters.values()
            ):
                raise CatalogRequestError("invalid_filter")
            query, values = _preview_query(
                relation, physical_columns, masked, sort_by, descending, checked_filters, search,
            )
            cap = min(limit, MAX_ROWS)
            rows = cursor.execute(query, (version, *values, cap + 1, offset)).fetchall()
            page = _preview_page(columns, masked, rows, limit, cap)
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
                unpublished = False
                for schema, tables in _discover(cursor, [*_TABLES, _REGISTRY]).items():
                    heads = _registry_heads(cursor, schema, tables, mart_id)
                    # A registered name supersedes its legacy entry even if its current release fails validation.
                    claimed = {head["mart_name"] for head in heads}
                    for mart, relation, version, columns, roles in _dynamic_marts(cursor, schema, heads):
                        if detail is None:
                            marts.append(mart)
                        elif mart["binding_id"] == binding_id:
                            return detail(cursor, relation, version, mart, columns, roles)
                    for prefix in _legacy_stores(schema, tables):
                        state = _read_state(cursor, schema, prefix)
                        if state is None or state["mart_name"] in claimed:
                            continue
                        if detail is not None and state["mart_name"] != mart_id:
                            continue
                        mart = _read_head(cursor, schema, prefix, state)
                        if mart is None:
                            unpublished = True
                            continue
                        if detail is None:
                            marts.append(mart)
                        elif mart["binding_id"] == binding_id:
                            table = f"{prefix}_daily"
                            return detail(cursor, (schema, table), state["committed_version"], mart,
                                          _PREVIEW_COLUMNS[table], None)
                if detail is not None:
                    return {"status": "missing"}
                return {"status": "ok", "marts": marts, "stage2_unpublished": unpublished}
        except psycopg.Error as error:
            return _pg_unavailable(error)

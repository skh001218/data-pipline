"""Fixed catalog queries on an admitted, read-only psycopg connection.

Object IDs are opaque, database-local kind/OID pairs returned by tree().
Catalog visibility is scoped to schemas with USAGE. PostgreSQL still enforces
relation and column privileges when reading rows.
"""

from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from functools import wraps
import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .postgres import PostgresConnectionError, _failure_reason


DEFAULT_ROWS = 20
MAX_ROWS = 200
_MAX_SEARCH_LENGTH = 256
_MAX_OFFSET = 2**63 - 1  # PostgreSQL OFFSET is a signed bigint.
_GROUPS = {"table": "tables", "view": "views", "function": "functions",
           "procedure": "procedures"}
_VISIBLE = """
    n.nspname <> 'information_schema'
    AND n.nspname !~ '^pg_'
    AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
"""
_SCHEMAS = f"""
    SELECT n.oid, n.nspname AS name
    FROM pg_catalog.pg_namespace AS n
    WHERE {_VISIBLE}
"""
_RELATIONS = f"""
    SELECT c.oid, n.oid AS schema_oid, n.nspname AS schema, c.relname AS name,
           c.relkind AS catalog_kind,
           CASE WHEN c.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END AS kind,
           c.relispartition AS is_partition,
           pg_catalog.obj_description(c.oid, 'pg_class') AS comment
    FROM pg_catalog.pg_class AS c
    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
    WHERE {_VISIBLE} AND c.relkind IN ('r', 'p', 'f', 'v', 'm')
"""
_ROUTINES = f"""
    SELECT p.oid, n.oid AS schema_oid, n.nspname AS schema, p.proname AS name,
           p.prokind AS catalog_kind,
           CASE WHEN p.prokind = 'p' THEN 'procedure' ELSE 'function' END AS kind,
           pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_arguments
    FROM pg_catalog.pg_proc AS p
    JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
    WHERE {_VISIBLE} AND p.prokind IN ('f', 'w', 'p')
"""
_ID = re.compile(r"(schema|table|view|function|procedure):([1-9][0-9]{0,9})")


class CatalogRequestError(ValueError):
    """A stable reason suitable for display without database diagnostics."""

    @property
    def reason(self):
        return str(self)


def _stable_errors(operation):
    @wraps(operation)
    def run(*args, **kwargs):
        try:
            return operation(*args, **kwargs)
        except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn,
                psycopg.errors.InvalidSchemaName):
            failure = CatalogRequestError("object_changed")
        except psycopg.Error as error:
            failure = PostgresConnectionError(_failure_reason(error, opening=False))
        raise failure
    return run


@contextmanager
def _cursor(connection):
    with connection.transaction(), connection.cursor(row_factory=dict_row) as cursor:
        yield cursor


def _object(cursor, object_id):
    match = _ID.fullmatch(object_id) if isinstance(object_id, str) else None
    if match is None or int(match[2]) > 4294967295:
        raise CatalogRequestError("invalid_object_id")
    kind, oid = match[1], int(match[2])
    if kind == "schema":
        row = cursor.execute(_SCHEMAS + " AND n.oid = %s::oid", (oid,)).fetchone()
    else:
        query = _RELATIONS if kind in ("table", "view") else _ROUTINES
        row = cursor.execute(
            "SELECT * FROM (" + query + ") AS object WHERE oid = %s::oid AND kind = %s",
            (oid, kind),
        ).fetchone()
    if row is None:
        raise CatalogRequestError("object_not_found")
    return {"id": object_id, "kind": kind, **row}


def _summary(row):
    return {"id": f"{row['kind']}:{row['oid']}", **{
        key: value for key, value in row.items() if key not in ("oid", "schema_oid")
    }}


@_stable_errors
def tree(connection):
    """Return the current database and its visible schemas grouped by object kind."""
    with _cursor(connection) as cursor:
        database = cursor.execute("SELECT pg_catalog.current_database() AS name").fetchone()["name"]
        schemas = {
            row["oid"]: {"id": f"schema:{row['oid']}", "name": row["name"],
                         **{group: [] for group in _GROUPS.values()}}
            for row in cursor.execute(_SCHEMAS + " ORDER BY n.nspname").fetchall()
        }
        for query in (_RELATIONS, _ROUTINES):
            rows = cursor.execute(
                "SELECT * FROM (" + query + ") AS object ORDER BY name, oid"
            ).fetchall()
            for row in rows:
                schema = schemas.get(row["schema_oid"])
                if schema is not None:
                    schema[_GROUPS[row["kind"]]].append(_summary(row))
        for schema in schemas.values():
            schema["counts"] = {group: len(schema[group]) for group in _GROUPS.values()}
    return {"database": database, "schemas": list(schemas.values())}


_COLUMNS = """
    SELECT a.attname AS name, pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
           NOT (a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS nullable,
           a.attnotnull AS column_not_null, a.attidentity AS identity,
           a.attgenerated AS generated, pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS expression,
           pg_catalog.col_description(a.attrelid, a.attnum) AS comment,
           EXISTS (
               SELECT FROM pg_catalog.pg_index AS i
               WHERE i.indrelid = a.attrelid AND i.indisprimary
                 AND a.attnum = ANY ((i.indkey::smallint[])[0:i.indnkeyatts-1])
           ) AS primary_key,
           ARRAY(
               SELECT i.indexrelid::regclass::text FROM pg_catalog.pg_index AS i
               WHERE i.indrelid = a.attrelid AND i.indisunique AND i.indisvalid
                 AND i.indpred IS NULL AND i.indexprs IS NULL
                 AND a.attnum = ANY ((i.indkey::smallint[])[0:i.indnkeyatts-1])
               ORDER BY i.indexrelid
           ) AS unique_indexes,
           CASE WHEN a.attcollation <> t.typcollation THEN
               pg_catalog.format('%%I.%%I', cn.nspname, co.collname) END AS collation
    FROM pg_catalog.pg_attribute AS a
    JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
    LEFT JOIN pg_catalog.pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    LEFT JOIN pg_catalog.pg_collation AS co ON co.oid = a.attcollation
    LEFT JOIN pg_catalog.pg_namespace AS cn ON cn.oid = co.collnamespace
    WHERE a.attrelid = %s::oid AND a.attnum > 0 AND NOT a.attisdropped
    ORDER BY a.attnum
"""
_CONSTRAINTS = """
    SELECT conname AS name, contype AS kind, convalidated AS validated,
           pg_catalog.pg_get_constraintdef(oid) AS definition
    FROM pg_catalog.pg_constraint
    WHERE conrelid = %s::oid AND contype IN ('p', 'u', 'f', 'c', 'x')
    ORDER BY conname
"""
_INDEXES = """
    SELECT c.relname AS name, am.amname AS method, i.indisunique AS unique,
           i.indisprimary AS primary, i.indisvalid AS valid,
           ARRAY(SELECT pg_catalog.pg_get_indexdef(i.indexrelid, k.position, false)
                 FROM pg_catalog.generate_series(1, i.indnkeyatts::integer) AS k(position)
                 ORDER BY k.position) AS keys,
           ARRAY(SELECT pg_catalog.pg_get_indexdef(i.indexrelid, k.position, false)
                 FROM pg_catalog.generate_series(i.indnkeyatts + 1, i.indnatts::integer) AS k(position)
                 ORDER BY k.position) AS included_columns,
           pg_catalog.pg_get_indexdef(i.indexrelid) AS definition
    FROM pg_catalog.pg_index AS i
    JOIN pg_catalog.pg_class AS c ON c.oid = i.indexrelid
    JOIN pg_catalog.pg_am AS am ON am.oid = c.relam
    WHERE i.indrelid = %s::oid
    ORDER BY c.relname
"""


@_stable_errors
def describe(connection, object_id):
    """Return metadata for an object from the tree, including relation structure."""
    with _cursor(connection) as cursor:
        obj = _object(cursor, object_id)
        args = (obj["oid"],)
        if obj["kind"] == "schema":
            obj.update(_schema_stats(cursor, obj["oid"]))
        if obj["kind"] in ("table", "view"):
            columns = cursor.execute(_COLUMNS, args).fetchall()
            for column in columns:
                column.pop("column_not_null")
                expression = column.pop("expression")
                column["default"] = expression if not column["generated"] else None
                column["generation_expression"] = expression if column["generated"] else None
            obj["columns"] = columns
            obj["indexes"] = cursor.execute(_INDEXES, args).fetchall()
            obj["constraints"] = cursor.execute(_CONSTRAINTS, args).fetchall()
        if obj["kind"] in ("function", "procedure"):
            obj.update(cursor.execute("""
                SELECT pg_catalog.pg_get_function_arguments(p.oid) AS arguments,
                       pg_catalog.pg_get_function_result(p.oid) AS return_type,
                       l.lanname AS language
                FROM pg_catalog.pg_proc AS p JOIN pg_catalog.pg_language AS l ON l.oid = p.prolang
                WHERE p.oid = %s::oid
            """, args).fetchone())
        return obj


_FKS = f"""
    WITH visible_relations AS ({_RELATIONS})
    SELECT con.conname AS name,
           src.oid AS source_oid, src.schema AS source_schema, src.name AS source_name,
           dst.oid AS target_oid, dst.schema AS target_schema, dst.name AS target_name,
           ARRAY(SELECT a.attname FROM pg_catalog.unnest(con.conkey) WITH ORDINALITY AS k(num, pos)
                 JOIN pg_catalog.pg_attribute AS a ON a.attrelid = src.oid AND a.attnum = k.num
                 ORDER BY k.pos) AS source_columns,
           ARRAY(SELECT a.attname FROM pg_catalog.unnest(con.confkey) WITH ORDINALITY AS k(num, pos)
                 JOIN pg_catalog.pg_attribute AS a ON a.attrelid = dst.oid AND a.attnum = k.num
                 ORDER BY k.pos) AS target_columns
    FROM pg_catalog.pg_constraint AS con
    JOIN visible_relations AS src ON src.oid = con.conrelid
    JOIN visible_relations AS dst ON dst.oid = con.confrelid
    WHERE con.contype = 'f' AND (src.oid = %s::oid OR dst.oid = %s::oid)
    ORDER BY src.schema, src.name, con.conname
"""
_VIEW_DEPENDENCIES = f"""
    SELECT DISTINCT target.*
    FROM pg_catalog.pg_rewrite AS rule
    JOIN pg_catalog.pg_depend AS d ON d.objid = rule.oid
        AND d.classid = 'pg_catalog.pg_rewrite'::regclass
        AND d.refclassid = 'pg_catalog.pg_class'::regclass AND d.deptype = 'n'
    JOIN ({_RELATIONS}) AS target ON target.oid = d.refobjid
    WHERE rule.ev_class = %s::oid AND rule.rulename = '_RETURN' AND target.oid <> rule.ev_class
    ORDER BY target.schema, target.name, target.oid
"""


@_stable_errors
def relationships(connection, object_id):
    """Return FK edges in both directions and direct visible view dependencies."""
    with _cursor(connection) as cursor:
        obj = _object(cursor, object_id)
        result = {"incoming": [], "outgoing": [], "references": []}
        if obj["kind"] == "view":
            rows = cursor.execute(_VIEW_DEPENDENCIES, (obj["oid"],)).fetchall()
            result["references"] = [_summary(row) for row in rows]
        elif obj["kind"] == "table":
            for row in cursor.execute(_FKS, (obj["oid"], obj["oid"])).fetchall():
                edge = {"name": row["name"]}
                for end in ("source", "target"):
                    edge[end] = {"id": f"table:{row[end + '_oid']}",
                                 "schema": row[end + "_schema"], "name": row[end + "_name"],
                                 "columns": row[end + "_columns"]}
                if row["source_oid"] == obj["oid"]:
                    result["outgoing"].append(edge)
                if row["target_oid"] == obj["oid"]:
                    result["incoming"].append(edge)
        else:
            raise CatalogRequestError("relationships_unavailable")
        return result


def _schema_stats(cursor, oid):
    rows = cursor.execute(f"""
        SELECT kind, count(*) AS count,
               sum(CASE WHEN catalog_kind IN ('r', 'm')
                        THEN pg_catalog.pg_total_relation_size(oid) ELSE 0 END) AS bytes
        FROM ({_RELATIONS}) AS relations WHERE schema_oid = %s::oid GROUP BY kind
        UNION ALL
        SELECT kind, count(*) AS count, 0 AS bytes
        FROM ({_ROUTINES}) AS routines WHERE schema_oid = %s::oid GROUP BY kind
    """, (oid, oid)).fetchall()
    counts = dict.fromkeys(_GROUPS.values(), 0)
    counts.update({_GROUPS[row["kind"]]: row["count"] for row in rows})
    return {"counts": counts, "total_bytes": sum(int(row["bytes"] or 0) for row in rows)}


@_stable_errors
def stats(connection, object_id):
    """Return estimates, local relation bytes, and cumulative maintenance timestamps.

    Schema bytes sum storage for visible heap relations and materialized views in
    the schema, including their indexes and TOAST. Unknown estimates and objects
    without local storage report None. Partition roots report catalog estimates
    when present and have no local storage.
    """
    with _cursor(connection) as cursor:
        obj = _object(cursor, object_id)
        if obj["kind"] == "schema":
            return _schema_stats(cursor, obj["oid"])
        if obj["kind"] not in ("table", "view"):
            raise CatalogRequestError("stats_unavailable")
        return cursor.execute("""
            SELECT CASE WHEN c.reltuples >= 0 AND c.relkind IN ('r', 'p', 'm', 'f')
                        THEN c.reltuples::bigint END AS estimated_rows,
                   CASE WHEN c.relkind IN ('r', 'm')
                        THEN pg_catalog.pg_total_relation_size(c.oid) END AS total_bytes,
                   s.last_vacuum, s.last_autovacuum, s.last_analyze, s.last_autoanalyze
            FROM pg_catalog.pg_class AS c
            LEFT JOIN pg_catalog.pg_stat_all_tables AS s ON s.relid = c.oid
            WHERE c.oid = %s::oid
        """, (obj["oid"],)).fetchone()


@_stable_errors
def definition(connection, object_id, *, table_history=None):
    """Return display text with its provenance.

    PostgreSQL deparses view SELECTs and routine CREATE statements. For string
    SQL and procedural-language bodies, stored_body preserves catalog body text.
    Base-table DDL is a structural reconstruction of columns and constraints.
    It omits physical options, identity sequence options, indexes outside
    constraints, grants, policies, triggers and other dependent objects.
    """
    with _cursor(connection) as cursor:
        obj = _object(cursor, object_id)
        args = (obj["oid"],)
        if obj["kind"] in ("function", "procedure"):
            row = cursor.execute("""
                SELECT pg_catalog.pg_get_functiondef(p.oid) AS text,
                       CASE WHEN prosqlbody IS NULL AND (l.lanname = 'sql' OR l.lanispl)
                            THEN prosrc END AS stored_body
                FROM pg_catalog.pg_proc AS p JOIN pg_catalog.pg_language AS l ON l.oid = p.prolang
                WHERE p.oid = %s::oid
            """, args).fetchone()
            return {"source": "pg_get_functiondef", **row}
        if obj["kind"] == "view":
            row = cursor.execute(
                "SELECT pg_catalog.pg_get_viewdef(%s::oid) AS text", args,
            ).fetchone()
            return {"source": "pg_get_viewdef", **row}
        if obj["kind"] != "table":
            raise CatalogRequestError("definition_unavailable")
        if table_history is not None:
            # Approved historical SQL can expose more than ordinary catalog metadata.
            access = cursor.execute(
                "SELECT pg_catalog.has_table_privilege(%s::oid, 'SELECT') AS allowed", args,
            ).fetchone()
            if not access or not access["allowed"]:
                raise CatalogRequestError("permission_denied")
            return table_history(obj["schema"], obj["name"])
        return _table_definition(cursor, connection, obj)


def _table_definition(cursor, connection, obj):
    args = (obj["oid"],)
    table = cursor.execute("""
        SELECT c.relpersistence, c.reloftype <> 0 AS typed,
               EXISTS (SELECT FROM pg_catalog.pg_inherits WHERE inhrelid = c.oid) AS inherits,
               pg_catalog.pg_get_partkeydef(c.oid) AS partition_key
        FROM pg_catalog.pg_class AS c WHERE c.oid = %s::oid
    """, args).fetchone()
    if obj["catalog_kind"] not in ("r", "p") or table["typed"] or table["inherits"]:
        raise CatalogRequestError("definition_unavailable")
    clauses = []
    for column in cursor.execute(_COLUMNS, args).fetchall():
        clause = sql.Identifier(column["name"]).as_string(connection) + " " + column["data_type"]
        if column["collation"]:
            clause += " COLLATE " + column["collation"]
        if column["identity"]:
            mode = "ALWAYS" if column["identity"] == "a" else "BY DEFAULT"
            clause += f" GENERATED {mode} AS IDENTITY"
        elif column["generated"]:
            mode = "STORED" if column["generated"] == "s" else "VIRTUAL"
            clause += f" GENERATED ALWAYS AS ({column['expression']}) {mode}"
        elif column["expression"] is not None:
            clause += " DEFAULT " + column["expression"]
        if column["column_not_null"]:
            clause += " NOT NULL"
        clauses.append(clause)
    for constraint in cursor.execute(_CONSTRAINTS, args).fetchall():
        name = sql.Identifier(constraint["name"]).as_string(connection)
        clauses.append(f"CONSTRAINT {name} {constraint['definition']}")
    name = sql.Identifier(obj["schema"], obj["name"]).as_string(connection)
    prefix = "CREATE UNLOGGED TABLE" if table["relpersistence"] == "u" else "CREATE TABLE"
    body = ",\n  ".join(clauses)
    text = f"{prefix} {name} (\n  {body}\n)"
    if table["partition_key"]:
        text += " PARTITION BY " + table["partition_key"]
    return {"source": "reconstructed_base_table", "text": text + ";"}


# Restrict output to familiar built-in types so a preview never selects a custom
# type's output function. Changing this list also changes allowed filter/sort types.
_PREVIEW_TYPES = (
    "bool", "int2", "int4", "int8", "float4", "float8", "numeric", "money", "text",
    "varchar", "bpchar", "name", "bytea", "uuid", "date", "timestamp", "timestamptz",
    "time", "timetz", "interval", "json", "jsonb", "inet", "cidr", "macaddr", "macaddr8",
)
_PREVIEW_COLUMNS = """
    SELECT a.attname AS name, pg_catalog.quote_ident(a.attname) AS quoted,
           t.typname AS type, a.attgenerated AS generated,
           tn.nspname = 'pg_catalog' AND t.typname = ANY(%s::name[]) AS supported
    FROM pg_catalog.pg_attribute AS a
    JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
    JOIN pg_catalog.pg_namespace AS tn ON tn.oid = t.typnamespace
    WHERE a.attrelid = %s::oid AND a.attnum > 0 AND NOT a.attisdropped
    ORDER BY a.attnum
"""


def _plain_heap(cursor, oid, *, reject_children=False):
    row = cursor.execute("""
        SELECT c.relkind = 'r' AND am.amname = 'heap' AND NOT c.relrowsecurity
               AND (NOT %s OR NOT c.relhassubclass) AS supported
        FROM pg_catalog.pg_class AS c
        LEFT JOIN pg_catalog.pg_am AS am ON am.oid = c.relam
        WHERE c.oid = %s::oid
    """, (reject_children, oid)).fetchone()
    return row is not None and row["supported"]


@_stable_errors
def exact_count(connection, object_id):
    """Count rows in one local heap using the admitted connection's statement timeout.

    Use stats() for the initial estimate. The exact count is a separate request
    and excludes rows stored in inheritance children.
    """
    with _cursor(connection) as cursor:
        obj = _object(cursor, object_id)
        if obj.get("catalog_kind") != "r":
            raise CatalogRequestError("exact_count_unavailable")
        relation = sql.Identifier(obj["schema"], obj["name"])
        cursor.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS SHARE MODE").format(relation))
        if _object(cursor, object_id) != obj:
            raise CatalogRequestError("object_changed")
        if not _plain_heap(cursor, obj["oid"]):
            raise CatalogRequestError("exact_count_unavailable")

        result = cursor.execute(sql.SQL(
            "SELECT pg_catalog.count(*) AS row_count FROM ONLY {}"
        ).format(relation)).fetchone()
        if _object(cursor, object_id) != obj:
            raise CatalogRequestError("object_changed")
    return result


def _plain_view(cursor, oid, columns):
    # Only accept the server's deparse of a direct, same-name column projection
    # from one heap table. Dependency metadata alone misses built-in expressions.
    sources = cursor.execute(_VIEW_DEPENDENCIES, (oid,)).fetchall()
    if len(sources) != 1 or not columns:
        return False
    source = sources[0]
    rendered = cursor.execute("""
        SELECT pg_catalog.pg_get_viewdef(%s::oid) AS definition,
               pg_catalog.format('%%I.%%I', %s::text, %s::text) AS qualified
    """, (oid, source["schema"], source["name"])).fetchone()
    select = "SELECT " + ",\n    ".join(column["quoted"] for column in columns) + "\n   FROM "
    qualified = rendered["qualified"]
    definition = rendered["definition"].strip()
    only = definition == f"{select}ONLY {qualified};"
    if not only and definition != f"{select}{qualified};":
        return False
    if not _plain_heap(cursor, source["oid"], reject_children=not only):
        return False
    source_columns = cursor.execute(
        _PREVIEW_COLUMNS, (list(_PREVIEW_TYPES), source["oid"]),
    ).fetchall()
    stored = {column["name"] for column in source_columns if column["generated"] != "v"}
    return all(column["name"] in stored for column in columns)


@_stable_errors
def preview(
    connection, object_id, *, masked_columns: Sequence[str] | set[str] | frozenset[str],
    limit: int = DEFAULT_ROWS, sort_by: str | None = None, descending: bool = False,
    filters: Mapping[str, str] | None = None, mask_for=None,
):
    """Read bounded rows; filters match exact text representations (AND combined).

    The caller supplies the resolved, administrator-owned mask list even when
    empty. Rules apply to the selected object's exact column names, including
    copied or derived fields the administrator also needs to mask. Masked values
    are projected as SQL NULL and carry a separate mask marker. The cap indicator
    reports either clamping or an observed extra row. Unsorted previews have no
    guaranteed row order. Preview accepts local heap rows (ONLY) and direct stored
    column projections from eligible views.
    """
    return _preview(connection, object_id, masked_columns=masked_columns, mask_for=mask_for,
                    limit=limit, sort_by=sort_by, descending=descending, filters=filters)


@_stable_errors
def simple_preview(
    connection, object_id, *, offset: int, search: str,
    masked_columns: Sequence[str] | set[str] | frozenset[str],
    sort_by: str | None = None, descending: bool = False, mask_for=None,
):
    """Read one 20-row local heap page with literal, case-insensitive text search.

    The tuple ID orders unsorted rows and breaks sort ties for unchanged data.
    """
    if type(offset) is not int or not 0 <= offset <= _MAX_OFFSET:
        raise CatalogRequestError("invalid_request")
    if (type(search) is not str or len(search) > _MAX_SEARCH_LENGTH
            or search and not search.isprintable()):
        raise CatalogRequestError("invalid_request")
    return _preview(connection, object_id, masked_columns=masked_columns, mask_for=mask_for,
                    limit=DEFAULT_ROWS, sort_by=sort_by, descending=descending, filters=None,
                    offset=offset, search=search)


def _preview(connection, object_id, *, masked_columns, mask_for, limit, sort_by, descending,
             filters, offset=None, search=""):
    if type(limit) is not int or limit < 1:
        raise CatalogRequestError("invalid_limit")
    if not isinstance(masked_columns, (list, tuple, set, frozenset)) or any(
        type(name) is not str for name in masked_columns
    ):
        raise CatalogRequestError("invalid_mask")
    if (sort_by is not None and type(sort_by) is not str) or type(descending) is not bool:
        raise CatalogRequestError("invalid_sort")
    if filters is not None and (not isinstance(filters, Mapping) or any(
        type(key) is not str or type(value) is not str or "\x00" in value
        for key, value in filters.items()
    )):
        raise CatalogRequestError("invalid_filter")
    cap = min(limit, MAX_ROWS)
    masked = set(masked_columns)
    with _cursor(connection) as cursor:
        obj = _object(cursor, object_id)
        allowed_kinds = ("r", "v") if offset is None else ("r",)
        if obj.get("catalog_kind") not in allowed_kinds:
            raise CatalogRequestError("preview_unavailable")
        relation = sql.Identifier(obj["schema"], obj["name"])
        cursor.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS SHARE MODE").format(relation))
        if _object(cursor, object_id) != obj:
            raise CatalogRequestError("object_changed")
        if mask_for is not None:
            # Determine namespace-specific policy from the locked identity, not a prior request.
            masked.update(mask_for(obj))
        columns = cursor.execute(_PREVIEW_COLUMNS, (list(_PREVIEW_TYPES), obj["oid"])).fetchall()
        by_name = {column["name"]: column for column in columns}
        if masked.difference(by_name):
            raise CatalogRequestError("invalid_mask")
        if obj["kind"] == "view":
            if not _plain_view(cursor, obj["oid"], columns):
                raise CatalogRequestError("preview_unavailable")
        elif not _plain_heap(cursor, obj["oid"]):
            raise CatalogRequestError("preview_unavailable")

        projected = []
        for name, column in by_name.items():
            if name in masked:
                projected.append(sql.SQL("NULL::pg_catalog.text AS {}").format(sql.Identifier(name)))
            elif column["supported"] and column["generated"] != "v":
                projected.append(sql.Identifier(name))
            else:
                raise CatalogRequestError("preview_unavailable")

        if sort_by is not None:
            if sort_by not in by_name or sort_by in masked or by_name[sort_by]["type"] == "json":
                raise CatalogRequestError("invalid_sort")
        predicates, values = [], []
        for name, value in (filters or {}).items():
            if name not in by_name or name in masked:
                raise CatalogRequestError("invalid_filter")
            predicates.append(sql.SQL("{}::pg_catalog.text COLLATE pg_catalog.\"C\" = %s")
                              .format(sql.Identifier(name)))
            values.append(value)

        if search:
            matches = [
                sql.SQL('pg_catalog.strpos(pg_catalog.lower({}::pg_catalog.text) '
                        'COLLATE pg_catalog."C", pg_catalog.lower(%s)) > 0')
                .format(sql.Identifier(name))
                for name in by_name if name not in masked
            ]
            predicates.append(sql.SQL("({})").format(sql.SQL(" OR ").join(matches))
                              if matches else sql.SQL("FALSE"))
            values.extend([search] * len(matches))

        source = sql.SQL("ONLY {}").format(relation) if obj["kind"] == "table" else relation
        query = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(projected), source)
        if predicates:
            query += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(predicates)
        ordering = []
        if sort_by is not None:
            direction = sql.SQL("DESC") if descending else sql.SQL("ASC")
            ordering.append(sql.SQL("{} {}").format(sql.Identifier(sort_by), direction))
        if offset is not None:
            ordering.append(sql.SQL("ctid"))
        if ordering:
            query += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(ordering)
        query += sql.SQL(" LIMIT %s")
        values.append(cap + 1)
        if offset is not None:
            query += sql.SQL(" OFFSET %s")
            values.append(offset)
        rows = cursor.execute(query, values).fetchall()
        if _object(cursor, object_id) != obj:
            raise CatalogRequestError("object_changed")
    result = {"columns": list(by_name), "masked_columns": [name for name in by_name if name in masked],
              "rows": rows[:cap], "limit": cap, "has_more": len(rows) > cap,
              "limit_reached": limit > cap or len(rows) > cap}
    if offset is not None:
        result["offset"] = offset
    return result

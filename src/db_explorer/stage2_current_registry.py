"""Read the operator-owned current-head registry without granting writer access."""

import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .mart_catalog import _pg_unavailable
from .stage2_mart_catalog import (
    Stage2MartCatalog, _REGISTRY_KEYS, _SOURCE_RELATION, _discover, _published_mart,
)


_REGISTRY = "mart_registry"
_SCHEMA_NAME = re.compile(r"gold_src_[0-9a-f]{24}")
_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")
_COLUMNS = dict.fromkeys(("mart_name", "table_name", "time_column", "category_column", "metric_column",
                         "metric_unit", "source_ref"), "text") | {
    "current_version": "integer", "published_at": "timestamp with time zone",
}
_HEADS = sql.SQL("""
SELECT mart_name, table_name, time_column, category_column, metric_column, metric_unit,
       source_ref, current_version, published_at
FROM ONLY {}
WHERE current_version > 0 AND pg_catalog.isfinite(published_at) {}
ORDER BY mart_name COLLATE pg_catalog."C"
""")


def _trusted(cursor, schema, registry):
    # The schema owner controls the registry; a separate, schema-scoped writer may own serving tables.
    if (not _SCHEMA_NAME.fullmatch(schema) or not registry["schema_owned"]
            or registry["columns"] != _COLUMNS or registry["unreadable"]):
        return False
    return any(row["kind"] == "p" and row["columns"] == ["mart_name"]
               for row in cursor.execute(_REGISTRY_KEYS, (registry["oid"],)))


def _registered_marts(cursor, schema, mart_id):
    known = sql.SQL('AND mart_name COLLATE pg_catalog."C" = %s') if mart_id is not None else sql.SQL("")
    heads = cursor.execute(_HEADS.format(sql.Identifier(schema, _REGISTRY), known),
                           () if mart_id is None else (mart_id,)).fetchall()
    candidates = {row["mart_name"]: row for row in heads
                  if _IDENTIFIER.fullmatch(row["mart_name"]) and row["table_name"] == row["mart_name"]
                  and row["mart_name"] != _REGISTRY}
    if not candidates:
        return
    tables = _discover(cursor, list(candidates), schema=schema).get(schema, {})
    for name, head in candidates.items():
        time, category, metric = (head[k] for k in ("time_column", "category_column", "metric_column"))
        table = tables.get(name)
        columns = {} if table is None else table["columns"]
        if (table is None or table["unreadable"] or columns.get("version") != "integer"
                or columns.get(time) != "date" or columns.get(metric) != "numeric"
                or (category is not None and columns.get(category) != "text")
                or len(columns) != 4 or list(columns.values()).count("text") != 1):
            continue
        # The physical category key is present even when the registry hides that role.
        category_key = next(key for key, value in columns.items() if value == "text")
        if not any(row["kind"] == "p" and row["columns"] == ["version", time, category_key]
                   for row in cursor.execute(_REGISTRY_KEYS, (table["oid"],))):
            continue
        projection = {key: key for key in (time, category, metric) if key is not None}
        version = head["current_version"]
        published_at = head["published_at"]
        source = head["source_ref"]
        source = source if isinstance(source, str) and _SOURCE_RELATION.fullmatch(source) else None
        relation = (schema, name)
        roles = {"time": time, "category": category, "measures": [metric]}
        # Bind the opaque browser ID to the exact current head and its declared role map.
        marker = repr((published_at, roles, source))
        mart = _published_mart(relation, {"mart_name": name, "source_id": schema.removeprefix("gold_")},
                               version, {"ref": _REGISTRY, "checksum": marker}, source, published_at)
        yield mart, relation, version, projection, roles


class CurrentRegistryCatalog(Stage2MartCatalog):
    """Honor mart_registry when installed; retain older reads on unchanged installations."""

    def _read(self, detail=None, binding_id=None, mart_id=None):
        try:
            if self._connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                return {"status": "unavailable", "reason": "connection_failed"}
            with self._connection.transaction(), self._connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                cursor.execute("SET LOCAL search_path TO pg_catalog")
                active = False
                marts = []
                for schema, tables in _discover(cursor, [_REGISTRY]).items():
                    if not _trusted(cursor, schema, tables[_REGISTRY]):
                        continue
                    active = True
                    for mart, relation, version, columns, roles in _registered_marts(cursor, schema, mart_id):
                        if detail is None:
                            marts.append(mart)
                        elif mart["binding_id"] == binding_id:
                            return detail(cursor, relation, version, mart, columns, roles)
                if active:
                    if detail is not None:
                        return {"status": "missing"}
                    return {"status": "ok", "marts": marts, "stage2_unpublished": not marts}
            return super()._read(detail, binding_id, mart_id)
        except psycopg.Error as error:
            return _pg_unavailable(error)

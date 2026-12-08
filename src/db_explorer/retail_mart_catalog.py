"""Read the committed Online Retail II publication from its three serving views."""

import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from db_explorer.mart_catalog import _pg_unavailable, _preview_options, _preview_page
from db_explorer.pg_catalog import DEFAULT_ROWS


RETAIL_SERVING_SCHEMA = "gold_online_retail_ii"
_SOURCE = "online_retail_ii"
# In each view the first column is the unique, published model key.
_VIEWS = {
    "daily_sales": {
        "business_date": "date", "lines": "bigint", "cancel_lines": "bigint",
        "net_amount": "numeric", "cancel_amount": "numeric", "normal_orders": "bigint",
    },
    "order_tier": {
        "order_id": "text", "paid_at": "timestamp with time zone", "tier": "text",
        "valid_from": "timestamp with time zone", "valid_to": "timestamp with time zone",
        "invoice_data_origin": "text", "tier_data_origin": "text", "data_origin": "text",
    },
    "orders_by_tier": {"tier": "text", "order_count": "bigint", "data_origin": "text"},
}
_HEAD = """
SELECT h.version, h.receipt, p.generation, p.receipt = h.receipt AS receipts_match,
       NOT EXISTS (SELECT 1 FROM retail_gold_ctl.publication WHERE version > h.version) AS is_latest
FROM retail_gold_ctl.head AS h
LEFT JOIN retail_gold_ctl.publication AS p ON p.version = h.version
WHERE h.singleton
"""
_SERVING_COLUMNS = """
SELECT c.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = %s AND c.relname = ANY(%s) AND c.relkind = 'v'
ORDER BY c.relname COLLATE pg_catalog."C", a.attnum
"""
_BINDING_ID = re.compile(r"[0-9a-f]{64}")
_PUBLICATION_REF = re.compile(r"(airflow:[0-9a-f]{64}):publish:[0-9a-f]{64}")
_HEAD_MISMATCH = {"status": "unavailable", "reason": "publication_head_mismatch"}
_UNPUBLISHED = {"status": "missing", "reason": "unpublished"}


def _publication(head):
    if head is None or not head["is_latest"]:
        return _HEAD_MISMATCH
    version, receipt, generation = head["version"], head["receipt"], head["generation"]
    if version == 0 and receipt == {} and generation is None:
        return _UNPUBLISHED
    if version <= 0 or not head["receipts_match"] or not isinstance(receipt, dict):
        return _HEAD_MISMATCH
    reference = receipt.get("publication_ref")
    match = _PUBLICATION_REF.fullmatch(reference) if type(reference) is str else None
    if (type(receipt.get("version")) is not int or receipt["version"] != version
            or receipt.get("generation") != generation or match is None or match[1] != generation):
        return _HEAD_MISMATCH
    source, quality = receipt.get("input"), receipt.get("quality")
    if not isinstance(source, dict) or source.get("generation") != generation or not isinstance(quality, dict):
        return _HEAD_MISMATCH
    binding, binding_id = source.get("binding"), source.get("binding_id")
    if (not isinstance(binding, dict) or binding.get("source_id") != _SOURCE
            or type(binding_id) is not str or not _BINDING_ID.fullmatch(binding_id)
            or quality.get("passed") is not True):
        return _HEAD_MISMATCH
    return {"status": "ok", "binding_id": binding_id, "version": version, "generation": generation}


def _view(mart_id):
    return sql.Identifier(RETAIL_SERVING_SCHEMA, mart_id)


def _browser_integer(value):
    return value if value <= 2**53 - 1 else str(value)


def _mart(publication, mart_id):
    return {
        "binding_id": publication["binding_id"], "mart_id": mart_id, "source_id": _SOURCE,
        "source_table": None, "operation": None, "state": "published", "has_publication": True,
        "published_version": _browser_integer(publication["version"]),
        "published_generation": publication["generation"], "published_at": None,
        "published_quality_passed": True, "published_quality_ref": None,
    }


class RetailMartCatalog:
    """Use the admitted, idle PostgreSQL lease for a single publication snapshot."""

    def __init__(self, connection):
        self._connection = connection

    def list_marts(self):
        return self._read()

    def overview(self, binding_id, mart_id):
        return self._read((binding_id, mart_id))

    def simple_preview(self, binding_id, mart_id, *, masked_columns, offset, search,
                       sort_by=None, descending=False):
        if type(mart_id) is not str or mart_id not in _VIEWS:
            return {"status": "missing"}
        columns = tuple(_VIEWS[mart_id])
        masked, _ = _preview_options(columns, masked_columns, DEFAULT_ROWS, sort_by, descending,
                                     None, offset, search)
        visible = [name for name in columns if name not in masked]
        projections = [
            sql.SQL("NULL::pg_catalog.text AS {}").format(sql.Identifier(name))
            if name in masked else sql.Identifier(name) for name in columns
        ]
        query = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(projections), _view(mart_id))
        if search:
            matches = [
                sql.SQL('pg_catalog.strpos(pg_catalog.lower({}::pg_catalog.text COLLATE pg_catalog."C"), '
                        'pg_catalog.lower(%s)) > 0').format(sql.Identifier(name))
                for name in visible
            ]
            query += sql.SQL(" WHERE ") + (sql.SQL(" OR ").join(matches) if matches else sql.SQL("FALSE"))
        order = []
        if sort_by is not None:
            order.append(sql.SQL("{} {}").format(sql.Identifier(sort_by), sql.SQL("DESC" if descending else "ASC")))
        # With a masked key, only visible values may influence the order.
        tie_breakers = visible if columns[0] in masked else columns[:1]
        order.extend(sql.Identifier(name) for name in tie_breakers if name != sort_by)
        if order:
            query += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(order)
        query += sql.SQL(" LIMIT %s OFFSET %s")
        search_values = [search] * len(visible) if search else []

        def preview(cursor, publication):
            rows = cursor.execute(query, (*search_values, DEFAULT_ROWS + 1, offset)).fetchall()
            return {
                **_preview_page(columns, masked, rows, DEFAULT_ROWS, DEFAULT_ROWS),
                "offset": offset, "estimated_rows": None,
                "publication": {"generation": publication["generation"], "published_at": None,
                                "quality_passed": True, "quality_ref": None},
            }

        return self._read((binding_id, mart_id), preview=preview)

    def _read(self, selection=None, *, preview=None):
        listing = selection is None
        if not listing:
            binding_id, mart_id = selection
            if (type(mart_id) is not str or mart_id not in _VIEWS
                    or type(binding_id) is not str or not _BINDING_ID.fullmatch(binding_id)):
                return {"status": "missing"}
        try:
            with self._connection.transaction(), self._connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                publication = _publication(cursor.execute(_HEAD).fetchone())
                if publication["status"] != "ok":
                    return {**publication, "marts": []} if listing else publication
                if not listing and binding_id != publication["binding_id"]:
                    return {"status": "missing"}
                names = list(_VIEWS) if listing else [mart_id]
                columns = cursor.execute(_SERVING_COLUMNS, (RETAIL_SERVING_SCHEMA, names)).fetchall()
                expected = [(name, column, data_type) for name in sorted(names)
                            for column, data_type in _VIEWS[name].items()]
                if [(row["relname"], row["attname"], row["data_type"]) for row in columns] != expected:
                    return {"status": "unavailable", "reason": "serving_structure_mismatch"}
                if listing:
                    return {"status": "ok", "marts": [_mart(publication, name) for name in names]}
                if preview is not None:
                    return preview(cursor, publication)
                row = cursor.execute(sql.SQL("SELECT pg_catalog.count(*) AS row_count FROM {}").format(
                    _view(mart_id))).fetchone()
                fields = dict.fromkeys(("description", "grain", "measures", "dimensions"))
                return {
                    "status": "ok", "mart": _mart(publication, mart_id), **fields,
                    "row_count": {"status": "ok", "value": _browser_integer(row["row_count"])},
                    "missing_fields": (*fields, "source_table", "published_at"),
                }
        except psycopg.Error as error:
            return _pg_unavailable(error)

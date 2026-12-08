"""Read the installed Country Daily Sales publication from an admitted lease."""

from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
import json
import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .mart_build_sql import _artifact_text
from .mart_catalog import _pg_unavailable, _preview_options, _preview_page
from .pg_catalog import DEFAULT_ROWS, MAX_ROWS
from .retail_mart_catalog import _browser_integer


COUNTRY_MART_ID = "country_daily_sales"
COUNTRY_SERVING_RELATION = ("gold_retail_slack", COUNTRY_MART_ID)
_SERVING_TYPES = {
    "business_date": "date", "country": "text", "lines": "bigint", "cancel_lines": "bigint",
    "net_amount": "numeric", "cancel_amount": "numeric", "normal_orders": "bigint",
    "sales_excluding_cancellations": "numeric",
}
_PREVIEW_KEY = ("business_date", "country")
_GOLD = ".".join(COUNTRY_SERVING_RELATION)
_RAW = "retail.order_items"
_BRONZE = "bronze.online_retail_ii_snapshot"
_SILVER = "retail_gold_work.silver"
_ENTITY = "bronze.online_retail_ii_customer_changes"
_ITEM = "bronze.retail_order_items_events"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_HEAD = """
SELECT h.version, p.ref, p.checksum, EXISTS (
    SELECT FROM pg_catalog.pg_class AS c
    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = 'gold_retail_slack' AND c.relname = 'country_daily_sales' AND c.relkind = 'v'
) AS serving_view
FROM gold_retail_slack.country_daily_head AS h
LEFT JOIN gold_retail_slack.country_daily_publication AS p ON p.version = h.version
WHERE h.singleton
"""
_COUNT = "SELECT pg_catalog.count(*) AS row_count FROM gold_retail_slack.country_daily_sales"
_SERVING_COLUMNS = """
SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = %s AND c.relname = %s AND c.relkind = 'v'
ORDER BY a.attnum
"""
_PIN_MATCH = """
SELECT pg_catalog.jsonb_typeof(source_binding) AS binding_type,
       NULLIF(source_binding -> 'silver_pin', 'null'::pg_catalog.jsonb) = %s AS matches
FROM gold_retail_slack.country_daily_publication WHERE version = %s
"""
_SQL_DIGEST = """
SELECT pg_catalog.jsonb_typeof(source_binding) AS binding_type,
       source_binding -> 'execution_sql_sha256' AS digest
FROM gold_retail_slack.country_daily_publication WHERE version = %s
"""
_BINDING_TYPES = (None, "null", "object")


@dataclass(frozen=True, kw_only=True)
class CountryInstallationReceipt:
    """Server-supplied receipt from the service's committed registration guard.

    The optional comparison is the independently verified raw/Silver comparison
    document for this registration. This adapter verifies its cut against the
    live Silver pin. The installer is responsible for provenance of the receipt
    and comparison before supplying either to the catalog.
    """

    version: int
    ref: str
    checksum: str
    registration_id: str = COUNTRY_MART_ID
    status: str = "published"
    comparison: dict | None = None


def _digest(value):
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _positive_int(value):
    return type(value) is int and value > 0


def _registered_tuple(receipt):
    if (type(receipt) is CountryInstallationReceipt and receipt.registration_id == COUNTRY_MART_ID
            and receipt.status == "published" and _positive_int(receipt.version)
            and type(receipt.ref) is str and receipt.ref and "\0" not in receipt.ref
            and _digest(receipt.checksum)):
        return receipt.version, receipt.ref, receipt.checksum
    return None


def _lineage_projection(comparison):
    pin = comparison["silver"]
    bronze = pin["bronze"]
    lanes = bronze["iceberg"]
    item_snapshot = bronze["item"]["snapshot"]
    relation_oid = pin["relation_oid"]
    if (comparison["status"] != "matched_operating_raw_oracle_to_pinned_operating_silver"
            or type(comparison["row_fingerprints_match_certified_cut"]) is not list
            or "order_items" not in comparison["row_fingerprints_match_certified_cut"]
            or comparison["raw"]["pin"]["relation"] != _RAW or pin["relation"] != _SILVER
            or any(lanes[key]["table"] != table for key, table in (
                ("baseline", _BRONZE), ("entity", _ENTITY), ("item", _ITEM)))
            or not _positive_int(bronze["baseline_id"])
            or (item_snapshot is not None and not _positive_int(item_snapshot))
            or not _positive_int(pin["upstream_version"])
            or type(relation_oid) is not str or not re.fullmatch(r"[1-9][0-9]{0,9}", relation_oid)
            or type(pin["generation"]) is not str or not re.fullmatch(r"airflow:[0-9a-f]{64}", pin["generation"])
            or not all(_digest(pin[key]) for key in ("binding_id", "boundary", "pin_sha256"))):
        raise ValueError("Unverified Country comparison")

    stages = (("source_table", _RAW), ("bronze", _BRONZE), ("silver", _SILVER), ("mart", _GOLD))
    return {
        "status": "ok", "missing": [],
        "nodes": [{"kind": kind, "name": name} for kind, name in stages],
        "edges": [{"kind": "lineage", "from": start, "to": end}
                  for (_, start), (_, end) in zip(stages, stages[1:])],
        "silver_pin": {
            "relation": _SILVER, "relation_oid": relation_oid, "partition": "order_items",
            "upstream_version": _browser_integer(pin["upstream_version"]),
            "generation": pin["generation"], "binding_id": pin["binding_id"],
            "boundary": pin["boundary"], "pin_sha256": pin["pin_sha256"],
            "bronze": {
                "baseline": {"table": _BRONZE, "snapshot_id": str(bronze["baseline_id"])},
                "entity_capture": {"table": _ENTITY},
                "item_lane": {"table": _ITEM, "snapshot_id": None if item_snapshot is None else str(item_snapshot)},
            },
        },
    }


def _preview_query(masked, sort_by, descending, filters, search):
    columns = {name: sql.Identifier(name) for name in _SERVING_TYPES}
    visible = {name: column for name, column in columns.items() if name not in masked}
    projections = [
        sql.SQL("NULL::pg_catalog.text AS {}").format(column) if name in masked else column
        for name, column in columns.items()
    ]
    query = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(projections), sql.Identifier(*COUNTRY_SERVING_RELATION))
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
        query += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(predicates)

    if "country" in visible:
        visible["country"] = sql.SQL('{} COLLATE pg_catalog."C"').format(visible["country"])
    order = []
    if sort_by is not None:
        order.append(sql.SQL("{} {}").format(visible[sort_by], sql.SQL("DESC" if descending else "ASC")))
    # With either key column masked, rank only by visible values. Tied rows then look identical.
    tie_breakers = visible if masked.intersection(_PREVIEW_KEY) else _PREVIEW_KEY
    order.extend(visible[name] for name in tie_breakers if name != sort_by)
    if order:
        query += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(order)
    return query + sql.SQL(" LIMIT %s OFFSET %s"), values


class CountryMartCatalog:
    """Expose list, count, preview, lineage and inert SQL for one installed publication."""

    def __init__(self, connection, *, receipt: CountryInstallationReceipt | None, sql_bytes: bytes | None = None):
        self._connection = connection
        self._registered = _registered_tuple(receipt)
        self._comparison = deepcopy(receipt.comparison) if self._registered is not None else None
        self._sql_bytes = sql_bytes
        self._binding_id = None
        if self._registered is not None:
            identity = json.dumps((*COUNTRY_SERVING_RELATION, *self._registered), separators=(",", ":"))
            self._binding_id = sha256(identity.encode("ascii")).hexdigest()

    def list_marts(self):
        result = self._read()
        return {"status": "ok", "marts": [result["mart"]]} if result["status"] == "ok" else {**result, "marts": []}

    def overview(self, binding_id, mart_id):
        return self._detail(binding_id, mart_id, self._overview)

    def lineage(self, binding_id, mart_id):
        return self._detail(binding_id, mart_id, self._lineage)

    def build_sql(self, binding_id, mart_id):
        return self._detail(binding_id, mart_id, self._build_sql)

    def preview(self, binding_id, mart_id, *, masked_columns, limit=DEFAULT_ROWS, sort_by=None,
                descending=False, filters=None, offset=0, search=""):
        """Read published rows. Filters match exact PostgreSQL text values."""
        return self._preview(binding_id, mart_id, masked_columns, limit, sort_by, descending,
                             filters, offset, search, simple=False)

    def simple_preview(self, binding_id, mart_id, *, masked_columns, offset, search,
                       sort_by=None, descending=False):
        return self._preview(binding_id, mart_id, masked_columns, DEFAULT_ROWS, sort_by, descending,
                             None, offset, search, simple=True)

    def _preview(self, binding_id, mart_id, masked_columns, limit, sort_by, descending,
                 filters, offset, search, *, simple):
        masked, filters = _preview_options(
            _SERVING_TYPES, masked_columns, limit, sort_by, descending, filters, offset, search,
        )
        query, values = _preview_query(masked, sort_by, descending, filters, search)
        cap = min(limit, MAX_ROWS)

        def read(cursor, mart):
            columns = cursor.execute(_SERVING_COLUMNS, COUNTRY_SERVING_RELATION).fetchall()
            if [(column["attname"], column["data_type"]) for column in columns] != list(_SERVING_TYPES.items()):
                return {"status": "unavailable", "reason": "serving_structure_mismatch"}
            # The admitted lease sets statement_timeout for both validation and the row query.
            rows = cursor.execute(query, (*values, cap + 1, offset)).fetchall()
            page = _preview_page(_SERVING_TYPES, masked, rows, limit, cap)
            if simple:
                page.update(offset=offset, estimated_rows=None, publication={
                    "generation": mart["published_generation"], "published_at": mart["published_at"],
                    "quality_passed": mart["published_quality_passed"], "quality_ref": mart["published_quality_ref"],
                })
            return page

        return self._detail(binding_id, mart_id, read)

    def _detail(self, binding_id, mart_id, read):
        if type(mart_id) is not str or mart_id != COUNTRY_MART_ID or type(binding_id) is not str:
            return {"status": "missing"}
        if self._binding_id is not None and binding_id != self._binding_id:
            return {"status": "missing"}
        return self._read(read)

    def _read(self, detail=None):
        if self._registered is None:
            return {"status": "unavailable", "reason": "registration_unavailable"}
        try:
            if self._connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                return {"status": "unavailable", "reason": "connection_failed"}
            with self._connection.transaction(), self._connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                head = cursor.execute(_HEAD).fetchone()
                if head is not None and head["version"] is None:
                    return {"status": "missing", "reason": "unpublished"}
                if head is None or (head["version"], head["ref"], head["checksum"]) != self._registered:
                    return {"status": "unavailable", "reason": "publication_head_mismatch"}
                if not head["serving_view"]:
                    return {"status": "unavailable", "reason": "serving_structure_mismatch"}
                mart = {
                    "binding_id": self._binding_id, "mart_id": COUNTRY_MART_ID, "source_id": "online_retail_ii",
                    "source_table": None, "operation": "aggregate", "state": "published", "has_publication": True,
                    "published_version": _browser_integer(head["version"]), "published_generation": None,
                    "published_at": None, "published_quality_passed": None, "published_quality_ref": None,
                }
                return {"status": "ok", "mart": mart} if detail is None else detail(cursor, mart)
        except psycopg.Error as error:
            return _pg_unavailable(error)

    @staticmethod
    def _overview(cursor, mart):
        count = cursor.execute(_COUNT).fetchone()["row_count"]
        fields = dict.fromkeys(("description", "grain", "measures", "dimensions"))
        return {
            "status": "ok", "mart": mart, **fields,
            "row_count": {"status": "ok", "value": _browser_integer(count)},
            "missing_fields": (*fields, "source_table", "published_at"),
        }

    def _lineage(self, cursor, _mart):
        empty = {"nodes": [], "edges": [], "missing": ["bronze_lineage_missing", "silver_lineage_missing"]}
        absent = {**empty, "status": "missing", "reason": "lineage_evidence_missing"}
        if self._comparison is None:
            return absent
        try:
            result = _lineage_projection(self._comparison)
            pin = self._comparison["silver"]
            live = cursor.execute(_PIN_MATCH, (Jsonb(pin), self._registered[0])).fetchone()
        except (KeyError, TypeError, ValueError):
            return {**empty, "status": "unavailable", "reason": "lineage_evidence_invalid"}
        if live["binding_type"] not in _BINDING_TYPES:
            return {**empty, "status": "unavailable", "reason": "lineage_evidence_invalid"}
        if live["matches"] is None:
            return absent
        if not live["matches"]:
            return {**empty, "status": "unavailable", "reason": "lineage_pin_mismatch"}
        return result

    def _build_sql(self, cursor, mart):
        absent = {"status": "missing", "reason": "execution_receipt_missing"}
        if self._sql_bytes is None:
            return absent
        live = cursor.execute(_SQL_DIGEST, (self._registered[0],)).fetchone()
        if live["binding_type"] not in _BINDING_TYPES:
            return {"status": "unavailable", "reason": "invalid_execution_evidence"}
        live_digest = live["digest"]
        if live_digest is None:
            return absent
        try:
            sql_text = _artifact_text(self._sql_bytes)
        except ValueError:
            return {"status": "unavailable", "reason": "invalid_execution_evidence"}
        if not _digest(live_digest) or sha256(self._sql_bytes).hexdigest() != live_digest:
            return {"status": "unavailable", "reason": "execution_receipt_mismatch"}
        return {
            "status": "ok", "kind": "operator", "dialect": "postgresql", "refresh_mode": "full",
            "published_version": mart["published_version"], "published_generation": mart["published_generation"],
            "full": {"status": "ok", "sql": sql_text, "sql_sha256": live_digest,
                     "summary": {key: [] for key in ("sources", "joins", "conditions", "group_by", "measures")}},
            "incremental": None, "cross_validation": None,
        }

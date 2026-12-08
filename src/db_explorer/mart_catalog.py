"""Read mart metadata through an exclusively borrowed, admitted database handle."""

from collections.abc import Mapping
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
from time import monotonic

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .clickhouse import ClickHouseClient, ClickHouseConnectionError, _QueryTimeout
from .custom_mart_sql_evidence import CustomMartPublication, custom_mart_build_sql
from .mart_build_sql import BuildSqlArtifacts, PublicationHead, b5_incremental_build_sql
from .pg_catalog import DEFAULT_ROWS, MAX_ROWS, CatalogRequestError
from .postgres import _failure_reason
from generalization.b5_build_sql_evidence import read_published_build_sql


# Refresh runs belong to a binding, and the current schema has no run-to-mart
# key except for the published head. Only attribute an unlinked run when the
# binding has exactly one registered mart.
_REGISTRY = """
SELECT m.binding_id, m.mart_id, m.operation, m.adapter_revision,
       s.source_id, s.source_table, s.state AS source_state,
       s.source_config_sha256, s.model_config_sha256,
       m.published_generation, m.published_version, p.published_at,
       p.quality_passed AS published_quality_passed, p.quality_ref AS published_quality_ref,
       scope.mart_count = 1 AS exclusive_history,
       CASE WHEN scope.mart_count = 1 THEN recent.candidate_ref IS NOT NULL END AS has_candidate,
       recent.quality_passed AS latest_quality_passed
FROM ctl.mart_registry AS m
JOIN ctl.source_registry AS s USING (binding_id)
LEFT JOIN ctl.refresh_run AS p
  ON (m.binding_id, m.published_generation, m.published_version) =
     (p.binding_id, p.generation, p.candidate_ref)
 AND p.publish_ref IS NOT NULL AND p.published_at IS NOT NULL
CROSS JOIN LATERAL (
    SELECT count(*) AS mart_count FROM ctl.mart_registry AS sibling
    WHERE sibling.binding_id = m.binding_id
) AS scope
LEFT JOIN LATERAL (
    SELECT r.candidate_ref, r.quality_passed
    FROM ctl.refresh_run AS r
    JOIN ctl.capture_run AS c USING (binding_id, generation)
    WHERE r.binding_id = m.binding_id AND scope.mart_count = 1
    ORDER BY c.committed_at DESC, r.generation DESC LIMIT 1
) AS recent ON true
"""
_HISTORY = """
WITH selected AS (
    SELECT m.binding_id, m.published_generation, m.published_version, NOT EXISTS (
        SELECT 1 FROM ctl.mart_registry AS sibling
        WHERE sibling.binding_id = m.binding_id AND sibling.mart_id <> m.mart_id
    ) AS exclusive_history
    FROM ctl.mart_registry AS m WHERE m.binding_id = %s AND m.mart_id = %s
)
SELECT m.exclusive_history, recent.*
FROM selected AS m
LEFT JOIN LATERAL (
    SELECT r.generation, c.bronze_ref, c.committed_at AS capture_committed_at,
           r.silver_run, r.silver_ref, r.affected_days, r.pending_keys,
           r.candidate_ref, r.quality_ref, r.quality_passed, r.publish_ref, r.published_at
    FROM ctl.refresh_run AS r
    JOIN ctl.capture_run AS c USING (binding_id, generation)
    WHERE r.binding_id = m.binding_id
      AND (m.exclusive_history OR (m.published_generation, m.published_version) =
                                 (r.generation, r.candidate_ref))
    ORDER BY c.committed_at DESC, r.generation DESC LIMIT %s
) AS recent ON true
ORDER BY recent.capture_committed_at DESC, recent.generation DESC
"""
_B5_MART = ("rees46", "b2.app_events", "daily_event_totals",
            "v21.6/b5-backend-80afe22588e0-runtime-1")
# Projection of the exact model pinned by b5_batch_runtime.CONFIG_SHA256.
# The serving columns are written by StageTransaction.publish.
_B5_MODEL_SHA256 = "1e57c114aaba878adee523ea73e0ed4d0d23043767f017a2cf59a3d625914a93"
B5_SERVING_RELATION = ("b5_fixture", "gold")
_B5_COLUMNS = {"event_day": ("date", "time"), "event_count": ("bigint", "measure"),
               "amount_minor_sum": ("bigint", "measure")}
_B5_HEAD = "SELECT 1 FROM ONLY b5_fixture.refresh_head WHERE singleton = 1 AND version = %s"
_B5_STRUCTURE = """
SELECT a.attname AS name, pg_catalog.format_type(a.atttypid, a.atttypmod) AS type,
       NOT a.attnotnull AS nullable, pg_catalog.col_description(c.oid, a.attnum) AS description,
       CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END AS estimated_rows,
       t.typnamespace = 'pg_catalog'::pg_catalog.regnamespace AND a.attgenerated = ''
           AND c.relkind = 'r' AND am.amname = 'heap' AND NOT c.relrowsecurity
           AND NOT c.relispartition AS supported
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_am AS am ON am.oid = c.relam
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum LIMIT 4
"""
_RECEIPTS = """
SELECT ref, body FROM b5_fixture.refresh_stage
WHERE stage IN ('check_quality', 'refresh_silver') AND ref = ANY(%s)
"""
_CUSTOM_PUBLICATION = """
SELECT r.generation, r.candidate_ref, r.quality_ref, r.publish_ref,
       q.body AS quality_body, p.body AS publish_body
FROM ctl.mart_registry AS m
JOIN ctl.refresh_run AS r ON (m.binding_id, m.published_generation, m.published_version)
    = (r.binding_id, r.generation, r.candidate_ref)
JOIN ctl.source_registry AS s ON s.binding_id = m.binding_id
JOIN b5_fixture.refresh_stage AS q ON q.ref = r.quality_ref AND q.stage = 'check_quality'
JOIN b5_fixture.refresh_stage AS p ON p.ref = r.publish_ref AND p.stage = 'publish'
WHERE m.binding_id = %s AND m.mart_id = %s AND m.published_generation = %s
  AND m.published_version = %s AND m.operation = 'custom' AND m.adapter_revision = %s
  AND s.source_config_sha256 = %s AND r.quality_passed IS TRUE AND r.published_at IS NOT NULL
  AND octet_length(q.body) <= 65536 AND octet_length(p.body) <= 4194304
"""
_REFRESH_MISSING = ("started_at", "ended_at", "processed_rows", "lag")
_OVERVIEW_MISSING = ("description", "grain", "measures", "dimensions")
_HEX_DIGEST = re.compile(r"[0-9a-f]{64}")
_MAX_PREVIEW_OFFSET = 2**53 - 1
_MAX_PREVIEW_SEARCH = 256


def _pg(connection, statement, params=()):
    try:
        with connection.transaction(), connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(statement, params)
            return {"status": "ok", "rows": cursor.fetchall()}
    except psycopg.Error as error:
        return _pg_unavailable(error)


def _pg_unavailable(error):
    reason = _failure_reason(error, opening=False)
    if error.sqlstate in {"42P01", "42703", "3F000"}:
        reason = "schema_unavailable"
    return {"status": "unavailable", "reason": reason}


def _mart_key(binding_id, mart_id):
    if any(type(value) is not str or not value or "\x00" in value for value in (binding_id, mart_id)):
        raise ValueError("Invalid mart key.")
    return binding_id, mart_id


def _read_mart(connection, binding_id, mart_id):
    data = _pg(connection, _REGISTRY + "WHERE m.binding_id = %s AND m.mart_id = %s",
               _mart_key(binding_id, mart_id))
    if data["status"] != "ok":
        return data
    return {"status": "ok", "mart": _mart(data["rows"][0])} if data["rows"] else {"status": "missing"}


def _mart(row):
    mart = dict(row)
    if mart["latest_quality_passed"] is False:
        state = "failed_candidate"
    elif mart["published_version"] is not None:
        state = "published"
    elif mart["has_candidate"]:
        state = "candidate"
    else:
        state = "unknown"
    mart.update(state=state, has_publication=mart["published_version"] is not None)
    return mart


def _is_b5(mart):
    identity = tuple(mart[key] for key in ("source_id", "source_table", "mart_id", "adapter_revision"))
    return identity == _B5_MART and mart["operation"] == "aggregate"


def _has_b5_model(mart):
    return _is_b5(mart) and mart["model_config_sha256"] == _B5_MODEL_SHA256


def _serving_read(connection, mart, query=None, params=()):
    if not mart["has_publication"]:
        return {"status": "missing", "reason": "unpublished"}
    if not _has_b5_model(mart):
        return {"status": "unavailable", "reason": "serving_relation_unregistered"}
    try:
        with connection.transaction(), connection.cursor(row_factory=dict_row) as cursor:
            # Pin the head, relation metadata, and rows to one publication snapshot.
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cursor.execute("LOCK TABLE ONLY b5_fixture.gold IN ACCESS SHARE MODE")
            columns = cursor.execute(_B5_STRUCTURE, B5_SERVING_RELATION).fetchall()
            if [(col["name"], col["type"]) for col in columns] != [
                (name, kind) for name, (kind, _) in _B5_COLUMNS.items()
            ] or not all(col["supported"] for col in columns):
                return {"status": "unavailable", "reason": "serving_structure_mismatch"}
            if cursor.execute(_B5_HEAD, (mart["published_version"],)).fetchone() is None:
                return {"status": "unavailable", "reason": "publication_head_mismatch"}
            if query is None:
                return {"status": "ok", "columns": columns}
            return {"status": "ok", "rows": cursor.execute(query, params).fetchall(),
                    "estimated_rows": columns[0].get("estimated_rows")}
    except psycopg.Error as error:
        return _pg_unavailable(error)


def _preview_mask(masked_columns, columns):
    if not isinstance(masked_columns, (tuple, list, set, frozenset)) or any(
        type(name) is not str or name not in columns for name in masked_columns
    ):
        raise CatalogRequestError("invalid_mask")
    return set(masked_columns)


def _preview_options(columns, masked_columns, limit, sort_by, descending, filters, offset, search):
    if type(limit) is not int or limit < 1:
        raise CatalogRequestError("invalid_limit")
    if type(offset) is not int or not 0 <= offset <= _MAX_PREVIEW_OFFSET:
        raise CatalogRequestError("invalid_request")
    if type(search) is not str or len(search) > _MAX_PREVIEW_SEARCH or search and not search.isprintable():
        raise CatalogRequestError("invalid_request")
    masked = _preview_mask(masked_columns, columns)
    visible = set(columns) - masked
    if type(descending) is not bool or (sort_by is not None and (
        type(sort_by) is not str or sort_by not in visible
    )):
        raise CatalogRequestError("invalid_sort")
    if filters is not None and not isinstance(filters, Mapping):
        raise CatalogRequestError("invalid_filter")
    filters = dict(filters) if filters is not None else {}
    if any(
        type(name) is not str or name not in visible or type(value) is not str
        or re.search(r"[\x00\ud800-\udfff]", value)
        for name, value in filters.items()
    ):
        raise CatalogRequestError("invalid_filter")
    return masked, filters


def _batch_preview_query(masked, sort_by, descending, filters, offset, search):
    columns = [sql.SQL("NULL::pg_catalog.text AS {}").format(sql.Identifier(name))
               if name in masked else sql.Identifier(name) for name in _B5_COLUMNS]
    query = sql.SQL("SELECT {} FROM ONLY b5_fixture.gold").format(sql.SQL(", ").join(columns))
    predicates = [sql.SQL('({}::pg_catalog.text COLLATE pg_catalog."C") = %s').format(
        sql.Identifier(name)
    ) for name in filters]
    values = list(filters.values())
    if search:
        matches = [
            sql.SQL('pg_catalog.strpos(pg_catalog.lower({}::pg_catalog.text) COLLATE pg_catalog."C", '
                    'pg_catalog.lower(%s)) > 0').format(sql.Identifier(name))
            for name in _B5_COLUMNS if name not in masked
        ]
        predicates.append(sql.SQL("({})").format(sql.SQL(" OR ").join(matches))
                          if matches else sql.SQL("FALSE"))
        values.extend([search] * len(matches))
    if predicates:
        query += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(predicates)
    order = []
    if sort_by is not None:
        order.append(sql.SQL("{} {}").format(
            sql.Identifier(sort_by), sql.SQL("DESC" if descending else "ASC")
        ))
    if offset is not None and sort_by != "event_day":
        # The pinned mart has one row per day. Never order by a masked value.
        order.append(sql.SQL("ctid") if "event_day" in masked else sql.Identifier("event_day"))
    if order:
        query += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(order)
    return query + sql.SQL(" LIMIT %s"), values


def _preview_page(columns, masked, rows, limit, cap):
    has_more = len(rows) > cap
    return {"status": "ok", "columns": list(columns),
            "masked_columns": [name for name in columns if name in masked],
            "rows": rows[:cap], "limit": cap, "has_more": has_more,
            "limit_reached": limit > cap or has_more}


def _unique_mapping(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate setting key.")
    return result


def _invalid_constant(_):
    raise ValueError("Invalid JSON number.")


def _json_load(data):
    return json.loads(data, object_pairs_hook=_unique_mapping, parse_constant=_invalid_constant)


def _config(raw, digest):
    if raw is None:
        return {"status": "unavailable", "reason": "config_missing"}, None
    if type(raw) is not bytes or sha256(raw).hexdigest() != digest:
        return {"status": "unavailable", "reason": "config_digest_mismatch"}, None
    try:
        document = _json_load(raw)
    except json.JSONDecodeError:
        try:
            from generalization.cli import _load
            from yaml import YAMLError
        except ImportError:
            return {"status": "unavailable", "reason": "config_parser_unavailable"}, None
        try:
            document = _load(raw)
        except (YAMLError, ValueError, RecursionError):
            document = None
    except (ValueError, RecursionError):
        document = None
    if type(document) is not dict:
        return {"status": "unavailable", "reason": "invalid_config"}, None
    return None, document


def _definition(mart, source_config, model_config, approved_sql):
    error, config = _config(source_config, mart["source_config_sha256"])
    if error:
        return error
    if config.get("source_id") != mart["source_id"]:
        return {"status": "unavailable", "reason": "config_source_mismatch"}

    origin = "source_config"
    entries = config.get("marts", [])
    if type(entries) is not list or any(type(entry) is not dict for entry in entries):
        return {"status": "unavailable", "reason": "invalid_config"}
    matches = [entry for entry in entries if entry.get("name") == mart["mart_id"]]
    if not matches and _is_b5(mart):
        error, config = _config(model_config, mart["model_config_sha256"])
        if error:
            return error
        origin = "model_config"
        entries = config.get("marts", [])
        if type(entries) is not list or any(type(entry) is not dict for entry in entries):
            return {"status": "unavailable", "reason": "invalid_config"}
        matches = [entry for entry in entries if entry.get("name") == mart["mart_id"]]
    if "definitions" in config and type(config["definitions"]) is not dict:
        return {"status": "unavailable", "reason": "invalid_config"}
    if not matches:
        return {"status": "missing", "reason": "mart_definition_missing"}
    if len(matches) != 1 or matches[0].get("op") != mart["operation"]:
        return {"status": "unavailable", "reason": "definition_binding_mismatch"}

    definition = matches[0]
    result = {"status": "ok", "origin": origin, "definition": definition,
              "definitions": config.get("definitions"),
              "kind": "approved_sql" if mart["operation"] == "custom" else "operator"}
    missing = ["request_text", "confirmation_number"]
    if "definitions" not in config:
        missing.append("definitions")
    if mart["operation"] == "custom":
        digest = definition.get("sql_sha256")
        if type(digest) is not str or not _HEX_DIGEST.fullmatch(digest) or any(
            type(definition.get(key)) is not str or not definition[key].strip()
            for key in ("approved_by", "approved_at")
        ):
            return {"status": "unavailable", "reason": "approval_metadata_missing"}
        if approved_sql is None:
            return {"status": "unavailable", "reason": "approved_sql_missing"}
        if type(approved_sql) is not bytes or sha256(approved_sql).hexdigest() != digest:
            return {"status": "unavailable", "reason": "approved_sql_digest_mismatch"}
        try:
            result["sql"] = approved_sql.decode("utf-8")
        except UnicodeDecodeError:
            return {"status": "unavailable", "reason": "approved_sql_encoding"}
        result["sql_sha256"] = digest
    else:
        missing.extend(key for key in ("approved_by", "approved_at") if key not in definition)
    result["missing_fields"] = tuple(missing)
    return result


def _verified_receipt(body, ref, generation, stage, parent):
    if type(body) is not str or sha256(body.encode("utf-8")).hexdigest() != ref:
        raise ValueError("Receipt digest mismatch.")
    receipt = _json_load(body)
    context = receipt["context"]
    canonical = json.dumps(context, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if (sha256(canonical.encode("utf-8")).hexdigest() != generation
            or receipt["stage"] != stage or receipt["parent"] != parent
            or type(context) is not dict or type(receipt["payload"]) is not dict):
        raise ValueError("Receipt binding mismatch.")
    return receipt


def _quality(row, receipts):
    passed, ref = row["quality_passed"], row["quality_ref"]
    result = {"passed": passed, "individual_checks": None, "missing_fields": ("individual_checks",)}
    if ref is None:
        return {**result, "status": "missing"}
    if receipts["status"] != "ok":
        return {**result, "status": "unavailable", "reason": receipts["reason"]}
    body = receipts["bodies"].get(ref)
    if body is None:
        return {**result, "status": "unavailable", "reason": "quality_receipt_missing"}
    try:
        receipt = _verified_receipt(body, ref, row["generation"], "check_quality", row["candidate_ref"])
        payload = receipt["payload"]
        if (row["candidate_ref"] is not None and payload["candidate_ref"] == row["candidate_ref"]
                and type(passed) is bool and payload["passed"] is passed):
            reason = payload.get("reason")
            if type(reason) is str and reason:
                return {**result, "status": "ok", "recorded_reason": reason}
            if passed:
                return {**result, "status": "ok"}
            return {**result, "status": "ok", "missing_fields": ("individual_checks", "failure_reason")}
    except (ValueError, TypeError, KeyError, RecursionError):
        pass
    return {**result, "status": "unavailable", "reason": "quality_receipt_integrity"}


def _data_interval(row, receipts, bronze_ref):
    # The receipt context records the scheduler's data interval.
    if receipts["status"] != "ok":
        return {"status": "unavailable", "reason": receipts["reason"]}
    ref = row["silver_ref"]
    body = receipts["bodies"].get(ref)
    if body is None:
        return {"status": "unavailable", "reason": "silver_receipt_missing"}
    try:
        receipt = _verified_receipt(body, ref, row["generation"], "refresh_silver", bronze_ref)
        if receipt["payload"]["silver_run"] != row["silver_run"]:
            raise ValueError("Silver run mismatch.")
        context = receipt["context"]
        start, end = context["start"], context["end"]
        if start is None and end is None:
            return {"status": "missing", "reason": "data_interval_not_recorded"}
        bounds = datetime.fromisoformat(start), datetime.fromisoformat(end)
        if all(bound.utcoffset() == timedelta(0) for bound in bounds) and bounds[0] <= bounds[1]:
            return {"status": "ok", "start": start, "end": end}
    except (ValueError, TypeError, KeyError, RecursionError):
        pass
    return {"status": "unavailable", "reason": "silver_receipt_integrity"}


class BatchMartCatalog:
    """Batch reads using an admitted, idle PostgreSQL connection owned by the caller."""

    def __init__(self, connection: psycopg.Connection):
        self._connection = connection

    def list_marts(self):
        result = _pg(self._connection, _REGISTRY + "ORDER BY s.source_id, m.binding_id, m.mart_id")
        if result["status"] != "ok":
            return result
        return {"status": "ok", "marts": [_mart(row) for row in result["rows"]]}

    def lineage(self, binding_id, mart_id, *, source_config=None, model_config=None):
        from .mart_lineage import derive_mart_lineage

        result = _read_mart(self._connection, binding_id, mart_id)
        if result["status"] != "ok":
            return result
        return derive_mart_lineage(result["mart"], source_config=source_config, model_config=model_config)

    def examples(self, binding_id, mart_id):
        from .mart_examples import batch_mart_examples

        result = _read_mart(self._connection, binding_id, mart_id)
        if result["status"] != "ok":
            return result
        return batch_mart_examples(result["mart"])

    def overview(self, binding_id, mart_id):
        result = _read_mart(self._connection, binding_id, mart_id)
        if result["status"] != "ok":
            return result
        mart = result["mart"]
        row_count = _serving_read(
            self._connection, mart, "SELECT pg_catalog.count(*) AS row_count FROM ONLY b5_fixture.gold"
        )
        if row_count["status"] == "ok":
            row_count = {"status": "ok", "value": row_count["rows"][0]["row_count"]}
        fields = dict.fromkeys(_OVERVIEW_MISSING)
        if _has_b5_model(mart):
            fields.update(grain="day", measures=[
                name for name, (_, role) in _B5_COLUMNS.items() if role == "measure"
            ], dimensions=[])
        missing = tuple(name for name, value in fields.items() if value is None)
        missing += ("published_at",) if mart["published_at"] is None else ()
        return {**result, **fields, "row_count": row_count, "missing_fields": missing}

    def preview(self, binding_id, mart_id, *, masked_columns, limit=DEFAULT_ROWS, sort_by=None,
                descending=False, filters=None, offset=0, search=""):
        """Read published B5 rows. Filters match exact PostgreSQL text values."""
        return self._preview(binding_id, mart_id, masked_columns, limit, sort_by, descending,
                             filters, offset, search, simple=False)

    def simple_preview(self, binding_id, mart_id, *, masked_columns, offset, search,
                       sort_by=None, descending=False):
        """Read a bounded page with the timestamp and verdict of its published refresh."""
        return self._preview(binding_id, mart_id, masked_columns, DEFAULT_ROWS, sort_by, descending,
                             None, offset, search, simple=True)

    def _preview(self, binding_id, mart_id, masked_columns, limit, sort_by, descending,
                 filters, offset, search, *, simple):
        masked, filters = _preview_options(
            _B5_COLUMNS, masked_columns, limit, sort_by, descending, filters, offset, search,
        )
        query, values = _batch_preview_query(masked, sort_by, descending, filters, offset, search)
        result = _read_mart(self._connection, binding_id, mart_id)
        if result["status"] != "ok":
            return result
        mart = result["mart"]
        cap = min(limit, MAX_ROWS)
        data = _serving_read(self._connection, mart, query + sql.SQL(" OFFSET %s"),
                             (*values, cap + 1, offset))
        if data["status"] == "ok":
            rows = data["rows"]
            estimated_rows = data.get("estimated_rows")
            data = _preview_page(_B5_COLUMNS, masked, rows, limit, cap)
            if simple:
                data.update(offset=offset, estimated_rows=estimated_rows if not search else None)
        if simple:
            data["publication"] = {
                "generation": mart["published_generation"] if mart["published_at"] is not None else None,
                "published_at": mart["published_at"],
                "quality_passed": mart["published_quality_passed"],
                "quality_ref": mart["published_quality_ref"],
            }
        return data

    def structure(self, binding_id, mart_id, *, masked_columns):
        """Describe the verified serving columns and their pinned model roles."""
        masked = _preview_mask(masked_columns, _B5_COLUMNS)
        result = _read_mart(self._connection, binding_id, mart_id)
        if result["status"] != "ok":
            return result
        data = _serving_read(self._connection, result["mart"])
        if data["status"] != "ok":
            return data
        columns = data["columns"]
        for column in columns:
            column.pop("supported")
            column.pop("estimated_rows", None)
            column["role"] = _B5_COLUMNS[column["name"]][1]
            column["masked"] = column["name"] in masked
            if column["masked"]:
                column["description"] = None
        schema, name = B5_SERVING_RELATION
        return {"status": "ok", "relation": {"schema": schema, "name": name}, "columns": columns}

    def method(self, binding_id, mart_id, *, source_config=None, model_config=None, approved_sql=None):
        """Read only caller-supplied installation bytes that match the registered digests."""
        result = _read_mart(self._connection, binding_id, mart_id)
        if result["status"] != "ok":
            return result
        return _definition(result["mart"], source_config, model_config, approved_sql)

    def build_sql(self, binding_id, mart_id, *, connection_id=None, source_config=None, approved_sql=None) -> dict:
        """Do not use configured or approved SQL as a substitute for a build receipt."""
        result = _read_mart(self._connection, binding_id, mart_id)
        mart = result.get("mart")
        if not isinstance(mart, dict):
            return result
        if not mart["has_publication"]:
            return {"status": "missing", "reason": "unpublished"}
        if mart["operation"] == "custom":
            return self._custom_build_sql(mart, connection_id, source_config, approved_sql)
        if not _has_b5_model(mart):
            return {"status": "missing", "reason": "execution_receipt_missing"}
        try:
            with self._connection.transaction():
                evidence = read_published_build_sql(self._connection, binding_id, identity=_B5_MART,
                    config_digest=_B5_MODEL_SHA256, published_version=mart["published_version"])
            if evidence is None:
                return {"status": "missing", "reason": "execution_receipt_missing"}
            config = Path(__file__).resolve().parents[1] / "generalization/b5_batch_runtime_config.json"
            return b5_incremental_build_sql(evidence, config.read_bytes())
        except psycopg.Error as error:
            return _pg_unavailable(error)
        except (KeyError, ValueError, TypeError, AttributeError, OSError):
            return {"status": "missing", "reason": "invalid_execution_evidence"}

    def _custom_build_sql(self, mart, connection_id, source_config, approved_sql):
        # Pin the registry and both event bodies to the same observed head;
        # a concurrent head change is not proof for either version.
        generation, version = mart["published_generation"], mart["published_version"]
        result = _pg(self._connection, _CUSTOM_PUBLICATION, (mart["binding_id"], mart["mart_id"],
            generation, version, mart["adapter_revision"], mart["source_config_sha256"]))
        if result["status"] != "ok":
            return result
        if not result["rows"]:
            return {"status": "missing", "reason": "execution_receipt_missing"}
        row = result["rows"][0]
        if not isinstance(row, dict):
            return {"status": "missing", "reason": "invalid_execution_evidence"}
        try:
            quality = _verified_receipt(row["quality_body"], row["quality_ref"], generation, "check_quality", version)
            publish = _verified_receipt(row["publish_body"], row["publish_ref"], generation, "publish", row["quality_ref"])
            if (quality["payload"].get("passed") is not True or quality["payload"].get("candidate_ref") != version
                    or publish["payload"].get("version") != version):
                raise ValueError("Mismatched custom publication chain")
            evidence = publish["payload"].get("custom_build_sql")
            if evidence is None:
                return {"status": "missing", "reason": "execution_receipt_missing"}
            if type(evidence) is not dict or evidence.keys() != {"receipt_sha256", "cross_sql"}:
                raise ValueError("Invalid custom provenance shape")
            receipt = evidence["receipt_sha256"]
            if type(receipt) is not str or not _HEX_DIGEST.fullmatch(receipt):
                raise ValueError("Invalid custom receipt SHA-256")
            cross = evidence["cross_sql"]
            if cross is not None and type(cross) is not str:
                raise ValueError("Invalid cross-validation SQL")
            approval = _definition(mart, source_config, None, approved_sql)
            if approval["status"] != "ok":
                return {"status": "missing", "reason": approval["reason"]}
            head = PublicationHead(connection_id, mart["binding_id"], mart["mart_id"], generation, version,
                                   "custom", mart["adapter_revision"])
            publication = CustomMartPublication(head, receipt, mart["source_config_sha256"])
            artifacts = BuildSqlArtifacts(source_config, "sqlite", "full", approved_sql,
                                          cross_sql=cross.encode("utf-8") if cross is not None else None)
            return custom_mart_build_sql(publication, registered_sql_sha256=approval["sql_sha256"], artifacts=artifacts)
        except (KeyError, TypeError, ValueError, AttributeError):
            return {"status": "missing", "reason": "invalid_execution_evidence"}

    def refresh_history(self, binding_id, mart_id, *, limit=20):
        """Order registered runs by capture commit time (the stored recency anchor)."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Refresh history limit must be between 1 and 100.")
        history = _pg(self._connection, _HISTORY, (*_mart_key(binding_id, mart_id), limit))
        if history["status"] != "ok":
            return history
        if not history["rows"]:
            return {"status": "missing"}
        scope = "binding" if history["rows"][0]["exclusive_history"] else "published_head_only"
        rows = [row for row in history["rows"] if row["generation"] is not None]
        refs = list(dict.fromkeys(ref for row in rows
                                 for ref in (row["quality_ref"], row["silver_ref"]) if ref is not None))
        receipts = _pg(self._connection, _RECEIPTS, (refs,)) if refs else {"status": "ok", "rows": []}
        if receipts["status"] == "ok":
            receipts["bodies"] = {row["ref"]: row["body"] for row in receipts["rows"]}
        runs = []
        for row in rows:
            row.pop("exclusive_history")
            bronze_ref = row.pop("bronze_ref")
            runs.append({**row, **dict.fromkeys(_REFRESH_MISSING),
                         "data_interval": _data_interval(row, receipts, bronze_ref),
                         "quality": _quality(row, receipts), "published": row["publish_ref"] is not None})
        return {"status": "ok", "runs": runs, "missing_fields": _REFRESH_MISSING,
                "scope": scope}

    def quality(self, binding_id, mart_id, *, limit=20):
        """Return recorded check outcomes, keyed by refresh generation."""
        history = self.refresh_history(binding_id, mart_id, limit=limit)
        if history["status"] != "ok":
            return history
        return {"status": "ok", "scope": history["scope"], "runs": [
            {"generation": run["generation"], **run["quality"]} for run in history["runs"]
        ]}


REALTIME_MARTS = ("rt.events_1m", "rt.revenue_1m", "rt.active_users_5m", "rt.top_products_5m")
_REALTIME_RULES = {
    "rt.events_1m": (60, ("event_type",), ("count",)),
    "rt.revenue_1m": (60, ("category_top",), ("purchase_count", "revenue")),
    "rt.active_users_5m": (300, (), ("count",)),
    "rt.top_products_5m": (300, (), ("products",)),
}
_REALTIME_QUERIES = {name: f"""
SELECT window_start, window_end, status, updated_at, job_version
FROM {name}
ORDER BY window_start DESC, updated_at DESC, dimension ASC
LIMIT 1 BY status LIMIT 3
""" for name in REALTIME_MARTS}
_REALTIME_COUNT_QUERIES = {name: f"SELECT count() AS row_count FROM {name}" for name in REALTIME_MARTS}
_REALTIME_COUNT_TIMEOUT_SECONDS = 5
_WINDOW_FIELDS = ("window_start", "window_end", "status", "updated_at", "job_version")
_RT_COLUMNS = ("window_start", "window_end", "dimension", "result", "status",
               "updated_at", "job_version", "revision")


def _realtime_preview_query(name, masked, sort_by, descending, filters, offset, search, cap):
    def text_literal(value):
        return "unhex('" + value.encode("utf-8").hex() + "')"

    columns = [f"NULL AS {column}" if column in masked else column for column in _RT_COLUMNS]
    predicates = [f"toString({column}) = {text_literal(value)}" for column, value in filters.items()]
    visible = [column for column in _RT_COLUMNS if column not in masked]
    if search:
        needle = text_literal(search)
        matches = [f"positionCaseInsensitiveUTF8(toString({column}), {needle}) > 0" for column in visible]
        predicates.append("(" + " OR ".join(matches) + ")" if matches else "0")
    order = [f"{sort_by} {'DESC' if descending else 'ASC'}"] if sort_by is not None else []
    order.extend(f"{column} DESC" for column in visible if column != sort_by)
    where = " WHERE " + " AND ".join(predicates) if predicates else ""
    ordering = " ORDER BY " + ", ".join(order) if order else ""
    return f"SELECT {', '.join(columns)} FROM {name}{where}{ordering} LIMIT {cap + 1} OFFSET {offset}"


def _window(row):
    if type(row) is not list:
        raise ValueError
    start, end, status, updated, version = row
    if any(type(value) is str and re.fullmatch(r"[0-9]{1,20}", value) is None
           or type(value) not in (int, str) for value in (start, end, updated)):
        raise ValueError
    start, end, updated = int(start), int(end), int(updated)
    if (not (0 <= start < end < 2**64 and 0 <= updated < 2**64)
            or status not in ("provisional", "final") or type(version) is not str):
        raise ValueError
    return dict(zip(_WINDOW_FIELDS, (start, end, status, updated, version)))


def _realtime_row_count(client, name):
    # Reading the serving view applies its FINAL revision selection to the count.
    try:
        document = client._query(_REALTIME_COUNT_QUERIES[name], monotonic() + _REALTIME_COUNT_TIMEOUT_SECONDS)
    except _QueryTimeout:
        return {"status": "unavailable", "reason": "timeout"}
    except ClickHouseConnectionError:
        return {"status": "unavailable", "reason": "count_query_failed"}
    try:
        if document["meta"] != [{"name": "row_count", "type": "UInt64"}]:
            raise ValueError
        [row] = document["data"]
        [count] = row
        if type(row) is not list:
            raise ValueError
        if type(count) is str and re.fullmatch(r"[0-9]{1,20}", count):
            count = int(count)
        if type(count) is not int or not 0 <= count < 2**64:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        return {"status": "unavailable", "reason": "invalid_count_data"}
    # A decimal string preserves the full UInt64 range through browser JSON parsing.
    return {"status": "ok", "value": str(count)}


class RealtimeMartCatalog:
    """Fixed realtime reads with timestamps in UTC epoch milliseconds.

    The installation profile determines whether the realtime bundle is installed.
    """

    def __init__(self, client: ClickHouseClient | None, *, installed: bool):
        self._client = client
        self._installed = installed

    def list_marts(self):
        if not self._installed:
            return {"status": "not_installed", "marts": []}
        if self._client is None:
            return {"status": "unavailable", "reason": "connection_unavailable",
                    "marts": list(REALTIME_MARTS)}
        return {"status": "ok", "marts": list(REALTIME_MARTS)}

    def examples(self, name):
        from .mart_examples import realtime_mart_examples

        return realtime_mart_examples(name) if self._installed else {"status": "not_installed"}

    def preview(self, name, *, masked_columns, offset=0, search="", limit=DEFAULT_ROWS,
                sort_by=None, descending=False, filters=None):
        if type(name) is not str or name not in _REALTIME_QUERIES:
            return {"status": "missing", "reason": "unknown_mart"}
        masked, filters = _preview_options(
            _RT_COLUMNS, masked_columns, limit, sort_by, descending, filters, offset, search,
        )
        availability = self.list_marts()
        if availability["status"] != "ok":
            return {key: value for key, value in availability.items() if key != "marts"}
        cap = min(limit, MAX_ROWS)
        query = _realtime_preview_query(name, masked, sort_by, descending, filters, offset, search, cap)
        try:
            rows = self._client._request(query)
        except ClickHouseConnectionError:
            return {"status": "unavailable", "reason": "query_failed"}
        if (type(rows) is not list or len(rows) > cap + 1 or any(
            type(row) is not list or len(row) != len(_RT_COLUMNS) for row in rows
        )):
            return {"status": "unavailable", "reason": "invalid_window_data"}
        return _preview_page(_RT_COLUMNS, masked, [
            {column: None if column in masked else cell for column, cell in zip(_RT_COLUMNS, row)}
            for row in rows
        ], limit, cap)

    def latest_windows(self, name):
        if type(name) is not str or name not in _REALTIME_QUERIES:
            return {"status": "missing", "reason": "unknown_mart"}
        availability = self.list_marts()
        if availability["status"] != "ok":
            return {key: value for key, value in availability.items() if key != "marts"}
        try:
            windows = [_window(row) for row in self._client._request(_REALTIME_QUERIES[name])]
        except ClickHouseConnectionError:
            return {"status": "unavailable", "reason": "query_failed"}
        except (TypeError, ValueError):
            return {"status": "unavailable", "reason": "invalid_window_data"}
        by_status = {window["status"]: window for window in windows}
        if len(by_status) != len(windows):
            return {"status": "unavailable", "reason": "invalid_window_data"}
        latest = max((window["window_start"] for window in windows), default=None)
        size, dimensions, measures = _REALTIME_RULES[name]
        rules = {"window_seconds": size, "allowed_lateness_seconds": 120,
                 "dimensions": dimensions, "measures": measures}
        if name == "rt.top_products_5m":
            rules["ranking"] = ("purchase_count DESC", "product_id ASC")
        return {"status": "ok" if windows else "missing", "rules": rules,
                "row_count": _realtime_row_count(self._client, name),
                "latest_window_start": latest,
                "latest": [window for window in windows if window["window_start"] == latest],
                "provisional": by_status.get("provisional"), "final": by_status.get("final")}

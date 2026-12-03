"""Read the pinned realtime views through the admitted ClickHouse HTTP client."""

from collections.abc import Mapping
import json
import re
from time import monotonic

from .clickhouse import ClickHouseClient, ClickHouseConnectionError, _QueryTimeout, _RESPONSE_BYTES
from .select_policy import MAX_RESULT_ROWS


_MAX_TIMEOUT_MS = 10_000
_MAX_SQL_LENGTH = 8_192
_MAX_PREDICATES = 8
_UINT64_MAX = 2**64 - 1
_VIEWS = {
    ("rt", name): f"rt.{name}"
    for name in ("events_1m", "revenue_1m", "active_users_5m", "top_products_5m")
}
_COLUMNS = {
    "window_start": "UInt64",
    "window_end": "UInt64",
    "dimension": "String",
    "revision": "UInt64",
    "result": "String",
    "status": "LowCardinality(String)",
    "updated_at": "UInt64",
    "job_version": "LowCardinality(String)",
}
_OPERATORS = {op: op for op in ("=", "!=", "<", "<=", ">", ">=")} | {"<>": "!="}
_NAME = r"[a-zA-Z_][a-zA-Z_0-9]{0,62}"
_UINT = r"[0-9]{1,20}"
_OPERATOR = r"<=|>=|!=|<>|=|<|>"
_SPACE = r"[ \t\r\n]"
_PREDICATE = rf"({_NAME}){_SPACE}*({_OPERATOR}){_SPACE}*({_UINT})"
_SELECT = re.compile(
    rf"SELECT{_SPACE}+(?P<projection>\*|{_NAME}(?:{_SPACE}*,{_SPACE}*{_NAME})*)"
    rf'{_SPACE}+FROM{_SPACE}+(?P<schema_quote>")?(?P<schema>{_NAME})(?(schema_quote)")'
    rf'\.(?P<view_quote>")?(?P<view>{_NAME})(?(view_quote)")'
    rf"(?:{_SPACE}+WHERE{_SPACE}+(?P<where>{_PREDICATE}"
    rf"(?:{_SPACE}+AND{_SPACE}+{_PREDICATE}){{0,{_MAX_PREDICATES - 1}}}))?"
    rf"(?:{_SPACE}+LIMIT{_SPACE}+(?P<limit>{_UINT}))?",
    re.ASCII | re.IGNORECASE,
)
_COMPARISON = re.compile(_PREDICATE, re.ASCII)
_UNSIGNED = re.compile(_UINT, re.ASCII)


class _Rejected(ValueError):
    pass


def _visible_columns(relation, masks):
    if not isinstance(masks, Mapping) or any(
        type(key) is not tuple or len(key) != 2 or any(type(name) is not str for name in key)
        for key in masks
    ):
        raise _Rejected("invalid_mask")
    protected = masks.get(relation, ())
    if not isinstance(protected, (tuple, list, set, frozenset)) or any(
        type(name) is not str or name not in _COLUMNS for name in protected
    ):
        raise _Rejected("invalid_mask")
    return tuple(name for name in _COLUMNS if name not in protected)


def _uint64(value):
    if type(value) is str and _UNSIGNED.fullmatch(value):
        value = int(value)
    if type(value) is not int or not 0 <= value <= _UINT64_MAX:
        raise ValueError
    return value


def _parse(sql, masks):
    if type(sql) is not str or not 1 <= len(sql) <= _MAX_SQL_LENGTH:
        raise _Rejected("syntax")
    space = " \t\r\n"
    match = _SELECT.fullmatch(sql.strip(space).removesuffix(";").rstrip(space))
    if match is None:
        raise _Rejected("syntax")
    relation = match["schema"], match["view"]
    view = _VIEWS.get(relation)
    if view is None:
        raise _Rejected("relation")
    visible = _visible_columns(relation, masks)
    projection = match["projection"]
    columns = visible if projection == "*" else tuple(name.strip() for name in projection.split(","))
    if not columns or len(set(columns)) != len(columns) or any(name not in visible for name in columns):
        raise _Rejected("column")

    # The realtime DDL stores window_start, window_end and updated_at in UTC epoch milliseconds.
    predicates = []
    for name, op, literal in _COMPARISON.findall(match["where"] or ""):
        if name not in visible or _COLUMNS[name] != "UInt64":
            raise _Rejected("column")
        try:
            value = _uint64(literal)
        except ValueError:
            raise _Rejected("syntax") from None
        predicates.append(f"{name} {_OPERATORS[op]} CAST({value} AS UInt64)")
    limit = MAX_RESULT_ROWS
    if match["limit"] is not None:
        try:
            limit = min(limit, _uint64(match["limit"]))
        except ValueError:
            raise _Rejected("syntax") from None

    statement = f"SELECT {', '.join(columns)} FROM {view}"
    if predicates:
        statement += " WHERE " + " AND ".join(predicates)
    return statement, columns, limit


def _serialize_rows(document, columns, limit):
    types = tuple(_COLUMNS[name] for name in columns)
    expected = [{"name": name, "type": kind} for name, kind in zip(columns, types)]
    if document.get("meta") != expected or len(document["data"]) > limit:
        raise ValueError
    rows = []
    for row in document["data"]:
        if type(row) is not list or len(row) != len(columns):
            raise ValueError
        values = []
        for value, kind in zip(row, types):
            if kind == "UInt64":
                value = str(_uint64(value))
            elif type(value) is not str:
                raise ValueError
            values.append(value)
        rows.append(values)
    return rows


def run_query(client, sql, *, masks, timeout_ms=10000):
    """Return a bounded Explorer result using an exclusively borrowed, admitted client.

    Masks map exact (database, view) pairs to hidden columns. The administrator
    owns the view definitions. The grammar admits a single SELECT with an
    optional AND-connected WHERE over UInt64 columns and an optional LIMIT.
    The client deadline leaves the admitted server execution settings in place.
    UInt64 results use decimal strings so JSON consumers keep full precision.
    """
    started = monotonic()
    result = {"status": "error", "columns": [], "rows": [], "elapsedMs": 0,
              "limitReached": False, "reason": None}
    try:
        if type(timeout_ms) is not int or not 1 <= timeout_ms <= _MAX_TIMEOUT_MS:
            raise _Rejected("invalid_timeout")
        statement, columns, limit = _parse(sql, masks)
        if not isinstance(client, ClickHouseClient):
            raise ClickHouseConnectionError
        cap = min(MAX_RESULT_ROWS, client._query_row_cap())
        limit = min(limit, cap)
        deadline = started + timeout_ms / 1000
        document = client._query(f"{statement} LIMIT {limit}", deadline)
        rows = _serialize_rows(document, columns, limit)
        success = {**result, "status": "success", "columns": list(columns), "rows": rows,
                   "limitReached": len(rows) == cap, "elapsedMs": int((monotonic() - started) * 1000)}
        if len(json.dumps(success, ensure_ascii=False).encode("utf-8")) > _RESPONSE_BYTES:
            raise ValueError
        if monotonic() >= deadline:
            raise _QueryTimeout
        return success
    except _Rejected as error:
        result.update(status="rejected", reason=str(error))
    except _QueryTimeout:
        result.update(status="timeout", reason="timeout")
    except (ClickHouseConnectionError, ValueError):
        result.update(reason="query_failed")
    result["elapsedMs"] = int((monotonic() - started) * 1000)
    return result

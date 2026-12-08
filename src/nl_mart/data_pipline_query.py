"""Build a Retail query order for confirmation using trusted Dev metadata hooks."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
import re


LONDON = "Europe/London"
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_REQUIRED = {"source_id", "metric", "measure", "grain", "view", "from", "to"}
_OPTIONAL = {"timezone", "dimension", "top"}
_CHARTS = {"total": ("line", "table", "stacked_bar"), "rank": ("bar",)}


@dataclass(frozen=True)
class QueryCapability:
    """An authoritative binding for one exact London calendar query scope.

    The metric must cover the full inclusive date interval at the stated grain
    (calendar days, Monday-based weeks, or calendar months). A rank capability
    must cover every eligible item across the interval before applying top.
    ``order_metric`` is the metric descriptor accepted by Dev's order_schema.
    """

    source_id: str
    metric: str
    measure: str
    grain: str
    view: str
    dimension: str | None
    chart: str
    x: str
    order_metric: object


@dataclass(frozen=True)
class QueryOrderCandidate:
    """The Dev prepare result and the metadata describing the requested scope."""

    query: dict
    order_schema: dict
    view: str
    dimension: str | None
    timezone: str = LONDON


class UnsupportedQuery(ValueError):
    """The requested scope needs a compatible authoritative capability."""


def _calendar_date(value: object) -> date:
    if type(value) is not str or _DATE.fullmatch(value) is None:
        raise ValueError("expected a London calendar date in YYYY-MM-DD format")
    return date.fromisoformat(value)


def build_query_order_candidate(
    request: dict,
    *,
    capabilities: Iterable[QueryCapability],
    order_schema: Callable[[object], dict],
    prepare: Callable[[dict], dict],
) -> QueryOrderCandidate:
    """Validate the request, then pass only Dev query fields to metadata-only prepare.

    Date endpoints are inclusive London dates and are passed through as supplied.
    For rank, a missing or null top requests all eligible items in descending order.
    The injected hooks must be trusted, metadata-only implementations.
    """
    if type(request) is not dict or any(type(key) is not str for key in request):
        raise ValueError("expected a query request object with string keys")
    if _REQUIRED - request.keys() or request.keys() - (_REQUIRED | _OPTIONAL):
        raise ValueError("missing or unsupported query request fields")

    source, metric, measure, grain, view, start, end = (
        request[key] for key in ("source_id", "metric", "measure", "grain", "view", "from", "to")
    )
    if any(type(value) is not str or not value.strip() or value != value.strip()
           for value in (source, metric, measure)):
        raise ValueError("expected nonempty source_id, metric, and measure identifiers")
    timezone = request.get("timezone", LONDON)
    if type(timezone) is not str or timezone != LONDON:
        raise ValueError("timezone must be Europe/London")
    if type(grain) is not str or grain not in ("day", "week", "month"):
        raise ValueError("grain must be day, week, or month")
    if type(view) is not str or view not in _CHARTS:
        raise ValueError("view must be total or rank")
    if _calendar_date(start) > _calendar_date(end):
        raise ValueError("from must be on or before to")

    dimension = request.get("dimension")
    if dimension is not None and (type(dimension) is not str or dimension not in ("country", "product")):
        raise ValueError("dimension must be country, product, or null")
    top = request.get("top")
    if view == "rank":
        if dimension is None:
            raise ValueError("rank requires a country or product dimension")
        if top is not None and (type(top) is not int or top < 1):
            raise ValueError("top must be a positive integer or null")
    elif "top" in request:
        raise ValueError("top is only available for rank")

    matches = [
        capability for capability in capabilities
        if (capability.source_id, capability.metric, capability.measure, capability.grain,
            capability.view, capability.dimension) == (source, metric, measure, grain, view, dimension)
    ]
    if len(matches) != 1:
        scope = f"{source}/{metric}/{measure}, {LONDON} {grain} {view}, dimension={dimension!r}"
        raise UnsupportedQuery(f"Confirm one authoritative capability for the requested scope ({scope}).")

    capability = matches[0]
    chart, x = capability.chart, capability.x
    if chart not in _CHARTS[view]:
        raise UnsupportedQuery("The capability must expose a compatible Dev chart for the requested view.")
    schema = order_schema(capability.order_metric)
    variants = (variant["properties"] for variant in schema["oneOf"])
    if not any(
        fields.get("chart", {}).get("const") == chart
        and fields.get("x", {}).get("const") == x
        and measure in fields.get("y", {}).get("enum", ())
        for fields in variants
    ):
        raise UnsupportedQuery("The Dev order schema must advertise the requested chart, axis, and measure.")

    period = {"from": start, "to": end}
    order = {"chart": chart, "x": x, "y": measure, "sort": "asc", "period": period}
    if view == "rank":
        order.update(sort="desc", top=top)
    scope = {"source_id": source, "metric": metric, "grain": grain, **period}
    prepared = prepare(dict(scope, chart_order=dict(order, period=dict(period))))
    if type(prepared) is not dict or type(prepared.get("chart_order")) is not dict:
        raise ValueError("Dev prepare must return a query with a chart order")
    prepared_order = prepared["chart_order"]
    if (
        {key: value for key, value in prepared.items() if key != "chart_order"} != scope
        or {key: value for key, value in prepared_order.items() if key != "title"} != order
        or type(prepared_order.get("top")) is not type(top)
    ):
        raise ValueError("Dev prepare changed the requested scope or chart order")
    return QueryOrderCandidate(prepared, schema, view, dimension)

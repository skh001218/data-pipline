"""Build query and presentation orders from registered metadata."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
import re
from types import MappingProxyType
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


LONDON = "Europe/London"
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_REQUIRED = {"source_id", "metric", "measure", "grain", "view", "from", "to"}
_OPTIONAL = {"timezone", "dimension", "top"}
_CHARTS = {
    "total": ("line", "table", "stacked_bar"),
    "rank": ("bar",),
    "presentation": ("line", "bar", "stacked_bar", "heatmap", "table"),
}
_IDENTIFIER = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_PRESENTATION_FIELDS = {
    "metric", "dimensions", "measures", "start", "end", "from", "to",
    "timezone", "top", "filters", "text", "chart",
}
_DEFAULT_TOP = 8
_MAX_TOP = 10
_MAX_MEASURES = 4

# Match chart phrases in the original message, or a bare alias on its own.
# The stacked phrase comes before bar so it is consumed as a single match.
_CHART_ALIASES = {
    "stacked_bar": r"stacked[ _-]+bars?(?:\s+(?:chart|graph))?|누적\s*막대(?:\s*(?:차트|그래프))?",
    "line": r"line[ _-]+(?:chart|graph|plot)|(?:as|into)\s+(?:a\s+)?line|(?:꺾은선|선형|라인|선)\s*(?:차트|그래프)",
    "bar": r"bar[ _-]+(?:chart|graph|plot)|(?:as|into)\s+(?:a\s+)?bar|(?:막대|바)\s*(?:차트|그래프)|막대로",
    "heatmap": r"heat[ _-]*map|히트\s*맵|열지도",
    "table": r"(?:as|in|into|show|display|use|render)\s+(?:a\s+)?table|(?:table|tabular)\s+format|표(?:로|\s*형식)",
}
_CHART_TEXT = re.compile(
    r"(?<![\w.-])(?:"
    + "|".join(f"(?P<{chart}>{aliases})" for chart, aliases in _CHART_ALIASES.items())
    + r")(?=(?:으로|로|을|를|은|는|도)?(?![\w.-])|[.!?](?:\s|$))",
    re.IGNORECASE,
)
_BARE_CHARTS = {
    **{chart: chart for chart in _CHARTS["presentation"]},
    "line chart": "line",
    "bar chart": "bar",
    "stacked bar": "stacked_bar",
    "heat map": "heatmap",
    "표": "table",
}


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


def _calendar_date(value: object, *, calendar: str = "London") -> date:
    if type(value) is not str or _DATE.fullmatch(value) is None:
        raise ValueError(f"expected a {calendar} calendar date in YYYY-MM-DD format")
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
    if type(view) is not str or view not in ("total", "rank"):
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


def _identifier(value: object) -> bool:
    return type(value) is str and _IDENTIFIER.fullmatch(value) is not None


def _exact_text(value: object) -> bool:
    return type(value) is str and value.isprintable() and value == value.strip()


@dataclass(frozen=True)
class Dimension:
    id: str
    label: str
    kind: Literal["time", "category"]

    def __post_init__(self) -> None:
        if not _identifier(self.id) or not _exact_text(self.label):
            raise ValueError("expected a registered dimension ID and label")
        if type(self.kind) is not str or self.kind not in ("time", "category"):
            raise ValueError("dimension kind must be time or category")


@dataclass(frozen=True)
class Measure:
    id: str
    label: str
    unit: str
    additive: bool

    def __post_init__(self) -> None:
        if not _identifier(self.id) or not _exact_text(self.label) or not _exact_text(self.unit):
            raise ValueError("expected a registered measure ID, label, and unit")
        if type(self.additive) is not bool:
            raise ValueError("measure additive must be a boolean")


@dataclass(frozen=True)
class RegisteredQueryCapability:
    """Trusted metadata for one registered metric and its available columns.

    The first registered dimension and measure are the defaults. Filters are
    exact matches on categorical dimensions with an explicit value allowlist.
    """

    metric: str
    label: str
    dimensions: tuple[Dimension, ...]
    measures: tuple[Measure, ...]
    timezone: str
    allowed_filter_values: Mapping[str, Iterable[str]] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not _identifier(self.metric) or not _exact_text(self.label):
            raise ValueError("expected a registered metric ID and label")

        dimensions, measures = tuple(self.dimensions), tuple(self.measures)
        for columns, column_type in ((dimensions, Dimension), (measures, Measure)):
            if not columns or any(type(column) is not column_type for column in columns):
                raise ValueError("a capability requires registered dimensions and measures")
        ids = [column.id for column in (*dimensions, *measures)]
        if len(ids) != len(set(ids)):
            raise ValueError("registered column IDs must be unique")

        if not _exact_text(self.timezone):
            raise ValueError("expected a registered IANA timezone")
        try:
            ZoneInfo(self.timezone)
        except (ValueError, ZoneInfoNotFoundError) as error:
            raise ValueError("expected a registered IANA timezone") from error

        category_ids = {dimension.id for dimension in dimensions if dimension.kind == "category"}
        if not isinstance(self.allowed_filter_values, Mapping):
            raise ValueError("expected a filter value allowlist")
        filter_values = {}
        for key, values in self.allowed_filter_values.items():
            if key not in category_ids or isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
                raise ValueError("allowlisted filters require a category dimension and a collection of values")
            values = tuple(values)
            if not values or any(not _exact_text(value) for value in values):
                raise ValueError("allowlisted filter values must be nonempty text")
            filter_values[key] = frozenset(values)

        object.__setattr__(self, "dimensions", dimensions)
        object.__setattr__(self, "measures", measures)
        object.__setattr__(self, "allowed_filter_values", MappingProxyType(filter_values))


@dataclass(frozen=True)
class PresentationPlan:
    """Validated query scope and display metadata for confirmation and replay.

    Filter keys in ``filters`` are registry IDs. ``filter_labels`` supplies
    the trusted display label for each of those IDs.
    """

    dimensions: tuple[Dimension, ...]
    measures: tuple[Measure, ...]
    chart: str
    top: int
    start: str | None
    end: str | None
    timezone: str
    filters: tuple[tuple[str, str], ...]
    metric: str
    label: str
    filter_labels: tuple[tuple[str, str], ...] = ()


def _select_columns[T: (Dimension, Measure)](
    request: Mapping[str, object], field_name: str, registered: tuple[T, ...],
) -> tuple[T, ...]:
    ids = request.get(field_name, (registered[0].id,))
    if (
        not isinstance(ids, (list, tuple))
        or not ids
        or any(not _identifier(column_id) for column_id in ids)
        or len(set(ids)) != len(ids)
    ):
        raise ValueError(f"{field_name} must be a nonempty sequence of distinct column IDs")
    by_id = {column.id: column for column in registered}
    if any(column_id not in by_id for column_id in ids):
        raise UnsupportedQuery(f"{field_name} must use registered column IDs")
    return tuple(by_id[column_id] for column_id in ids)


def _explicit_chart(text: object) -> str | None:
    if type(text) is not str:
        raise ValueError("text must be the original user message")
    bare_chart = _BARE_CHARTS.get(text.strip().casefold())
    if bare_chart is not None:
        return bare_chart
    charts = {match.lastgroup for match in _CHART_TEXT.finditer(text)}
    if len(charts) > 1:
        raise ValueError("request one chart type")
    return next(iter(charts), None)


def _choose_chart(
    dimensions: tuple[Dimension, ...], measures: tuple[Measure, ...], explicit: str | None,
) -> str:
    time_axes = sum(dimension.kind == "time" for dimension in dimensions)
    if len(dimensions) == 1:
        automatic = "line" if time_axes else "bar"
        supported = {"table", "bar", automatic}
    else:
        supported = {"table", "heatmap"}
        if time_axes < 2 and all(measure.additive for measure in measures):
            supported.add("stacked_bar")
        automatic = "stacked_bar" if time_axes == 1 and "stacked_bar" in supported else "heatmap"
    if explicit is not None and explicit not in supported:
        raise UnsupportedQuery(f"{explicit} is incompatible with the selected axes and measures")
    return explicit or automatic


def build_presentation_plan(
    request: Mapping[str, object], capability: RegisteredQueryCapability,
) -> PresentationPlan:
    """Validate a structured request against one trusted capability.

    Use the original user message for ``text``, supplied by the caller outside
    the model output. Any structured ``chart`` hint is ignored. Dates are
    inclusive in the capability timezone and must be supplied as a pair.
    """
    if not isinstance(request, Mapping) or request.keys() - _PRESENTATION_FIELDS:
        raise ValueError("expected a presentation request with supported fields")
    if request.get("metric", capability.metric) != capability.metric:
        raise UnsupportedQuery("request must use the registered metric")
    if request.get("timezone", capability.timezone) != capability.timezone:
        raise ValueError("timezone must match the registered capability")

    dimensions = _select_columns(request, "dimensions", capability.dimensions)
    measures = _select_columns(request, "measures", capability.measures)
    if len(dimensions) > 2:
        raise ValueError("select one or two dimensions")
    if len(measures) > _MAX_MEASURES:
        raise ValueError(f"select at most {_MAX_MEASURES} measures")

    if ("start" in request and "from" in request) or ("end" in request and "to" in request):
        raise ValueError("supply each period endpoint once")
    start, end = request.get("start", request.get("from")), request.get("end", request.get("to"))
    if start is not None or end is not None:
        if _calendar_date(start, calendar="registered") > _calendar_date(end, calendar="registered"):
            raise ValueError("start must be on or before end")

    top = request.get("top", _DEFAULT_TOP)
    if type(top) is not int or not 1 <= top <= _MAX_TOP:
        raise ValueError(f"top must be an integer between 1 and {_MAX_TOP}")

    filters = request.get("filters", {})
    if not isinstance(filters, Mapping):
        raise ValueError("filters must map registered dimensions to allowed values")
    for key, value in filters.items():
        if type(value) is not str or value not in capability.allowed_filter_values.get(key, ()):
            raise UnsupportedQuery("filters must use registered dimensions and allowed values")

    explicit = _explicit_chart(request.get("text", ""))
    chart = _choose_chart(dimensions, measures, explicit)
    if chart in ("line", "stacked_bar"):
        dimensions = tuple(sorted(dimensions, key=lambda dimension: dimension.kind != "time"))
    dimension_labels = {dimension.id: dimension.label for dimension in capability.dimensions}
    filter_pairs = tuple(sorted(filters.items()))
    return PresentationPlan(
        dimensions=dimensions, measures=measures, chart=chart, top=top, start=start, end=end,
        timezone=capability.timezone, filters=filter_pairs, metric=capability.metric, label=capability.label,
        filter_labels=tuple((key, dimension_labels[key]) for key, _ in filter_pairs),
    )


def build_chart_order(plan: PresentationPlan) -> dict:
    """Produce the serializable chart order for a validated presentation plan."""
    return {
        "chart": plan.chart,
        "dimensions": [dimension.id for dimension in plan.dimensions],
        "measures": [measure.id for measure in plan.measures],
        "sort": "desc" if plan.chart == "bar" and plan.dimensions[0].kind == "category" else "asc",
        "top": plan.top,
        "period": None if plan.start is None else {"from": plan.start, "to": plan.end},
        "timezone": plan.timezone,
        "filters": dict(plan.filters),
    }


def build_chart_schema(plan: PresentationPlan) -> dict:
    """Constrain the order schema to the exact order selected by the plan."""
    order = build_chart_order(plan)
    return {
        "oneOf": [{
            "type": "object",
            "properties": {key: {"const": value} for key, value in order.items()},
            "required": list(order),
            "additionalProperties": False,
        }],
    }

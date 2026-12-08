from copy import deepcopy
from dataclasses import FrozenInstanceError, replace

import pytest

from nl_mart.data_pipline_query import (
    Dimension,
    Measure,
    PresentationPlan,
    QueryCapability,
    RegisteredQueryCapability,
    UnsupportedQuery,
    build_chart_order,
    build_chart_schema,
    build_presentation_plan,
    build_query_order_candidate,
)


GOLD = QueryCapability(
    source_id="online_retail_ii",
    metric="daily_sales",
    measure="net_amount",
    grain="day",
    view="total",
    dimension=None,
    chart="line",
    x="day",
    order_metric=object(),
)
REQUEST = {
    "source_id": GOLD.source_id,
    "metric": GOLD.metric,
    "measure": GOLD.measure,
    "grain": GOLD.grain,
    "view": GOLD.view,
    "from": "2024-03-31",
    "to": "2024-03-31",
}


def unexpected_call(*args):
    pytest.fail(f"unexpected call to metadata hook with {args!r}")


def stub_schema(capability):
    return {
        "oneOf": [{"properties": {
            "chart": {"const": capability.chart},
            "x": {"const": capability.x},
            "y": {"enum": [capability.measure]},
        }}],
    }


def stub_prepare(query):
    order = query["chart_order"]
    if order.get("top") is not None and order["top"] > 20:
        raise ValueError("top requires 1–20 items")
    return dict(query, chart_order=dict(order, title="Retail sales"))


def build(request, capability=GOLD, *, prepare=stub_prepare):
    def order_schema(metric):
        assert metric is capability.order_metric
        return stub_schema(capability)

    return build_query_order_candidate(
        request, capabilities=[capability], order_schema=order_schema, prepare=prepare,
    )


def test_daily_candidate_uses_the_dev_contract_and_keeps_the_inclusive_endpoints():
    calls = []

    def prepare(args):
        calls.append(args)
        return stub_prepare(args)

    candidate = build(REQUEST, prepare=prepare)

    period = {"from": "2024-03-31", "to": "2024-03-31"}
    expected_order = {"chart": "line", "x": "day", "y": "net_amount", "sort": "asc", "period": period}
    assert calls == [{
        "source_id": "online_retail_ii", "metric": "daily_sales", "grain": "day",
        **period, "chart_order": expected_order,
    }]
    assert candidate.query == stub_prepare(calls[0])
    assert candidate.order_schema == stub_schema(GOLD)
    assert (candidate.view, candidate.dimension, candidate.timezone) == ("total", None, "Europe/London")


@pytest.mark.parametrize(("grain", "view", "dimension", "chart", "top"), [
    ("week", "total", None, "line", None),
    ("month", "total", "country", "table", None),
    ("day", "rank", "country", "bar", 1),
    ("week", "rank", "country", "bar", 20),
    ("month", "rank", "product", "bar", None),
])
def test_exact_authoritative_capabilities_can_cover_requested_scopes(grain, view, dimension, chart, top):
    capability = replace(GOLD, metric="explicit_retail_aggregate", grain=grain, view=view,
                         dimension=dimension, chart=chart, x=dimension or grain)
    request = dict(REQUEST, metric=capability.metric, grain=grain, view=view, dimension=dimension,
                   timezone="Europe/London", **{"from": "2024-02-29", "to": "2024-04-03"})
    if top is not None:
        request["top"] = top

    candidate = build(request, capability)

    assert candidate.query["grain"] == grain
    assert candidate.query["from"] == "2024-02-29"
    assert candidate.query["to"] == "2024-04-03"
    order = candidate.query["chart_order"]
    assert order["period"] == {"from": "2024-02-29", "to": "2024-04-03"}
    assert (candidate.view, candidate.dimension, order["chart"], order["x"]) == (view, dimension, chart, capability.x)
    if view == "rank":
        assert order["sort"] == "desc"
        assert order["top"] == top
    else:
        assert "top" not in order


@pytest.mark.parametrize("changes", [
    {"grain": "week"},
    {"grain": "month"},
    {"dimension": "country"},
    {"view": "rank", "dimension": "country"},
    {"view": "rank", "dimension": "product"},
    {"measure": "sale_orders"},
    {"source_id": "rt", "metric": "rt.top_products_5m", "measure": "purchase_count",
     "view": "rank", "dimension": "product"},
])
def test_absent_capability_does_not_prepare_an_alternative(changes):
    with pytest.raises(UnsupportedQuery, match="authoritative capability for the requested scope"):
        build_query_order_candidate(
            dict(REQUEST, **changes), capabilities=[GOLD],
            order_schema=unexpected_call, prepare=unexpected_call,
        )


def test_ambiguous_capability_is_rejected_before_calling_dev():
    with pytest.raises(UnsupportedQuery, match="Confirm one authoritative capability"):
        build_query_order_candidate(
            REQUEST, capabilities=[GOLD, GOLD], order_schema=unexpected_call, prepare=unexpected_call,
        )


@pytest.mark.parametrize("request_data", [
    [],
    {key: value for key, value in REQUEST.items() if key != "to"},
    {**REQUEST, 1: "unknown"},
    {**REQUEST, "dimension_filters": {}},
    {**REQUEST, "chart_order": {}},
    {**REQUEST, "source_id": ""},
    {**REQUEST, "metric": " daily_sales"},
    {**REQUEST, "measure": 1},
    {**REQUEST, "timezone": "UTC"},
    {**REQUEST, "timezone": None},
    {**REQUEST, "grain": "daily"},
    {**REQUEST, "grain": []},
    {**REQUEST, "view": "sum"},
    {**REQUEST, "view": "presentation"},
    {**REQUEST, "view": []},
    {**REQUEST, "from": "2024-02-30"},
    {**REQUEST, "from": "2024-3-31"},
    {**REQUEST, "from": "2024-03-31T00:00:00Z"},
    {**REQUEST, "from": "2024-04-01"},
    {**REQUEST, "to": None},
    {**REQUEST, "view": "rank"},
    {**REQUEST, "dimension": "tier"},
    {**REQUEST, "dimension": []},
    {**REQUEST, "top": None},
    {**REQUEST, "view": "rank", "dimension": "product", "top": True},
    {**REQUEST, "view": "rank", "dimension": "product", "top": 1.0},
    {**REQUEST, "view": "rank", "dimension": "product", "top": "1"},
    {**REQUEST, "view": "rank", "dimension": "product", "top": 0},
])
def test_invalid_requests_are_rejected_before_consulting_metadata(request_data):
    with pytest.raises(ValueError) as error:
        build_query_order_candidate(
            request_data, capabilities=[GOLD], order_schema=unexpected_call, prepare=unexpected_call,
        )
    assert type(error.value) is ValueError


def test_prepare_enforces_dev_rank_limit_and_explicit_null_is_unbounded():
    capability = replace(GOLD, view="rank", dimension="product", chart="bar", x="product")
    request = dict(REQUEST, view="rank", dimension="product", top=None)
    assert build(request, capability).query["chart_order"]["top"] is None
    with pytest.raises(ValueError, match="1–20"):
        build(dict(request, top=21), capability)


def test_dev_schema_must_advertise_the_capability_before_prepare():
    schema = stub_schema(replace(GOLD, measure="item_rows"))
    with pytest.raises(UnsupportedQuery, match="Dev order schema"):
        build_query_order_candidate(
            REQUEST, capabilities=[GOLD], order_schema=lambda metric: schema, prepare=unexpected_call,
        )


@pytest.mark.parametrize("field", ["grain", "to", "period", "x", "top"])
def test_prepare_cannot_silently_change_scope(field):
    capability = replace(GOLD, view="rank", dimension="product", chart="bar", x="product")
    request = dict(REQUEST, view="rank", dimension="product", top=1)
    original = deepcopy(request)

    def prepare(query):
        order = query["chart_order"]
        if field == "period":
            order["period"]["to"] = "2024-04-01"
        elif field in ("x", "top"):
            order[field] = "country" if field == "x" else True
        elif field == "to":
            query[field] = "2024-04-01"
        else:
            query[field] = "week"
        return stub_prepare(query)

    with pytest.raises(ValueError, match="changed the requested scope or chart order"):
        build(request, capability, prepare=prepare)
    assert request == original


DAY = Dimension("observed.day", "Observation day", "time")
HOUR = Dimension("observed.hour", "Observation hour", "time")
REGION = Dimension("market.region", "Region", "category")
CHANNEL = Dimension("traffic-channel", "Traffic channel", "category")
VISITS = Measure("visit_count", "Visits", "visits", True)
CLICKS = Measure("click_count", "Clicks", "clicks", True)
DURATION = Measure("mean_duration", "Average duration", "seconds", False)
REGISTERED = RegisteredQueryCapability(
    "traffic.overview",
    "Traffic overview",
    (DAY, REGION, CHANNEL, HOUR),
    (VISITS, CLICKS, DURATION),
    "Asia/Seoul",
    allowed_filter_values={REGION.id: ("Seoul", "Busan"), CHANNEL.id: ("Organic",)},
)


def test_presentation_defaults_use_registered_metadata():
    plan = build_presentation_plan({}, REGISTERED)

    assert plan == PresentationPlan(
        dimensions=(DAY,), measures=(VISITS,), chart="line", top=8, start=None, end=None,
        timezone="Asia/Seoul", filters=(), metric="traffic.overview", label="Traffic overview",
    )
    with pytest.raises(FrozenInstanceError):
        plan.chart = "table"


@pytest.mark.parametrize(("axes", "metrics", "expected"), [
    ((DAY,), (VISITS, DURATION), "line"),
    ((REGION,), (DURATION, CLICKS), "bar"),
    ((REGION, DAY), (CLICKS, VISITS), "stacked_bar"),
    ((DAY, REGION), (VISITS, DURATION), "heatmap"),
    ((REGION, CHANNEL), (VISITS, CLICKS), "heatmap"),
    ((DAY, HOUR), (VISITS,), "heatmap"),
])
def test_presentation_auto_chart_depends_on_axes_and_stacking_safety(axes, metrics, expected):
    plan = build_presentation_plan({
        "dimensions": [axis.id for axis in axes],
        "measures": [metric.id for metric in metrics],
    }, REGISTERED)

    assert plan.chart == expected
    assert plan.dimensions == ((DAY, REGION) if expected == "stacked_bar" else axes)
    assert plan.measures == metrics


@pytest.mark.parametrize(("message", "axes", "expected"), [
    ("Show visits as a table.", [DAY.id], "table"),
    ("날짜별 방문 횟수를 막대로 보여줘", [DAY.id], "bar"),
    ("Show visits as a BAR chart!", [DAY.id], "bar"),
    ("Show visits as a stacked bar chart.", [REGION.id, CHANNEL.id], "stacked_bar"),
    ("날짜와 지역별로 히트맵으로 보여줘", [DAY.id, REGION.id], "heatmap"),
    ("Show visits as a LINE chart.", [DAY.id], "line"),
    ("waterline chart notes", [REGION.id], "bar"),
    ("Compare by product line", [REGION.id], "bar"),
    ("", [DAY.id], "line"),
])
def test_only_original_user_chart_aliases_can_override_auto(message, axes, expected):
    plan = build_presentation_plan({
        "text": message, "dimensions": axes, "chart": {"type": "arbitrary-model-output"},
    }, REGISTERED)

    assert plan.chart == expected


def test_bar_order_ranks_categories_and_keeps_the_time_axis_ascending():
    time_bar = build_presentation_plan({"text": "날짜별로 막대로 보여줘"}, REGISTERED)
    category_bar = build_presentation_plan({"dimensions": [REGION.id]}, REGISTERED)

    assert build_chart_order(time_bar)["sort"] == "asc"
    assert build_chart_order(category_bar)["sort"] == "desc"


@pytest.mark.parametrize(("message", "axes", "measures"), [
    ("Show a heatmap", [DAY.id], [VISITS.id]),
    ("Show a line chart", [DAY.id, REGION.id], [VISITS.id]),
    ("Show a stacked bar chart", [DAY.id, REGION.id], [VISITS.id, DURATION.id]),
])
def test_explicit_chart_must_match_axes_and_measure_semantics(message, axes, measures):
    with pytest.raises(UnsupportedQuery, match="incompatible"):
        build_presentation_plan({"text": message, "dimensions": axes, "measures": measures}, REGISTERED)


def test_chart_order_and_schema_derive_from_validated_plan_and_keep_filter_labels():
    request = {
        "metric": REGISTERED.metric,
        "dimensions": [DAY.id],
        "measures": [DURATION.id, VISITS.id],
        "text": "표로 보여줘",
        "chart": "line",
        "start": "2024-02-29",
        "end": "2024-03-31",
        "timezone": REGISTERED.timezone,
        "top": 10,
        "filters": {CHANNEL.id: "Organic", REGION.id: "Seoul"},
    }
    original = deepcopy(request)
    plan = build_presentation_plan(request, REGISTERED)
    order = build_chart_order(plan)
    schema = build_chart_schema(plan)

    assert request == original
    assert plan.filters == ((REGION.id, "Seoul"), (CHANNEL.id, "Organic"))
    assert plan.filter_labels == ((REGION.id, "Region"), (CHANNEL.id, "Traffic channel"))
    assert order == {
        "chart": "table",
        "dimensions": [DAY.id],
        "measures": [DURATION.id, VISITS.id],
        "sort": "asc",
        "top": 10,
        "period": {"from": request["start"], "to": request["end"]},
        "timezone": REGISTERED.timezone,
        "filters": request["filters"],
    }
    assert schema == {"oneOf": [{
        "type": "object",
        "properties": {key: {"const": value} for key, value in order.items()},
        "required": list(order),
        "additionalProperties": False,
    }]}
    order["measures"].append("extra")
    order["filters"].clear()
    assert build_chart_schema(plan) == schema


@pytest.mark.parametrize("request_data", [
    {"metric": "other"},
    {"timezone": "UTC"},
    {"dimensions": DAY.id},
    {"dimensions": []},
    {"dimensions": [DAY.id, REGION.id, CHANNEL.id]},
    {"dimensions": [DAY.id, DAY.id]},
    {"dimensions": ["unknown"]},
    {"measures": [VISITS.id, VISITS.id]},
    {"measures": ["date_trunc(day)"]},
    {"from": "2024-01-01", "start": "2024-01-01", "end": "2024-01-31"},
    {"start": "2024-01-31"},
    {"end": "2024-01-31"},
    {"start": "2024-02-30", "end": "2024-03-01"},
    {"start": "2024-03-01", "end": "2024-02-29"},
    {"start": "2024-03-01T00:00:00+09:00", "end": "2024-03-02"},
    {"filters": []},
    {"filters": {DAY.id: "2024-03-01"}},
    {"filters": {REGION.id: "seoul"}},
    {"filters": {REGION.id: ["Seoul"]}},
    {"top": True},
    {"top": 0},
    {"top": 11},
    {"top": "8"},
    {"top": None},
    {"text": ["show a table"]},
    {"text": "Show a line chart or a bar chart"},
])
def test_invalid_presentation_request_is_rejected(request_data):
    with pytest.raises(ValueError):
        build_presentation_plan(request_data, REGISTERED)


def test_presentation_caps_measures_independently_of_capability_size():
    registered = replace(REGISTERED, measures=tuple(
        Measure(f"measure_{index}", f"Measure {index}", "count", True) for index in range(5)
    ))
    ids = [measure.id for measure in registered.measures]

    assert len(build_presentation_plan({"measures": ids[:4], "top": 1}, registered).measures) == 4
    with pytest.raises(ValueError, match="at most 4 measures"):
        build_presentation_plan({"measures": ids}, registered)


def test_registered_metadata_is_frozen_and_snapshots_filter_values():
    allowed = {REGION.id: ["Seoul"]}
    capability = replace(REGISTERED, allowed_filter_values=allowed)
    allowed[REGION.id].append("Busan")

    with pytest.raises(FrozenInstanceError):
        REGION.kind = "time"
    with pytest.raises(FrozenInstanceError):
        VISITS.additive = False
    with pytest.raises(UnsupportedQuery, match="allowed values"):
        build_presentation_plan({"filters": {REGION.id: "Busan"}}, capability)

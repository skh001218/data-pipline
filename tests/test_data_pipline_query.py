from copy import deepcopy
from dataclasses import replace

import pytest

from nl_mart.data_pipline_query import (
    QueryCapability,
    UnsupportedQuery,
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

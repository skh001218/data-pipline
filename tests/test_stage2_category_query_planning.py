import json
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from nl_mart.data_pipline_query import Dimension, Measure, RegisteredQueryCapability
from nl_mart.offline_adapter import BackendError, Failure, FormatError, RawResponse, ScriptedAdapter
from nl_mart.registered_chart_query import ChartQueryCard, PublishedQueryCapability, RegisteredChartQuery
from nl_mart.stage2_query import ReleaseIdentity, SlackQueryContext
from nl_mart.stage2_query_planning import plan_stage2_chart_query


CAPABILITY = RegisteredQueryCapability(
    "sales.orders", "주문",
    (Dimension("day", "날짜", "time"), Dimension("region", "지역", "category"),
     Dimension("channel", "판매 채널", "category")),
    (Measure("orders", "주문 수", "건", True), Measure("buyers", "고유 구매자", "명", False)),
    "Asia/Seoul", {"channel": ("private-publication-filter",)},
)
SLOTS = {
    "metric": CAPABILITY.metric, "start": "2026-12-01", "end": "2026-12-07",
    "dimensions": ["region"], "measures": ["orders", "buyers"],
}


def scripted(payload):
    return ScriptedAdapter([RawResponse(json.dumps(payload))])


@pytest.mark.parametrize("text, slots", [
    ("  2026년 12월 1일부터 7일까지 지역별 주문 수와 고유 구매자를 보여 주세요.  ", SLOTS),
    ("지역과 날짜별 주문 수를 보여 주세요.",
     {**SLOTS, "start": None, "end": None, "dimensions": ["region", "day"], "measures": ["orders"]}),
])
def test_extracts_slots_with_only_authorized_labels_ids_and_original_request(text, slots):
    adapter = scripted(slots)

    assert plan_stage2_chart_query(text, adapter, capability=CAPABILITY) == slots

    (request,) = adapter.requests
    assert request.repair_for is None
    prompt = json.loads(request.prompt)
    assert set(prompt) == {"task", "registered_metric", "registered_dimensions", "registered_measures",
                           "output", "request"}
    assert prompt["registered_metric"] == {"id": "sales.orders", "label": "주문"}
    assert prompt["registered_dimensions"] == [
        {"id": "day", "label": "날짜"}, {"id": "region", "label": "지역"},
        {"id": "channel", "label": "판매 채널"},
    ]
    assert prompt["registered_measures"] == [{"id": "orders", "label": "주문 수"},
                                             {"id": "buyers", "label": "고유 구매자"}]
    assert set(prompt["output"]) == set(SLOTS)
    assert prompt["request"] == text
    assert "private-publication-filter" not in request.prompt


@pytest.mark.parametrize("payload", [
    {},
    {key: value for key, value in SLOTS.items() if key != "end"},
    {**SLOTS, "metric": "sales.revenue"},
    {**SLOTS, "chart": "bar"},
    {**SLOTS, "text": "Show as a bar chart"},
    {**SLOTS, "filters": {"channel": "private-publication-filter"}},
    {**SLOTS, "dimensions": "region"},
    {**SLOTS, "dimensions": []},
    {**SLOTS, "dimensions": ["day", "region", "channel"]},
    {**SLOTS, "dimensions": ["region", "region"]},
    {**SLOTS, "dimensions": ["city"]},
    {**SLOTS, "dimensions": ["orders"]},
    {**SLOTS, "dimensions": [{"id": "region"}]},
    {**SLOTS, "measures": []},
    {**SLOTS, "measures": ["orders", "orders"]},
    {**SLOTS, "measures": ["net_revenue"]},
    {**SLOTS, "measures": ["day"]},
    {**SLOTS, "measures": [True]},
    {**SLOTS, "start": None},
    {**SLOTS, "end": None},
    {**SLOTS, "start": "2026-12-1"},
    {**SLOTS, "start": "2026-11-31"},
    {**SLOTS, "end": "2026-11-30"},
])
def test_rejects_invalid_slots_without_repair(payload):
    adapter = scripted(payload)

    assert plan_stage2_chart_query("지역별 주문 수", adapter, capability=CAPABILITY) == Failure(
        FormatError.SCHEMA_MISMATCH,
    )
    assert len(adapter.requests) == 1


@pytest.mark.parametrize("outcome, reason", [
    (RawResponse('{"start":null,"start":null}'), FormatError.INVALID_JSON),
    (RawResponse("```json\n{}\n```"), FormatError.INVALID_JSON),
    (BackendError.TIMEOUT, BackendError.TIMEOUT),
])
def test_preserves_parser_and_backend_failures(outcome, reason):
    adapter = ScriptedAdapter([outcome])

    assert plan_stage2_chart_query("지역별 주문 수", adapter, capability=CAPABILITY) == Failure(reason)
    assert len(adapter.requests) == 1


def test_rejects_blank_request_without_calling_adapter():
    adapter = ScriptedAdapter([])

    assert plan_stage2_chart_query(" ", adapter, capability=CAPABILITY) == Failure(FormatError.SCHEMA_MISMATCH)
    assert adapter.requests == ()


@pytest.mark.parametrize("text, expected_chart", [
    ("지역별 주문 수를 보여 주세요.", "bar"),
    ("지역별 주문 수를 표로 보여 주세요.", "table"),
])
def test_original_text_controls_explicit_chart_at_prepare(text, expected_chart):
    payload = {**SLOTS, "start": None, "end": None, "measures": ["orders"]}
    slots = plan_stage2_chart_query(text, scripted(payload), capability=CAPABILITY)
    assert slots == payload
    release = ReleaseIdentity(1, "fixture-release", "a" * 64)
    published = PublishedQueryCapability(CAPABILITY, release, datetime(2026, 12, 8, tzinfo=UTC))
    read_rows, send = Mock(), Mock()
    query = RegisteredChartQuery(
        lookup=lambda metric: published if metric == CAPABILITY.metric else None,
        read_committed=lambda metric: release,
        can_read=lambda context, plan: True,
        read_rows=read_rows, send=send, font_path="unused",
    )

    card = query.prepare(SlackQueryContext("user", "channel", "thread"), slots, user_text=text)

    assert isinstance(card, ChartQueryCard)
    assert card.chart == expected_chart
    read_rows.assert_not_called()
    send.assert_not_called()

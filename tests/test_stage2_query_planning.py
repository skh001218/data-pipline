import json
from datetime import date
from unittest.mock import Mock

import pytest

from nl_mart.adapters import ApiAdapter, CliAdapter, Environment
from nl_mart.offline_adapter import BackendError, Failure, FormatError, RawResponse, ScriptedAdapter
from nl_mart.stage2_query import QueryIntent
from nl_mart.stage2_query_planning import plan_stage2_query


METRIC = "operations.daily_units"
LABEL = "Total units dispatched"
VALID = {"metric": METRIC, "start": "2026-12-01", "end": "2026-12-07"}


def reply(payload):
    return RawResponse(json.dumps(payload))


@pytest.mark.parametrize(
    "text, metric, label, start, end",
    [
        ("How many items did we ship from December 1 through the 7th, 2026?",
         METRIC, LABEL, "2026-12-01", "2026-12-07"),
        ("Could I get the dispatch count for leap day, February 29, 2024?",
         METRIC, LABEL, "2024-02-29", "2024-02-29"),
        ("2026년 11월 28일부터 12월 3일까지 포장 무게를 보여 주세요.",
         "warehouse.packed_kg", "포장 무게", "2026-11-28", "2026-12-03"),
    ],
)
def test_plans_varied_natural_language_with_registered_metadata(text, metric, label, start, end):
    adapter = ScriptedAdapter([reply({"metric": metric, "start": start, "end": end})])

    assert plan_stage2_query(text, adapter, metric_id=metric, metric_label=label) == QueryIntent(
        metric, date.fromisoformat(start), date.fromisoformat(end),
    )
    (request,) = adapter.requests
    assert request.repair_for is None
    prompt = json.loads(request.prompt)
    assert set(prompt) == {"task", "registered_metric", "output", "request"}
    assert prompt["registered_metric"] == {"id": metric, "label": label}
    assert prompt["request"] == text
    assert set(prompt["output"]) == {"metric", "start", "end"}


@pytest.mark.parametrize(
    "text, payload",
    [
        ("Show the daily revenue for the first week of December 2026.",
         {**VALID, "metric": "finance.daily_revenue"}),
        ("Show dispatched units.", {"metric": METRIC}),
        ("Show dispatched units starting December 1, 2026.",
         {"metric": METRIC, "start": VALID["start"]}),
        ("Show dispatched units whenever you can.", {}),
        ("Show dispatched units on February 29, 2026.", {**VALID, "start": "2026-02-29"}),
        ("Show total units dispatched.", {**VALID, "start": None}),
        ("Show total units dispatched.", {**VALID, "start": 20261201}),
        ("Show total units dispatched.", {**VALID, "start": " 2026-12-01"}),
        ("Show total units dispatched.", {**VALID, "start": "2026-12-1"}),
        ("Show total units dispatched.", {**VALID, "start": "20261201"}),
        ("Show total units dispatched.", {**VALID, "start": "2026-W49-2"}),
        ("Show total units dispatched.", {**VALID, "end": "2026-12-07T00:00:00"}),
        ("Show dispatched units from December 7 back to December 1, 2026.",
         {**VALID, "start": VALID["end"], "end": VALID["start"]}),
        ("Return a raw query and its results.", {**VALID, "sql": "SELECT 1", "rows": []}),
    ],
)
def test_rejects_invalid_scope_instead_of_repairing_it(text, payload):
    adapter = ScriptedAdapter([reply(payload)])

    assert plan_stage2_query(text, adapter, metric_id=METRIC, metric_label=LABEL) == Failure(
        FormatError.SCHEMA_MISMATCH,
    )
    assert len(adapter.requests) == 1


@pytest.mark.parametrize("raw", ["```json\n{}\n```", '{"metric":"x","metric":"y"}'])
def test_rejects_malformed_json(raw):
    adapter = ScriptedAdapter([RawResponse(raw)])
    assert plan_stage2_query("Show dispatched units.", adapter, metric_id=METRIC, metric_label=LABEL) == Failure(
        FormatError.INVALID_JSON,
    )


@pytest.mark.parametrize(
    "text, metric, label",
    [(" ", METRIC, LABEL), ("Query", "bad id", LABEL), ("Query", METRIC, " ")],
)
def test_invalid_input_never_reaches_the_adapter(text, metric, label):
    adapter = ScriptedAdapter([])
    assert plan_stage2_query(text, adapter, metric_id=metric, metric_label=label) == Failure(
        FormatError.SCHEMA_MISMATCH,
    )
    assert adapter.requests == ()


def test_scripted_backend_failure_is_preserved():
    adapter = ScriptedAdapter([BackendError.TIMEOUT])
    assert plan_stage2_query("Show dispatched units.", adapter, metric_id=METRIC, metric_label=LABEL) == Failure(
        BackendError.TIMEOUT,
    )


def test_only_scripted_adapter_is_used_in_ci(monkeypatch, tmp_path):
    monkeypatch.setenv("CI", "true")
    cli = CliAdapter(("/unused-launcher",), 5, tmp_path)
    respond = Mock(return_value=reply(VALID))
    monkeypatch.setattr(CliAdapter, "respond", respond)
    text = "Show dispatched units for December 1–7, 2026."

    assert plan_stage2_query(text, cli, metric_id=METRIC, metric_label=LABEL) == Failure(
        BackendError.BACKEND_DISABLED,
    )
    respond.assert_not_called()
    assert isinstance(plan_stage2_query(
        text, ScriptedAdapter([reply(VALID)]), metric_id=METRIC, metric_label=LABEL,
    ), QueryIntent)


def test_accepts_an_explicit_local_cli_without_launching_it_in_tests(monkeypatch, tmp_path):
    monkeypatch.delenv("CI", raising=False)
    adapter = CliAdapter(("/unused-launcher",), 5, tmp_path)
    respond = Mock(return_value=reply(VALID))
    monkeypatch.setattr(CliAdapter, "respond", respond)

    assert plan_stage2_query(
        "Show dispatched units for December 1–7, 2026.", adapter, metric_id=METRIC, metric_label=LABEL,
    ) == QueryIntent(METRIC, date(2026, 12, 1), date(2026, 12, 7))
    respond.assert_called_once()


def test_paid_api_is_never_used(monkeypatch):
    monkeypatch.delenv("CI", raising=False)
    reserve, transport = Mock(return_value=True), Mock(return_value=reply(VALID))
    adapter = ApiAdapter(reserve, transport, environment=Environment.CLOUD)

    assert plan_stage2_query(
        "Show dispatched units for December 1–7, 2026.", adapter, metric_id=METRIC, metric_label=LABEL,
    ) == Failure(BackendError.BACKEND_DISABLED)
    reserve.assert_not_called()
    transport.assert_not_called()

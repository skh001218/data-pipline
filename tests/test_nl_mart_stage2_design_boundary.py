import json
import sys
from dataclasses import replace

import pytest

from nl_mart.adapters import CliAdapter
from nl_mart.data_pipline_design import DataPipelineDesign, DesignContext, DesignReview, DesignTurn
from nl_mart.draft_validation import Catalog, Measure
from nl_mart.offline_adapter import BackendError, DraftError, Failure, RawResponse, ScriptedAdapter
from nl_mart.planning import ApprovalCardInput, Example, PlanningScope
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.source_scope import ConnectedSource, ScopeDecision


CONTEXT = DesignContext("fixture-user", "fixture-channel", "shop", ("public.orders",), thread_id="thread-a")
SOURCE = ConnectedSource("shop", "Fixture shop", (("public.orders", ("id", "at")),), 7)
REQUEST = "일별 주문 수"
MART = {"name": "daily_orders", "op": "aggregate", "measures": ["event_count"], "grains": ["day"]}
RESPONSE = {"route": "operator", "interpretation": REQUEST, "marts": [MART], "definitions": {}}
ROWS = ("2000-01-01: 2", "2000-01-02: 3")
CONFIRM = {"example_calculation": "confirm"}
LAUNCHER = """
import json
import sys

trace, response = sys.argv[1:]
request = json.load(sys.stdin)
with open(trace, "a", encoding="utf-8") as handle:
    handle.write(json.dumps(request) + "\\n")
draft = json.loads(response)
if request["repair_for"] is None:
    draft["marts"][0]["measures"] = ["unregistered_measure"]
print(json.dumps(draft))
"""


def build_design(adapter, *, snapshot=lambda _: SOURCE, write_usage=lambda _: None):
    catalog = Catalog(
        {
            "contract_version": 2,
            "source_id": "shop",
            "connection": {"kind": "postgres", "secret_ref": "FIXTURE_SECRET_REF", "read_from": "replica_or_cdc"},
            "tables": {"orders": {"role": "event_stream", "key": "id", "time": "at", "capture": "cdc"}},
        },
        {"orders": {"id": "int", "at": "timestamp"}},
        {"event_count": Measure("count", "orders", "id")},
        {},
    )
    scope = PlanningScope(catalog, frozenset({"aggregate"}), examples=(Example(MART, {}, {}, ROWS),))
    return DataPipelineDesign(
        gate=SlackUserGate(
            allowed_channels=(CONTEXT.channel_id,),
            read_permission=lambda _: CurrentPermission(Permission.QUERY_CREATE, True),
            write_usage=write_usage,
        ),
        snapshot=snapshot,
        load_scope=lambda _: scope,
        adapter=adapter,
        explorer_url="https://explorer.fixture.test/",
    )


@pytest.fixture
def cli_design(tmp_path):
    trace = tmp_path / "requests.jsonl"
    command = (sys.executable, "-I", "-B", "-c", LAUNCHER, str(trace), json.dumps(RESPONSE))
    return build_design(CliAdapter(command, 2, tmp_path)), trace


@pytest.mark.skipif(sys.platform != "linux", reason="CLI process supervision uses Linux /proc")
def test_local_cli_draft_uses_shared_source_and_review_validation(cli_design, monkeypatch):
    monkeypatch.delenv("CI", raising=False)
    design, trace = cli_design

    denied = design.start(REQUEST, context=replace(CONTEXT, source_id=None))
    assert isinstance(denied.detail, ScopeDecision)
    assert not trace.exists()

    review = design.start(REQUEST, context=CONTEXT)
    assert isinstance(review.detail, DesignReview) and review.detail.kind == "examples"
    assert review.detail.examples == ROWS
    assert review.continuation is not None
    approved = design.follow_up(review.continuation, CONFIRM, context=CONTEXT)
    assert isinstance(approved.detail, ApprovalCardInput)
    assert json.loads(approved.detail.settings_json)["marts"] == [MART]

    requests = [json.loads(line) for line in trace.read_text(encoding="utf-8").splitlines()]
    assert [request["repair_for"] for request in requests] == [None, DraftError.DATA_UNAVAILABLE]
    assert all(json.loads(request["prompt"])["request"] == REQUEST for request in requests)


def test_ci_disallows_cli_before_launch(cli_design, monkeypatch):
    monkeypatch.setenv("CI", "true")
    design, trace = cli_design

    result = design.start(REQUEST, context=CONTEXT)

    assert result.detail == Failure(BackendError.BACKEND_DISABLED)
    assert result.continuation is None
    assert not trace.exists()


def test_continuation_requires_the_issuing_thread():
    design = build_design(ScriptedAdapter([RawResponse(json.dumps(RESPONSE))]))
    review = design.start(REQUEST, context=CONTEXT)
    assert review.continuation is not None

    for thread_id in ("thread-b", None):
        denied = design.follow_up(review.continuation, CONFIRM, context=replace(CONTEXT, thread_id=thread_id))
        assert isinstance(denied.detail, ScopeDecision)
        assert denied.continuation is None

    approved = design.follow_up(review.continuation, CONFIRM, context=CONTEXT)
    assert isinstance(approved.detail, ApprovalCardInput)


def test_validated_turn_keeps_the_verified_revision_if_source_changes_before_return():
    current = SOURCE
    revise_on_return = False

    def change_source_after_validation(_):
        nonlocal current
        if revise_on_return:
            current = replace(current, version=current.version + 1)

    design = build_design(
        ScriptedAdapter([RawResponse(json.dumps(RESPONSE))]),
        snapshot=lambda _: current,
        write_usage=change_source_after_validation,
    )
    review = design.start(REQUEST, context=CONTEXT)
    assert review.continuation is not None
    assert review.source_version is None
    revise_on_return = True

    approved = design.follow_up(review.continuation, CONFIRM, context=CONTEXT)

    assert isinstance(approved.detail, ApprovalCardInput)
    assert current.version == SOURCE.version + 1
    assert approved.source_version == SOURCE.version
    assert approved.model_output() == {"status": "draft_validated"}
    assert approved == DesignTurn(approved.detail)


@pytest.mark.parametrize("field", ["channel_id", "thread_id", "user_id"])
def test_design_context_rejects_nul_in_actor_ids(field):
    context = replace(CONTEXT, thread_id=None)
    with pytest.raises(ValueError, match="NUL"):
        replace(context, **{field: "fixture\0thread-a"})

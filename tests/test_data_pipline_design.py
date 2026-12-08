import json
from dataclasses import replace
from unittest.mock import Mock

import pytest

from nl_mart.data_pipline_design import DataPipelineDesign, DesignContext, DesignReview
from nl_mart.draft_validation import Catalog, Measure
from nl_mart.offline_adapter import DraftError, Failure, FormatError, RawResponse, ScriptedAdapter
from nl_mart.planning import ApprovalCardInput, Example, PlanningScope, ProfileQuestion, Question
from nl_mart.slack_user_gate import CurrentPermission, Denial, DenialReason, Permission, RequestKind, SlackUserGate
from nl_mart.source_scope import ConnectedSource, ScopeDecision


CONTEXT = DesignContext("fixture-user", "fixture-channel", "shop", ("public.orders",))
SOURCE = ConnectedSource("shop", "Fixture shop", (("public.orders", ("id", "at", "private", "segment")),), 1)
REQUEST = "일별 주문 이벤트 수"
MART = {"name": "daily_orders", "op": "aggregate", "measures": ["event_count"], "grains": ["day"]}
ROWS = ("SYNTHETIC_ROW_A 17", "SYNTHETIC_ROW_B 23")
PROFILE_ANSWER = {"missing_segment": "unknown"}


def response(mart=MART, **extra):
    return RawResponse(json.dumps({
        "route": "operator", "interpretation": REQUEST, "marts": [mart], "definitions": {}, **extra,
    }))


@pytest.fixture
def build_design():
    def build(*outcomes):
        catalog = Catalog(
            source_config={
                "contract_version": 2,
                "source_id": "shop",
                "connection": {
                    "kind": "postgres", "secret_ref": "FIXTURE_SECRET_REF", "read_from": "replica_or_cdc",
                },
                "tables": {"orders": {
                    "role": "event_stream", "key": "id", "time": "at",
                    "capture": "cdc", "pii": {"private": "keep"},
                }},
            },
            columns={
                "orders": {col: "text" for col in ("id", "at", "private", "segment", "stale_column")},
                "hidden_table": {"hidden_column": "text"},
            },
            measures={
                "event_count": Measure("count", "orders", "id"),
                "stale_count": Measure("count", "orders", "stale_column"),
            },
            events={},
        )
        scope = PlanningScope(
            catalog, frozenset({"aggregate"}),
            profiles=(ProfileQuestion("orders", "segment", "null_rate", 0.09,
                                      Question("missing_segment", "결측을 어떻게 처리할까요?", ("unknown",))),),
            examples=(Example(MART, {}, PROFILE_ANSWER, ROWS),),
        )
        permission = Mock(return_value=CurrentPermission(Permission.QUERY_CREATE, True))
        usage = Mock()
        snapshot = Mock(return_value=SOURCE)
        load_scope = Mock(return_value=scope)
        adapter = ScriptedAdapter(outcomes)
        design = DataPipelineDesign(
            gate=SlackUserGate(
                allowed_channels=(CONTEXT.channel_id, "other-allowed-channel"),
                read_permission=permission, write_usage=usage,
            ),
            snapshot=snapshot, load_scope=load_scope, adapter=adapter, explorer_url="https://explorer.fixture.test/",
        )
        return design, adapter, snapshot, load_scope, permission, usage

    return build


@pytest.mark.parametrize("bare", ["", "마트 만들어 줘!", "마트 생성해 주세요", "Please create a data mart."])
def test_clarifies_before_model_and_validates_after_human_review(build_design, bare):
    design, adapter, _, load_scope, _, usage = build_design(response())
    topic = design.start(bare, context=CONTEXT)
    assert isinstance(topic.detail, Question) and topic.detail.key == "topic_metric"
    assert topic.model_output() == {"status": "clarification_required"}
    assert not adapter.requests
    load_scope.assert_not_called()

    profile = design.follow_up(topic.continuation, REQUEST, context=CONTEXT)
    assert isinstance(profile.detail, DesignReview) and profile.detail.kind == "profile"
    load_scope.assert_called_once_with(SOURCE)
    examples = design.follow_up(profile.continuation, PROFILE_ANSWER, context=CONTEXT)
    assert isinstance(examples.detail, DesignReview) and examples.detail.examples == ROWS
    invalid = design.follow_up(examples.continuation, {"example_calculation": "approve"}, context=CONTEXT)
    assert invalid.detail.invalid_answer
    draft = design.follow_up(invalid.continuation, {"example_calculation": "confirm"}, context=CONTEXT)
    assert isinstance(draft.detail, ApprovalCardInput)
    assert json.loads(draft.detail.settings_json)["marts"] == [MART]
    assert draft.detail.example_rows == ROWS
    assert draft.continuation is None
    assert all(call.args[0].kind is RequestKind.CREATE for call in usage.call_args_list)

    (request,) = adapter.requests
    prompt = json.loads(request.prompt)
    assert prompt["request"] == REQUEST
    assert prompt["schema"]["tables"]["orders"]["columns"] == {"id": "text", "at": "text", "segment": "text"}
    assert prompt["schema"]["measures"] == ["event_count"]
    assert not set(prompt) & {"tools", "card_id", "approval", "execution"}
    assert profile.model_output() == examples.model_output() == invalid.model_output() == {"status": "review_required"}
    assert draft.model_output() == {"status": "draft_validated"}
    model_text = request.prompt + json.dumps([turn.model_output() for turn in (topic, profile, examples, invalid, draft)])
    for private in (
        *ROWS, "FIXTURE_SECRET_REF", "hidden_table", "stale_column", CONTEXT.user_id, CONTEXT.channel_id,
        topic.continuation, profile.continuation, examples.continuation, invalid.continuation,
    ):
        assert private not in model_text


@pytest.mark.parametrize(("channel", "permission", "reason"), [
    ("outside", CurrentPermission(Permission.QUERY_CREATE, True), DenialReason.OUTSIDE_CHANNEL),
    (CONTEXT.channel_id, None, DenialReason.UNREGISTERED),
    (CONTEXT.channel_id, CurrentPermission(Permission.QUERY_CREATE, False), DenialReason.SUSPENDED),
    (CONTEXT.channel_id, CurrentPermission(Permission.QUERY, True), DenialReason.NO_PERMISSION),
])
def test_denied_actor_never_reaches_source_or_model(build_design, channel, permission, reason):
    design, adapter, snapshot, load_scope, read_permission, usage = build_design()
    read_permission.return_value = permission
    context = replace(CONTEXT, channel_id=channel)
    result = design.start(REQUEST, context=context)
    assert result.detail == Denial(reason)
    assert result.model_output() == {"status": "denied"}
    assert result.continuation is None
    snapshot.assert_not_called()
    load_scope.assert_not_called()
    assert not adapter.requests
    usage.assert_called_once()
    assert usage.call_args.args[0].reason is reason


@pytest.mark.parametrize(("context", "text", "looked_up"), [
    (replace(CONTEXT, source_id=None), REQUEST, False),
    (replace(CONTEXT, metrics=("registered_metric",)), REQUEST, False),
    (CONTEXT, "private.orders 조회", False),
    (CONTEXT, "host=fixture password=private", False),
    (replace(CONTEXT, relations=("public.unavailable",)), REQUEST, True),
])
def test_denied_source_never_reaches_catalog_or_model(build_design, context, text, looked_up):
    design, adapter, snapshot, load_scope, _, _ = build_design()
    result = design.start(text, context=context)
    assert isinstance(result.detail, ScopeDecision)
    assert result.model_output() == {"status": "denied"}
    assert result.continuation is None
    assert snapshot.called is looked_up
    load_scope.assert_not_called()
    assert not adapter.requests


@pytest.mark.parametrize("changed", ["source", "version", "relations", "columns"])
def test_topic_followup_rejects_stale_or_different_binding(build_design, changed):
    design, adapter, snapshot, load_scope, _, _ = build_design()
    topic = design.start("마트", context=CONTEXT)
    context = CONTEXT
    if changed == "source":
        context = replace(CONTEXT, source_id="warehouse")
        snapshot.return_value = replace(SOURCE, source_id="warehouse")
    elif changed == "version":
        snapshot.return_value = replace(SOURCE, version=2)
    elif changed == "relations":
        context = replace(CONTEXT, relations=("public.customers",))
        snapshot.return_value = replace(SOURCE, tables=(("public.customers", ("id",)),))
    else:
        snapshot.return_value = replace(SOURCE, tables=(("public.orders", ("id",)),))
    result = design.follow_up(topic.continuation, REQUEST, context=context)
    assert result.model_output() == {"status": "denied"}
    assert result.continuation is None
    load_scope.assert_not_called()
    assert not adapter.requests


def test_review_is_bound_to_actor_and_rechecks_permission_and_source(build_design):
    design, adapter, snapshot, load_scope, permission, _ = build_design(response())
    profile = design.start(REQUEST, context=CONTEXT)
    assert profile.detail.kind == "profile"
    snapshot.reset_mock()
    for context in (replace(CONTEXT, user_id="other-user"), replace(CONTEXT, channel_id="other-allowed-channel")):
        assert design.follow_up(profile.continuation, PROFILE_ANSWER, context=context).model_output() == {
            "status": "denied",
        }
    permission.return_value = CurrentPermission(Permission.QUERY, True)
    denied = design.follow_up(profile.continuation, PROFILE_ANSWER, context=CONTEXT)
    assert denied.detail == Denial(DenialReason.NO_PERMISSION)
    snapshot.assert_not_called()

    permission.return_value = CurrentPermission(Permission.QUERY_CREATE, True)
    examples = design.follow_up(profile.continuation, PROFILE_ANSWER, context=CONTEXT)
    assert examples.detail.kind == "examples"
    assert design.follow_up(profile.continuation, PROFILE_ANSWER, context=CONTEXT).continuation is None
    snapshot.return_value = replace(SOURCE, version=2)
    result = design.follow_up(examples.continuation, {"example_calculation": "confirm"}, context=CONTEXT)
    assert result.model_output() == {"status": "denied"}
    load_scope.assert_called_once_with(SOURCE)
    assert len(adapter.requests) == 1


def test_permission_revoked_during_catalog_load_blocks_model(build_design):
    design, adapter, _, load_scope, permission, _ = build_design()
    scope = load_scope.return_value

    def revoke(_):
        permission.return_value = CurrentPermission(Permission.QUERY, True)
        return scope

    load_scope.side_effect = revoke
    assert design.start(REQUEST, context=CONTEXT).detail == Denial(DenialReason.NO_PERMISSION)
    assert not adapter.requests


@pytest.mark.parametrize("change", ["source", "permission"])
def test_change_during_model_call_blocks_review_handoff(build_design, monkeypatch, change):
    design, adapter, snapshot, _, permission, _ = build_design(response())
    respond = adapter.respond

    def change_authority(request):
        if change == "source":
            snapshot.return_value = replace(SOURCE, version=2)
        else:
            permission.return_value = CurrentPermission(Permission.QUERY, True)
        return respond(request)

    monkeypatch.setattr(adapter, "respond", change_authority)
    result = design.start(REQUEST, context=CONTEXT)
    assert result.model_output() == {"status": "denied"}
    assert result.continuation is None
    assert len(adapter.requests) == 1


@pytest.mark.parametrize("mismatch", ["source", "table"])
def test_unbound_catalog_does_not_reach_model(build_design, mismatch):
    design, adapter, _, load_scope, _, _ = build_design()
    scope = load_scope.return_value
    config = scope.catalog.source_config
    if mismatch == "source":
        config["source_id"] = "warehouse"
    else:
        config["tables"]["returns"] = config["tables"]["orders"]
    result = design.start(REQUEST, context=CONTEXT)
    assert result.detail == Failure(DraftError.DATA_UNAVAILABLE)
    assert result.continuation is None
    assert not adapter.requests


@pytest.mark.parametrize(("outcome", "reason"), [
    (response({**MART, "measures": ["stale_count"]}), DraftError.DATA_UNAVAILABLE),
    (response(approve=True, card_id="MODEL_CARD_ID", execution_result="MODEL_RESULT"), FormatError.SCHEMA_MISMATCH),
    (response(route="sql", sql="SELECT 1"), DraftError.ROUTE_MISMATCH),
])
def test_model_proposal_cannot_expand_scope_approve_or_execute(build_design, outcome, reason):
    design, adapter, _, _, _, _ = build_design(*([outcome] * 3))
    result = design.start(REQUEST, context=CONTEXT)
    assert result.detail == Failure(reason)
    assert result.model_output() == {"status": "design_ended"}
    assert result.continuation is None
    assert [request.repair_for for request in adapter.requests] == [None, reason, reason]
    assert all("MODEL_CARD_ID" not in request.prompt and "MODEL_RESULT" not in request.prompt
               for request in adapter.requests)

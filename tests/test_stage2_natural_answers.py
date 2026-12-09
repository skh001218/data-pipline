"""Exercise the pinned Slack event handler and Stage 2 receiver without live services."""

import asyncio
from contextlib import nullcontext
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from db_explorer import stage2_silver
from db_explorer.stage2_source import SourceProvenance
from nl_mart import stage2_service
from nl_mart.data_pipline_design import DesignReview
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.planning import Question
from nl_mart.source_scope import ConnectedSource
from nl_mart.stage2_answer_text import parse_answer
from test_stage2_chart_gateway_delivery import POST_452, POST_CHARTS, SCOPE, SOURCE_ID, SUCCESSOR, binding_files
from test_stage2_public_gateway_renderer import BASE_SHA256, BOT_ID, BOT_USER, CREATE, PATCH, THREAD, SlackDouble


OVERLAY = Path(__file__).resolve().parents[1] / "examples/stage2-natural-answers"
OTHER_THREAD = "1796688000.000002"
CONFIRM = {"example_calculation": "confirm"}
EXAMPLES = DesignReview(
    "examples", (Question("example_calculation", "계산이 맞나요?", ("confirm", "revise")),), (), False,
)
REPLAY = Path(__file__).with_name("fixtures") / "stage2_game_category_replay.json"


@pytest.mark.parametrize("text", [
    "네", "yes", "확인했습니다", "맞아요?", "맞아요 하지만 수정해 주세요", "not correct",
    "confirm or revise", "> confirm", "“confirm”", "confirm\nrevise",
])
def test_unclear_confirmations_do_not_map(text):
    assert parse_answer(text, EXAMPLES) is None


def test_exact_options_must_match_all_current_questions():
    date = Question("date", "어떤 날짜를 쓸까요?", ("paid_at", "created_at"))
    status = Question("status", "어떤 상태를 쓸까요?", ("COMPLETED",))
    single = DesignReview("definitions", (date,), (), False)
    multiple = DesignReview("profile", (date, status), (), False)
    assert parse_answer("paid_at", single) == {"date": "paid_at"}
    assert parse_answer("Paid_at", single) is None
    assert parse_answer("paid_at 또는 created_at", single) is None
    assert parse_answer("paid_at", multiple) is None
    assert parse_answer('{"date":"paid_at"}', multiple, explicit=True) is None
    assert parse_answer('{"date":"paid_at","status":"CANCELED"}', multiple) is None
    assert parse_answer('{"date":"paid_at","status":"COMPLETED"}', multiple) == {
        "date": "paid_at", "status": "COMPLETED",
    }


def test_legacy_free_text_requires_the_answer_command():
    topic = Question("topic_metric", "어떤 지표를 만들까요?", ())
    assert parse_answer("일별 결제 합계", topic) is None
    assert parse_answer("일별 결제 합계", topic, explicit=True) == "일별 결제 합계"
    assert parse_answer('“topic_metric”: “일별 결제 합계”', topic, explicit=True) is None


def _pin_repo(path, pins):
    for line in pins.read_text().splitlines():
        expected, name = line.split()
        assert sha256((path / name).read_bytes()).hexdigest() == expected, name


def _load(name, path, monkeypatch):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def patched_gateway(tmp_path, monkeypatch):
    base = os.environ.get("STAGE2_NATURAL_RUNTIME")
    if not base:
        pytest.skip("set STAGE2_NATURAL_RUNTIME to the Dec09 sealed runtime")
    sealed = Path(base) / "repo"
    repo = tmp_path / "runtime" / "repo"
    local = repo / "gateway"
    local.mkdir(parents=True)
    original_stage2 = sealed / "gateway" / "elp_stage2.py"
    assert sha256(original_stage2.read_bytes()).hexdigest() == BASE_SHA256
    for name in ("elp_stage2.py", "elp_multiplex.py"):
        (local / name).write_bytes((sealed / "gateway" / name).read_bytes())
    (tmp_path / "stage2-operation.lock").touch()

    def apply(patch, *args, expected=0):
        result = subprocess.run(
            ["git", "apply", *args, str(patch)], cwd=repo, capture_output=True, text=True, timeout=10,
        )
        assert result.returncode == expected, result.stderr

    overlay = OVERLAY / "natural-answers.patch"
    apply(overlay, "--check", expected=1)
    apply(PATCH)
    assert sha256((local / original_stage2.name).read_bytes()).hexdigest() == POST_452
    apply(overlay, "--check", expected=1)
    apply(SUCCESSOR)
    _pin_repo(repo, OVERLAY / "upstream.sha256")
    assert sha256((local / original_stage2.name).read_bytes()).hexdigest() == POST_CHARTS
    apply(overlay, "--check")
    apply(overlay)
    _pin_repo(repo, OVERLAY / "expected.sha256")
    apply(overlay, "--reverse")
    _pin_repo(repo, OVERLAY / "upstream.sha256")
    apply(overlay)

    def port(name, **values):
        module = ModuleType(name)
        module.__dict__.update(values)
        monkeypatch.setitem(sys.modules, name, module)

    port("gateway", __path__=[])
    port("gateway.config", Platform=SimpleNamespace(SLACK="slack"))
    port("gateway.elp_standing_policy", small_talk=lambda _: False)
    port("gateway.platforms.event", MessageEvent=SimpleNamespace, MessageType=SimpleNamespace)
    port("gateway.session_identity", identity_of=lambda source: source.identity)
    port("gateway.session_authorities", authority_for_home=lambda *_: object())
    port("gateway.runtime_ownership", process_ownership=SimpleNamespace(owns=lambda _: True))
    port("bridge", Bridge=lambda *_, **__: SimpleNamespace(list_tools=lambda: []))
    port(
        "slack_publisher", Destination=lambda scope, thread: SimpleNamespace(scope=scope, thread=thread),
        TS=re.compile(r"[0-9]{10}\.[0-9]{6}"),
        matches=lambda pattern, value: isinstance(value, str) and pattern.fullmatch(value) is not None,
        obj=lambda value: value if isinstance(value, dict) else {},
        SlackPublisher=lambda *_, **__: SimpleNamespace(register_actions=lambda _: None),
    )
    boundary = _load("gateway.elp_turn_boundary", sealed / "gateway/elp_turn_boundary.py", monkeypatch)
    monkeypatch.setattr(boundary, "connect", lambda *_, **__: None)
    host = _load("gateway.elp_multiplex", local / "elp_multiplex.py", monkeypatch)
    monkeypatch.setattr(host, "_runtime_scope", lambda _: nullcontext())
    stage2 = _load("stage2_natural_gateway_fixture", local / "elp_stage2.py", monkeypatch)
    return host, stage2


class EventSlackDouble(SlackDouble):
    def __init__(self):
        super().__init__(SCOPE)
        self.events = {}
        self.sequence = 0

    def event(self, kind):
        def register(handler):
            self.events[kind] = handler
            return handler

        return register

    def command(self, _):
        return lambda handler: handler

    def files_upload_v2(self, **_):
        raise AssertionError("design replies must never upload a chart")

    def send(self, text, *, thread=THREAD, ts=None, user=SCOPE.user, channel=SCOPE.channel, team=SCOPE.workspace):
        self.sequence += 1
        event = {
            "type": "app_mention" if f"<@{BOT_USER}>" in text else "message",
            "user": user, "channel": channel, "text": text, "ts": ts or f"1796688002.{self.sequence:06d}",
        }
        if thread is not None:
            event["thread_ts"] = thread
        body = {"type": "event_callback", "api_app_id": SCOPE.app, "team_id": team, "event": event}
        asyncio.run(self.events[event["type"]](event, body))

    def section(self, thread=THREAD):
        channel, message, _ = self.posts[-1]
        assert (channel, message["thread_ts"]) == (SCOPE.channel, thread)
        return message["blocks"][0]["text"]["text"]


def _attach(host, route, tmp_path):
    slack = EventSlackDouble()
    home = tmp_path / "profile"
    identity = SimpleNamespace(
        multiplexed=True, transport_profile=host.PROFILE, runtime_profile=host.PROFILE,
        authorization_home=home, runtime_home=home,
    )
    seen = set()

    def duplicate(key):
        if key in seen:
            return True
        seen.add(key)
        return False

    adapter = SimpleNamespace(
        _app=slack, _running=True, _team_clients={SCOPE.workspace: slack},
        _team_bot_user_ids={SCOPE.workspace: BOT_USER}, _elp_authenticated_bot_ids={SCOPE.workspace: BOT_ID},
        _slack_allowed_channels=lambda: {SCOPE.channel}, _is_ignored_channel=lambda _: False,
        _workspace_event_id=lambda team, ts: (team, ts), _dedup=SimpleNamespace(is_duplicate=duplicate),
        build_source=lambda **values: SimpleNamespace(identity=identity, **values),
        handle_message=AsyncMock(),
    )
    authorize = Mock(return_value=True)
    adapters = {}
    runner = SimpleNamespace(
        config=SimpleNamespace(_runtime_profile_homes=[(host.PROFILE, home)]), _multiplex_on=lambda: True,
        _profile_adapters=adapters, _canonicalize=lambda source, **_: source.identity,
        _is_user_authorized_for_source=authorize,
    )
    host.attach(runner, SimpleNamespace(), SCOPE, bot_id=BOT_ID, bot_user=BOT_USER,
                client_factory=lambda _: slack, stage2=route)
    adapters[host.PROFILE] = {"slack": adapter}
    runner._register_elp_slack(adapter)
    return slack, adapter.handle_message, authorize


@pytest.fixture
def design_thread(patched_gateway, tmp_path, monkeypatch):
    host, gateway = patched_gateway
    design = json.loads(REPLAY.read_text())["design"]
    model = ScriptedAdapter([RawResponse(json.dumps(design["response"], ensure_ascii=False))])
    gold = Mock(side_effect=AssertionError("answer and card must never open Gold"))
    font = Path(os.environ["STAGE2_NATURAL_RUNTIME"]) / "fonts/NotoSansCJKkr-Regular.otf"
    authority = binding_files(
        gateway, tmp_path, monkeypatch, {"category_column": "product_type", "chart_font": str(font.resolve())},
        gold, model,
    )
    config = json.loads(authority.read_text())
    config["explorer_url"] = "https://explorer.fixture.invalid/"
    authority.write_text(json.dumps(config))
    current = stage2_service.Stage2Service._input(None)
    current.source.provenance = SourceProvenance(SOURCE_ID, 1, "d" * 64, "fixture-object", gateway.RELATION)
    columns = {"purchased_at": "timestamp with time zone", "paid_amount": "numeric(12,2)",
               "product_type": "text", "payment_status": "text"}

    def column(name):
        return {"name": name, "type_name": columns[name]}

    current.source.model_context = lambda: {
        "date_columns": [column("purchased_at")], "numeric_columns": [column("paid_amount")],
        "categorical_columns": [column("product_type"), column("payment_status")],
    }
    source = ConnectedSource(SOURCE_ID, "Fixture game", ((gateway.RELATION, tuple(columns)),), 1)
    monkeypatch.setattr(stage2_service, "connected_snapshot", lambda _, source_id: source if source_id == SOURCE_ID else None)
    monkeypatch.setattr(stage2_silver, "read_stage2_filter_choices", gateway.read_stage2_filter_choices)
    follow_design = Mock(side_effect=stage2_service.Stage2Service.follow_design)
    monkeypatch.setattr(stage2_service.Stage2Service, "follow_design", lambda *args: follow_design(*args))
    create = Mock(side_effect=AssertionError("answer must never publish"))
    monkeypatch.setattr(stage2_service.Stage2Service, "create", create)

    slack, general, authorize = _attach(host, gateway.build(SCOPE, authority), tmp_path)
    slack.send(f"<@{BOT_USER}> stage2 design {design['request']}", thread=None, ts=THREAD)
    assert "계산이 맞으면" in slack.section()
    assert "합성 예시" in slack.section()
    assert len(model.requests) == 1
    yield slack, general, follow_design, authorize, authority

    gold.assert_not_called()
    create.assert_not_called()
    assert len(model.requests) == 1


@pytest.mark.parametrize("text", [
    "네, 맞아요.", f"<@{BOT_USER}> Yes, that's correct.", f"계산이 맞습니다 <@{BOT_USER}>",
    '{"example_calculation":"confirm"}',
    'stage2 answer {"example_calculation":"confirm"}',
    f'<@{BOT_USER}> stage2 answer {{"example_calculation":"confirm"}}',
])
def test_same_thread_answer_reaches_actual_create_card(design_thread, text):
    slack, general, follow, _, _ = design_thread
    slack.send(text)
    follow.assert_called_once()
    assert follow.call_args.args[2] == CONFIRM
    assert follow.call_args.args[3].thread_id == THREAD
    assert "dm_daily_payment_by_product_type" in slack.section()
    assert "payment_status = COMPLETED" in slack.section()
    assert slack.posts[-1][1]["blocks"][1]["elements"][0]["action_id"] == CREATE
    general.assert_not_called()

    slack.send("맞아요")
    follow.assert_called_once()
    general.assert_awaited_once()


def test_invalid_replies_get_korean_guide_then_valid_retry(design_thread):
    slack, general, follow, _, _ = design_thread
    for text in (
        "네", "맞아요?", "아니요, 맞지 않아요", f"<@{BOT_USER}> <@U999> 맞아요",
        'stage2 answer {"example_calculation":', 'stage2 answer {“example_calculation”:“confirm”}',
        '{“example_calculation”:“confirm”}', '“example_calculation”: “confirm”', 'stage2 answer',
        'stage2 answer {"example_calculation":["confirm"]}',
        'stage2 answer {"example_calculation":"revise","example_calculation":"confirm"}',
        'stage2 answer {"wrong_key":"confirm"}', 'stage2 answer {"example_calculation":"maybe"}',
    ):
        slack.send(text)
        guide = slack.section()
        assert "네, 맞아요" in guide
        assert "곧은 큰따옴표" in guide
        assert 'stage2 answer {"example_calculation":"confirm"}' in guide
        assert len(slack.posts[-1][1]["blocks"]) == 1
    follow.assert_not_called()
    general.assert_not_called()

    slack.send("correct")
    follow.assert_called_once()
    assert "dm_daily_payment_by_product_type" in slack.section()


def test_cross_thread_root_actor_and_revoked_authority_do_not_advance(design_thread):
    slack, general, follow, authorize, authority = design_thread
    slack.send(f"<@{BOT_USER}> 맞아요", thread=OTHER_THREAD)
    slack.send(f"<@{BOT_USER}> 맞아요", thread=None)
    slack.send(f"<@{BOT_USER}> 맞아요", user="U999")
    slack.send(f"<@{BOT_USER}> 맞아요", channel="C999")
    slack.send(f"<@{BOT_USER}> 맞아요", team="T999")
    assert general.await_count == 2
    authorize.side_effect = [True, False]
    slack.send("맞아요")
    authorize.side_effect = None
    authority.write_text("{}")
    slack.send("맞아요")
    assert general.await_count == 2
    follow.assert_not_called()
    assert len(slack.posts) == 1


def test_exact_revise_option_ends_review_without_a_card(design_thread):
    slack, general, follow, _, _ = design_thread
    timestamp = "1796688002.001000"
    slack.send("revise", ts=timestamp)
    slack.send("revise", ts=timestamp)
    follow.assert_called_once()
    assert follow.call_args.args[2] == {"example_calculation": "revise"}
    assert len(slack.posts) == 2
    assert len(slack.posts[-1][1]["blocks"]) == 1
    general.assert_not_called()

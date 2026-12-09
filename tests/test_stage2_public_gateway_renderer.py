"""Set STAGE2_PUBLIC_BASE to the pinned elp_stage2.py to test the Slack renderer."""

import ast
import asyncio
from collections import OrderedDict
from contextlib import nullcontext
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Lock
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from nl_mart.approval import Action, Actor, Outcome, Status
from nl_mart.data_pipline_design import DesignReview, DesignTurn
from nl_mart.planning import ApprovalCardInput, Question
from nl_mart.stage2_publication_binding import PublicationContext
from nl_mart.stage2_query import QueryStatus, SlackQueryContext
from nl_mart.stage2_service import Stage2CreateCard, Stage2QueryCard

BASE_SHA256 = "178e2b8e156d87b9b765f6fee3428f34b7275860e341eb7d412bd98d50ecad21"
PATCH = Path(__file__).resolve().parents[1] / "examples/stage2-public-slack/renderer.patch"
THREAD = "1796688000.000001"
CREATE, CANCEL, VIEW = "elp_stage2_create", "elp_stage2_cancel", "elp_stage2_view"
BOT_ID, BOT_USER = "B123", "U456"


def _posted_button_matches(body, action, action_id):
    return sum(
        button["type"] == "button"
        and button["action_id"] == action_id
        and button["value"] == action["value"]
        for block in body["message"]["blocks"]
        if block["type"] == "actions" and block["block_id"] == action["block_id"]
        for button in block["elements"]
    ) == 1


@pytest.fixture
def stage2_route(tmp_path, monkeypatch):
    base = os.environ.get("STAGE2_PUBLIC_BASE")
    if not base:
        pytest.skip("set STAGE2_PUBLIC_BASE to the pinned elp_stage2.py")
    source = Path(base).read_bytes()
    assert sha256(source).hexdigest() == BASE_SHA256, "unexpected Stage2 Gateway source SHA-256"
    local = tmp_path / "gateway" / "elp_stage2.py"
    local.parent.mkdir()
    local.write_bytes(source)
    applied = subprocess.run(
        ["patch", "--batch", "--forward", "--fuzz=0", "-p1", "-i", str(PATCH)],
        cwd=tmp_path, capture_output=True, text=True, timeout=10,
    )
    assert applied.returncode == 0, applied.stdout + applied.stderr
    assert sha256(local.read_bytes()).hexdigest() == "c66f83389604f045149ab9a0673ef2153b7fa932054e3b1d29e15e4084860d32"

    # Load only the renderer classes and their literal constants. Supply the
    # host receipt check, admission, lease and service as test ports.
    host = ModuleType("gateway.elp_multiplex")
    host._posted_button_matches = _posted_button_matches
    monkeypatch.setitem(sys.modules, host.__name__, host)
    tree = ast.parse(local.read_bytes(), filename=str(local))
    renderer_nodes = [
        node for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name in {"Stage2Route", "Receiver"}
        or isinstance(node, ast.Assign) and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name) and node.targets[0].id in {"ACTIONS", "ZONE"}
    ]
    namespace = {
        "Action": Action, "Actor": Actor, "DesignReview": DesignReview,
        "PublicationContext": PublicationContext, "QueryStatus": QueryStatus,
        "SlackQueryContext": SlackQueryContext, "Stage2CreateCard": Stage2CreateCard,
        "Stage2QueryCard": Stage2QueryCard, "asyncio": asyncio, "json": json,
        "Lock": Lock, "OrderedDict": OrderedDict, "logger": logging.getLogger(__name__),
        "Destination": lambda scope, thread: (scope, thread),
        "TS": re.compile(r"[0-9]{10}\.[0-9]{6}"),
        "matches": lambda pattern, value: isinstance(value, str) and pattern.fullmatch(value) is not None,
        "obj": lambda value: value if isinstance(value, dict) else {},
        "operation_lease": nullcontext,
    }
    exec(compile(ast.Module(body=renderer_nodes, type_ignores=[]), str(local), "exec"), namespace)
    return namespace["Stage2Route"]


class SlackDouble:
    def __init__(self, scope):
        self.scope = scope
        self.posts = []
        self.handlers = {}

    def action(self, action_id):
        assert action_id not in self.handlers

        def register(handler):
            self.handlers[action_id] = handler

        return register

    def chat_postMessage(self, *, channel, thread_ts, text, blocks, **options):
        message = {
            "ts": f"1796688001.{len(self.posts):06d}",
            "thread_ts": thread_ts,
            "bot_id": BOT_ID,
            "user": BOT_USER,
            "app_id": self.scope.app,
            "text": text,
            "blocks": blocks,
        }
        self.posts.append((channel, message, options))
        return {"ok": True, "channel": channel, "ts": message["ts"], "message": message}

    def click(self, action_id, *, thread=THREAD):
        _, message, _ = self.posts[-1]
        block = message["blocks"][1]
        button, = (button for button in block["elements"] if button["action_id"] == action_id)
        action = {**button, "block_id": block["block_id"]}
        body = {
            "type": "block_actions", "api_app_id": self.scope.app, "team": {"id": self.scope.workspace},
            "user": {"id": self.scope.user}, "channel": {"id": self.scope.channel},
            "message": {**message, "thread_ts": thread}, "actions": [action],
            "container": {
                "type": "message", "is_ephemeral": False, "channel_id": self.scope.channel,
                "message_ts": message["ts"], "thread_ts": thread,
            },
        }
        ack = AsyncMock()
        asyncio.run(self.handlers[action_id](ack, body, action))
        ack.assert_awaited_once_with()


def test_patched_receiver_renders_public_design_approval_view_and_rows(stage2_route):
    scope = SimpleNamespace(app="A123", workspace="T123", user="U123", channel="C456")
    slack = SlackDouble(scope)
    publication = PublicationContext(Actor(scope.channel, scope.user), THREAD)
    query = SlackQueryContext(scope.user, scope.channel, THREAD)
    question = Question("measure", "어떤 값을 합산할까요?", ())
    review = DesignReview(
        "examples", (Question("example_calculation", "계산 예시를 확인해 주세요", ()),),
        ("예시  200 + 300 = 500",), False,
    )
    draft = DesignTurn(ApprovalCardInput("internal interpretation", "{}", (), (), ()))
    create = Stage2CreateCard(
        token="opaque-create", source_id="internal-source", source_version=17,
        relation="game_demo.purchases", gold_schema="internal-gold-schema",
        mart_name="dm_daily_payment", date_column="purchased_at", measure_column="paid_amount",
        interpretation="internal interpretation", synthetic_examples=("internal example",),
        timezone="Asia/Seoul", filter_column="payment_status", filter_value="COMPLETED",
        filter_choices=("CANCELED", "COMPLETED", "REFUNDED"),
    )
    start, end = date(2026, 11, 1), date(2026, 11, 2)
    view = Stage2QueryCard("opaque-view", "dm_daily_payment.total", start, end, "Asia/Seoul")
    service = Mock(spec=["start_design", "follow_design", "prepare_create", "create", "start_query", "view"])
    service.start_design.return_value = DesignTurn(question, "answer-measure")
    service.follow_design.side_effect = [DesignTurn(review, "answer-example"), draft]
    service.prepare_create.return_value = create
    service.create.return_value = Outcome(Status.PUBLISHED)
    service.start_query.return_value = view

    def factory(send_rows):
        def send_result(token, context):
            send_rows(context, [{"day": start, "total": Decimal("1700.25")}, {"day": end, "total": 0}])
            return QueryStatus.SENT

        service.view.side_effect = send_result
        return service

    receiver = stage2_route(scope, lambda: True, factory).attach(
        slack, slack, lambda destination: destination == (scope, THREAD), BOT_ID, BOT_USER,
    )
    assert set(slack.handlers) == {CREATE, CANCEL, VIEW}

    receiver.route_text("stage2 design 일별 결제 합계", THREAD)
    receiver.route_text("stage2 answer paid_amount", THREAD)
    receiver.route_text('stage2 answer {"example_calculation":"confirm"}', THREAD)
    service.start_design.assert_called_once_with("일별 결제 합계", publication)
    assert [call.args for call in service.follow_design.call_args_list] == [
        ("answer-measure", "paid_amount", publication),
        ("answer-example", {"example_calculation": "confirm"}, publication),
    ]
    service.prepare_create.assert_called_once_with(draft, publication, selected_filter_value=None)
    service.create.assert_not_called()
    slack.click(CREATE)
    service.create.assert_called_once_with(create.token, publication, Action.CREATE)

    receiver.route_text("stage2 query 2026-11-01 ~ 2026-11-02", THREAD)
    service.start_query.assert_called_once_with("2026-11-01 ~ 2026-11-02", query)
    slack.click(VIEW, thread="1796688000.000002")
    service.view.assert_not_called()
    slack.click(VIEW)
    service.view.assert_called_once_with(view.token, query)

    expected = [
        ("어떤 값을 합산할까요?\nstage2 answer <답변>", ()),
        ('examples\nexample_calculation · 계산 예시를 확인해 주세요\n예시  200 + 300 = 500\n'
         'stage2 answer {"example_calculation":"confirm"}', ()),
        ("game_demo.purchases → dm_daily_payment\n"
         "purchased_at (Asia/Seoul) · SUM(paid_amount)\npayment_status = COMPLETED\n"
         "필터 변경  stage2 filter <값>\nCANCELED, COMPLETED, REFUNDED",
         ((CREATE, "만들기", create.token), (CANCEL, "취소", create.token))),
        ("published", ()),
        ("dm_daily_payment.total\n2026-11-01 ~ 2026-11-02 (Asia/Seoul)", ((VIEW, "보기", view.token),)),
        ("날짜 (Asia/Seoul)  |  결제 합계\n2026-11-01  |  1700.25\n2026-11-02  |  0", ()),
    ]
    for (channel, message, options), (section, buttons) in zip(slack.posts, expected, strict=True):
        assert (channel, message["thread_ts"]) == (scope.channel, THREAD)
        assert options == {"unfurl_links": False, "unfurl_media": False, "mrkdwn": False}
        assert message["text"] == "Stage2 일별 결제"
        payload = json.dumps([message["text"], message["blocks"]], ensure_ascii=False)
        for private in ("재연", "미검증", "model_notice", "model_replay", "draft_digest", "승인 대상",
                        create.source_id, create.gold_schema, create.interpretation, "internal example"):
            assert private not in payload
        section_block, *action_blocks = message["blocks"]
        assert section_block == {"type": "section", "text": {"type": "plain_text", "text": section}}
        if buttons:
            assert action_blocks == [{
                "type": "actions", "block_id": "elp_stage2", "elements": [
                    {"type": "button", "action_id": action_id, "value": token,
                     "text": {"type": "plain_text", "text": label}}
                    for action_id, label, token in buttons
                ],
            }]
        else:
            assert action_blocks == []

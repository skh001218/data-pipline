"""Exercise the application permission gate with local fake tools."""

from collections import Counter
from dataclasses import asdict, replace
from datetime import UTC

import pytest

from nl_mart.slack_user_gate import (
    CurrentPermission,
    Denial,
    DenialReason,
    Permission,
    RequestKind,
    SlackRequest,
    SlackUserGate,
)


USER = "U0123456789"
OTHER = "U9876543210"
CHANNEL = "C0123456789"
QUESTION = "synthetic sensitive Slack request"
RESULT = {"sales": "synthetic sensitive result"}
REGISTRATION_MESSAGE = "이 기능을 쓸 수 없어요. DB 탐색 화면의 Slack 사용자 탭에 등록을 요청해 주세요"
QUERY = CurrentPermission(Permission.QUERY, active=True)
QUERY_CREATE = CurrentPermission(Permission.QUERY_CREATE, active=True)
SUSPENDED = replace(QUERY_CREATE, active=False)


class FakeTools:
    def __init__(self):
        self.calls = Counter()
        self.published = []

    def llm(self, text):
        self.calls["llm"] += 1
        assert text == QUESTION

    def query_db(self):
        self.calls["db"] += 1
        return RESULT

    def build_mart(self):
        self.calls["build"] += 1
        return RESULT

    def draft(self):
        self.calls["draft"] += 1
        self.llm(QUESTION)
        return RESULT

    def approval(self, button):
        self.calls[button] += 1
        if button == "create":
            return self.build_mart()
        return RESULT

    def publish(self, result):
        self.calls["publish"] += 1
        self.published.append(result)


@pytest.fixture
def app():
    permissions = {}
    reads = []
    audit = []

    def read_permission(user_id):
        reads.append(user_id)
        return permissions.get(user_id)

    gate = SlackUserGate(
        allowed_channels=[CHANNEL], read_permission=read_permission, write_usage=audit.append,
    )
    return gate, FakeTools(), permissions, reads, audit


def assert_usage(record, request, reason=None):
    fields = asdict(record)
    assert fields.pop("at").tzinfo is UTC
    assert fields == {
        "user_id": request.user_id,
        "channel_id": request.channel_id,
        "kind": request.kind,
        "result": "processed" if reason is None else "denied",
        "reason": reason,
    }
    assert QUESTION not in repr(record)
    assert RESULT["sales"] not in repr(record)


@pytest.mark.parametrize("kind", list(RequestKind))
@pytest.mark.parametrize(("current", "reason"), [
    (None, DenialReason.UNREGISTERED),
    (SUSPENDED, DenialReason.SUSPENDED),
])
def test_unregistered_and_suspended_users_never_reach_tools(app, kind, current, reason):
    gate, tools, permissions, reads, audit = app
    if current is not None:
        permissions[USER] = current
    request = SlackRequest(USER, CHANNEL, kind, requester_user_id=USER)
    execute = {
        RequestKind.QUERY: tools.query_db,
        RequestKind.CREATE: tools.draft,
        RequestKind.APPROVAL: lambda: tools.approval("create"),
    }[kind]

    result = gate.run(request, prepare=lambda: tools.llm(QUESTION), execute=execute, publish=tools.publish)

    assert result == Denial(reason)
    assert result.message == REGISTRATION_MESSAGE
    assert tools.calls == {}
    assert reads == [USER]
    record, = audit
    assert_usage(record, request, reason)


def test_channel_allowlist_rejects_even_an_active_creator(app):
    gate, tools, permissions, reads, audit = app
    permissions[USER] = QUERY_CREATE
    request = SlackRequest(USER, "C0000000000", RequestKind.QUERY)

    result = gate.run(request, execute=tools.query_db, publish=tools.publish)

    assert result == Denial(DenialReason.OUTSIDE_CHANNEL)
    assert result.message == "이 채널에서는 이 기능을 쓸 수 없어요"
    assert tools.calls == {}
    assert reads == []
    record, = audit
    assert_usage(record, request, result.reason)


def test_query_permission_can_query_but_cannot_draft(app):
    gate, tools, permissions, reads, audit = app
    permissions[USER] = QUERY
    query = SlackRequest(USER, CHANNEL, RequestKind.QUERY)
    create = replace(query, kind=RequestKind.CREATE)

    assert gate.run(query, execute=tools.query_db, publish=tools.publish) is RESULT
    result = gate.run(create, execute=tools.draft, publish=tools.publish)

    assert result == Denial(DenialReason.NO_PERMISSION)
    assert result.message == "마트 만들기 권한이 없어요"
    assert tools.calls == {"db": 1, "publish": 1}
    assert tools.published == [RESULT]
    assert reads == [USER, USER, USER]
    processed, denied = audit
    assert_usage(processed, query)
    assert_usage(denied, create, result.reason)


@pytest.mark.parametrize("button", ["create", "revise", "cancel"])
def test_approval_buttons_require_create_permission_and_the_original_requester(app, button):
    gate, tools, permissions, reads, audit = app
    permissions.update({USER: QUERY, OTHER: QUERY_CREATE})
    own = SlackRequest(USER, CHANNEL, RequestKind.APPROVAL, requester_user_id=USER)
    foreign = replace(own, user_id=OTHER)
    missing_owner = replace(own, requester_user_id=None)

    def execute():
        return tools.approval(button)

    result = gate.run(own, execute=execute)
    assert result == Denial(DenialReason.NO_PERMISSION)
    assert result.message == "마트 만들기 권한이 없어요"
    result = gate.run(foreign, execute=execute)
    assert result == Denial(DenialReason.NOT_REQUESTER)
    assert result.message == "마트 만들기를 요청한 본인만 승인 카드 버튼을 누를 수 있어요"
    permissions[USER] = QUERY_CREATE
    assert gate.run(missing_owner, execute=execute) == Denial(DenialReason.NOT_REQUESTER)
    assert tools.calls == {}

    assert gate.run(own, execute=execute) is RESULT
    assert tools.calls == ({"create": 1, "build": 1} if button == "create" else {button: 1})
    assert reads == [USER, OTHER, USER, USER]
    denied_query, denied_foreign, denied_missing, processed = audit
    assert_usage(denied_query, own, DenialReason.NO_PERMISSION)
    assert_usage(denied_foreign, foreign, DenialReason.NOT_REQUESTER)
    assert_usage(denied_missing, missing_owner, DenialReason.NOT_REQUESTER)
    assert_usage(processed, own)


def test_same_gate_reflects_registration_suspension_and_downgrade_on_next_request(app):
    gate, tools, permissions, reads, audit = app
    request = SlackRequest(USER, CHANNEL, RequestKind.CREATE)

    assert gate.run(request, execute=tools.draft) == Denial(DenialReason.UNREGISTERED)
    permissions[USER] = QUERY_CREATE
    assert gate.run(request, execute=tools.draft) is RESULT
    permissions[USER] = SUSPENDED
    assert gate.run(request, execute=tools.draft) == Denial(DenialReason.SUSPENDED)
    permissions[USER] = QUERY
    assert gate.run(request, execute=tools.draft) == Denial(DenialReason.NO_PERMISSION)
    permissions[USER] = QUERY_CREATE
    assert gate.run(request, execute=tools.draft) is RESULT

    assert tools.calls == {"draft": 2, "llm": 2}
    assert reads == [USER] * 5
    assert [record.reason for record in audit] == [
        DenialReason.UNREGISTERED, None, DenialReason.SUSPENDED, DenialReason.NO_PERMISSION, None,
    ]


def test_recheck_after_preparation_blocks_a_downgraded_approval_before_build(app):
    gate, tools, permissions, reads, audit = app
    permissions[USER] = QUERY_CREATE
    request = SlackRequest(USER, CHANNEL, RequestKind.APPROVAL, requester_user_id=USER)

    def prepare():
        assert reads == [USER]
        tools.llm(QUESTION)
        permissions[USER] = QUERY

    result = gate.run(request, prepare=prepare, execute=tools.build_mart, publish=tools.publish)

    assert result == Denial(DenialReason.NO_PERMISSION)
    assert tools.calls == {"llm": 1}
    assert reads == [USER, USER]
    record, = audit
    assert_usage(record, request, result.reason)


def test_authorized_approval_builds_and_publishes_once_after_fresh_checks(app):
    gate, tools, permissions, reads, audit = app
    permissions[USER] = QUERY_CREATE
    request = SlackRequest(USER, CHANNEL, RequestKind.APPROVAL, requester_user_id=USER)

    def prepare():
        assert reads == [USER]
        tools.llm(QUESTION)

    def execute():
        assert reads == [USER, USER]
        return tools.approval("create")

    def publish(result):
        assert reads == [USER, USER, USER]
        tools.publish(result)

    assert gate.run(request, prepare=prepare, execute=execute, publish=publish) is RESULT
    assert tools.calls == {"llm": 1, "create": 1, "build": 1, "publish": 1}
    assert tools.published == [RESULT]
    record, = audit
    assert_usage(record, request)


def test_deferred_approval_is_checked_again_when_worker_runs(app):
    gate, tools, permissions, reads, audit = app
    permissions[USER] = QUERY_CREATE
    request = SlackRequest(USER, CHANNEL, RequestKind.APPROVAL, requester_user_id=USER)
    pending = []

    def enqueue():
        pending.append(lambda: gate.run(request, execute=tools.build_mart, publish=tools.publish))

    assert gate.run(request, execute=enqueue) is None
    permissions[USER] = SUSPENDED
    work, = pending
    assert work() == Denial(DenialReason.SUSPENDED)

    assert tools.calls == {}
    assert reads == [USER, USER]
    queued, denied = audit
    assert_usage(queued, request)
    assert_usage(denied, request, DenialReason.SUSPENDED)


@pytest.mark.parametrize("kind", [RequestKind.QUERY, RequestKind.APPROVAL])
def test_recheck_after_execution_blocks_publish_and_withholds_result(app, kind):
    gate, tools, permissions, reads, audit = app
    permissions[USER] = QUERY_CREATE
    request = SlackRequest(USER, CHANNEL, kind, requester_user_id=USER)

    def execute():
        assert reads == [USER, USER]
        if kind is RequestKind.QUERY:
            result = tools.query_db()
            permissions[USER] = SUSPENDED
        else:
            result = tools.approval("create")
            del permissions[USER]
        return result

    result = gate.run(request, prepare=lambda: tools.llm(QUESTION), execute=execute, publish=tools.publish)

    if kind is RequestKind.QUERY:
        assert result == Denial(DenialReason.SUSPENDED)
        assert tools.calls == {"llm": 1, "db": 1}
    else:
        assert result == Denial(DenialReason.UNREGISTERED)
        assert tools.calls == {"llm": 1, "create": 1, "build": 1}
    assert result.message == REGISTRATION_MESSAGE
    assert tools.published == []
    assert reads == [USER, USER, USER]
    record, = audit
    assert_usage(record, request, result.reason)


def test_permission_reader_error_fails_closed_and_audits_only_the_reason():
    tools = FakeTools()
    audit = []
    request = SlackRequest(USER, CHANNEL, RequestKind.QUERY)

    def read_permission(_):
        raise RuntimeError(QUESTION)

    gate = SlackUserGate(
        allowed_channels=[CHANNEL], read_permission=read_permission, write_usage=audit.append,
    )
    result = gate.run(request, execute=tools.query_db, publish=tools.publish)

    assert result == Denial(DenialReason.PERMISSION_UNAVAILABLE)
    assert result.message == "지금은 사용 권한을 확인할 수 없어요"
    assert tools.calls == {}
    record, = audit
    assert_usage(record, request, result.reason)

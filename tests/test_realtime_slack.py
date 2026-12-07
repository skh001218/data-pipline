from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from threading import Event
import ast

import pytest

from serving import realtime_slack
from serving.realtime_query import MenuSelection
from serving.realtime_slack import RealtimeSlack, SlackReply

CHANNEL, OTHER_CHANNEL = "CLOCAL", "COTHER"
USER, OTHER_USER = "ULOCAL", "UOTHER"
EVENTS, REVENUE = "rt.events_1m", "rt.revenue_1m"
START = datetime(2024, 1, 1, tzinfo=UTC)
END = START + timedelta(minutes=5)
START_MS = 1704067200000
SELECTION = MenuSelection(EVENTS, START, END, 1, "event_type", "view")


def confirmation(reply):
    assert isinstance(reply, SlackReply)
    assert reply.data is None
    preview, actions = reply.message["blocks"]
    assert preview["type"] == "section"
    assert actions["type"] == "actions"
    [action] = actions["elements"]
    assert action["action_id"] == "rt_confirm"
    return action["value"]


def assert_retry(reply, reason):
    assert isinstance(reply, SlackReply)
    assert reason in reply.message["text"]
    assert "자연어로 다시 요청" in reply.message["text"]
    assert "메뉴" not in str(reply.message)
    assert all(block["type"] == "section" for block in reply.message.get("blocks", []))


def make_router(fetch, **overrides):
    return RealtimeSlack(**({
        "fetch": fetch, "allowed_channels": [CHANNEL, OTHER_CHANNEL], "allowed_users": [USER],
        "category_values": ["", "electronics"],
    } | overrides))


def unexpected(*args):
    pytest.fail("unexpected external call")


def test_confirmed_natural_language_uses_b5_independent_clickhouse_fixture():
    # Read the synthetic R6 prep fixture without executing its DDL or loading B5.
    fixture = Path(__file__).resolve().parents[1] / "realtime/fixtures/r6_provisional.sql"
    values = fixture.read_text().split("INSERT INTO rt.window_revisions VALUES\n")[1].split(";")[0]
    columns = ("metric", "window_start", "window_end", "dimension", "revision", "result", "status",
               "updated_at", "job_version")
    rows = [dict(zip(columns, ast.literal_eval(line.rstrip(",")), strict=True)) for line in values.splitlines()]
    calls = []

    def fetch(sql, params, timeout):
        calls.append((sql, params, timeout))
        assert "FROM rt.events_1m\n" in sql and "status =" not in sql
        assert "LIMIT 1000" in sql
        assert params == {"start_ms": START_MS, "end_ms": START_MS + 300_000, "dimension_value": "view"}
        # Fake the existing FINAL view's winning-revision behavior.
        latest = {}
        for row in sorted(rows, key=lambda row: row["revision"]):
            if row["metric"] == "events_1m" and row["dimension"] == params["dimension_value"]:
                latest[row["window_start"]] = row
        return [latest[key] for key in sorted(latest)]

    resolved = []

    def resolver(text):
        resolved.append(text)
        kst = START.astimezone(timezone(timedelta(hours=9)))
        return replace(SELECTION, start=kst, end=kst + timedelta(minutes=5))

    router = make_router(fetch, resolver=resolver, allowed_users=[USER, OTHER_USER])
    request = "1월 1일 9시부터 5분간 조회 이벤트 수를 보여 줘"
    pending = router.mention(CHANNEL, USER, request)
    assert resolved == [request]
    assert calls == []
    assert "2024-01-01T00:00:00.000Z" in pending.message["blocks"][0]["text"]["text"]
    token = confirmation(pending)

    assert router.confirm(CHANNEL, OTHER_USER, token) is None
    assert router.confirm(OTHER_CHANNEL, USER, token) is None
    assert_retry(router.confirm(CHANNEL, USER, "unknown"), "유효하지")
    assert calls == []
    reply = router.confirm(CHANNEL, USER, token)
    assert_retry(router.confirm(CHANNEL, USER, token), "이미 사용")
    assert len(calls) == 1 and calls[0][2] == 10

    assert [row["revision"] for row in reply.data["rows"]] == [6, 13]
    assert [row["result"]["count"] for row in reply.data["rows"]] == [2, 99]
    assert [row["status"] for row in reply.data["rows"]] == ["provisional", "final"]
    assert "잠정·확정" in reply.message["text"]
    assert "2024-01-01T00:01:09.000Z" in reply.message["text"]
    displayed = [block["text"]["text"] for block in reply.message["blocks"]]
    assert "잠정" in displayed[1] and "2건" in displayed[1] and "r3-v1" in displayed[1]
    assert "확정" in displayed[2] and "99건" in displayed[2] and "batch-test-only" in displayed[2]
    for row, block in zip(reply.data["rows"], displayed[1:], strict=True):
        assert f"갱신 {row['updated_at']}" in block


def test_empty_result_keeps_metadata_and_suggests_different_conditions():
    fetched = []
    router = make_router(lambda *args: fetched.append(args) or [], resolver=lambda _: SELECTION)
    token = confirmation(router.mention(CHANNEL, USER, "조회 이벤트 수"))
    assert fetched == []
    reply = router.confirm(CHANNEL, USER, token)
    assert len(fetched) == 1
    assert reply.data["rows"] == []
    assert reply.data["data_as_of"] is None
    assert reply.data["status"] is None
    assert_retry(reply, "조회할 데이터가 없습니다")
    assert "다른 기간이나 차원 값" in reply.message["text"]


@pytest.mark.parametrize(("channel", "user"), [
    ("CDENIED", USER), ("clocal", USER), (" CLOCAL", USER), ("", USER),
    (CHANNEL, OTHER_USER), (CHANNEL, "ulocal"), (CHANNEL, "ULOCAL "),
    (CHANNEL, None), (CHANNEL, " "),
])
def test_both_exact_allowlists_block_resolution_and_confirmation(channel, user):
    router = make_router(unexpected, resolver=unexpected)
    assert router.mention(channel, user, "조회") is None
    assert router.confirm(channel, user, "anything") is None


def test_empty_permission_configuration_fails_closed():
    router = RealtimeSlack(fetch=unexpected, resolver=unexpected)
    assert router.mention(CHANNEL, USER, "조회") is None
    assert router.confirm(CHANNEL, USER, "anything") is None


@pytest.mark.parametrize("request_text", [None, "", " ", "가" * 2_001])
def test_invalid_input_never_reaches_resolver_or_db(request_text):
    router = make_router(unexpected, resolver=unexpected)
    assert_retry(router.mention(CHANNEL, USER, request_text), "2,000자 이내")


@pytest.mark.parametrize(("selection", "reason"), [
    (None, "파악하지 못했습니다"),
    ({"metric": EVENTS}, "조회 조건이 올바르지"),
    (replace(SELECTION, metric="rt.window_revisions"), "지원하는 실시간 지표가 아닙니다"),
    (replace(SELECTION, metric="rt.events_1m; SELECT 1"), "지원하는 실시간 지표가 아닙니다"),
    (replace(SELECTION, dimension_value="View"), "차원 값이 올바르지"),
    (replace(SELECTION, metric=REVENUE, dimension="category_top", dimension_value="Electronics"),
     "등록된 카테고리가 아닙니다"),
    (replace(SELECTION, dimension="category_top", dimension_value="view"), "차원 값이 올바르지"),
    (replace(SELECTION, window_minutes=5), "집계 간격"),
    (replace(SELECTION, end=START + timedelta(days=2)), "최대 24시간"),
    (replace(SELECTION, start=START.replace(tzinfo=None)), "조회 기간"),
    (replace(SELECTION, start=START + timedelta(seconds=1)), "창 경계"),
])
def test_unresolved_unsupported_and_invalid_selections_have_no_actions(selection, reason):
    router = make_router(unexpected, resolver=lambda _: selection)
    reply = router.mention(CHANNEL, USER, "조회")
    assert_retry(reply, reason)
    assert reply.data is None


def test_resolver_unavailable_suggests_retry_after_recovery():
    router = make_router(unexpected)
    assert_retry(router.mention(CHANNEL, USER, "조회"), "해석 기능이 복구되면")


def test_resolver_and_query_errors_hide_exception_details_and_consume_failed_query(caplog):
    calls = []

    def failure(*args):
        raise TimeoutError("private message")

    router = make_router(unexpected, resolver=failure)
    reply = router.mention(CHANNEL, USER, "조회")
    assert_retry(reply, "해석하는 중 오류")
    assert "private message" not in repr(reply)

    def fetch(*args):
        calls.append(args)
        return failure()

    router = make_router(fetch, resolver=lambda _: SELECTION)
    token = confirmation(router.mention(CHANNEL, USER, "조회"))
    assert calls == []
    reply = router.confirm(CHANNEL, USER, token)
    assert_retry(reply, "실시간 조회에 실패")
    assert reply.data is None
    assert "private message" not in repr(reply)
    assert_retry(router.confirm(CHANNEL, USER, token), "이미 사용")
    assert len(calls) == 1
    assert "private message" not in caplog.text


def test_expired_confirmation_never_queries():
    now = [10]
    router = make_router(unexpected, resolver=lambda _: SELECTION, clock=lambda: now[0])
    token = confirmation(router.mention(CHANNEL, USER, "조회"))
    now[0] += 300
    assert_retry(router.confirm(CHANNEL, USER, token), "만료")


def test_confirmation_is_consumed_before_the_query_finishes():
    started, finish = Event(), Event()

    def fetch(*args):
        assert not started.is_set()
        started.set()
        assert finish.wait(timeout=5)
        return []

    router = make_router(fetch, resolver=lambda _: SELECTION)
    token = confirmation(router.mention(CHANNEL, USER, "조회"))
    with ThreadPoolExecutor() as pool:
        first = pool.submit(router.confirm, CHANNEL, USER, token)
        try:
            assert started.wait(timeout=5)
            assert_retry(router.confirm(CHANNEL, USER, token), "이미 사용")
        finally:
            finish.set()
        assert_retry(first.result(timeout=5), "조회할 데이터가 없습니다")


@pytest.mark.parametrize(("category", "label"), [("", "미분류"), ("electronics", "electronics")])
def test_configured_category_is_bound_to_confirmed_query(category, label):
    calls = []

    def fetch(sql, params, timeout):
        calls.append(params)
        return []

    selection = MenuSelection(REVENUE, START, END, 1, "category_top", category)
    router = make_router(fetch, resolver=lambda _: selection)
    pending = router.mention(CHANNEL, USER, "구매액 조회")
    assert label in pending.message["blocks"][0]["text"]["text"]
    token = confirmation(pending)
    assert calls == []
    router.confirm(CHANNEL, USER, token)
    assert calls == [{"start_ms": START_MS, "end_ms": START_MS + 300_000, "dimension_value": category}]


@pytest.mark.parametrize(("metric", "minutes", "result", "summary"), [
    (REVENUE, 1, '{"purchase_count":2,"revenue":"12.30"}', "구매 2건 · 근사 구매액 12.30"),
    ("rt.active_users_5m", 5, '{"count":2}', "2명"),
    ("rt.top_products_5m", 5, '{"products":[{"product_id":21,"purchase_count":2}]}', "상품 21 2건"),
])
def test_each_other_realtime_mart_renders_its_summary(metric, minutes, result, summary):
    def fetch(sql, params, timeout):
        assert f"FROM {metric}\n" in sql
        return [{
            "window_start": START_MS, "window_end": START_MS + minutes * 60_000,
            "dimension": "", "revision": 4, "result": result, "status": "final",
            "updated_at": START_MS + 600_000, "job_version": "local-close",
        }]

    selection = MenuSelection(metric, START, END, minutes)
    router = make_router(fetch, resolver=lambda _: selection)
    token = confirmation(router.mention(CHANNEL, USER, "조회"))
    reply = router.confirm(CHANNEL, USER, token)
    assert summary in reply.message["blocks"][1]["text"]["text"]
    assert "확정" in reply.message["text"]
    assert "2024-01-01T00:10:00.000Z" in reply.message["text"]


def test_harness_exports_no_menu_or_transport_registration():
    router = make_router(unexpected)
    assert not hasattr(realtime_slack, "register_bolt")
    assert {name for name in dir(router) if not name.startswith("_")} == {"mention", "confirm"}

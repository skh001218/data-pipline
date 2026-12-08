from dataclasses import replace
from datetime import date, datetime
from unittest.mock import Mock

import pytest

from nl_mart.stage2_query import (
    QueryConfirmation,
    QueryIntent,
    QueryStatus,
    ReleaseIdentity,
    SlackQueryContext,
    Stage2QueryConfirmation,
)


INTENT = QueryIntent("operations.daily_units", date(2026, 12, 1), date(2026, 12, 7))
CONTEXT = SlackQueryContext("U123", "C456", "1796083200.000001")
RELEASE = ReleaseIdentity(4, "release-4", "a" * 64)
ROWS = [{"day": date(2026, 12, 1), "units": 31}]


@pytest.fixture
def boundary():
    ports = Mock()
    ports.read_registered.return_value = RELEASE
    ports.read_committed.return_value = replace(RELEASE)
    ports.can_read.return_value = True
    ports.read_rows.return_value = ROWS
    ports.clock.return_value = 0
    flow = Stage2QueryConfirmation(
        read_registered=ports.read_registered,
        read_committed=ports.read_committed,
        can_read=ports.can_read,
        read_rows=ports.read_rows,
        send_rows=ports.send_rows,
        clock=ports.clock,
        ttl=10,
    )
    return flow, ports


def prepare(flow):
    card = flow.prepare(INTENT, CONTEXT)
    assert isinstance(card, QueryConfirmation)
    return card.token


def test_click_reads_the_pinned_release_and_sends_only_to_the_bound_thread(boundary):
    flow, ports = boundary
    token = prepare(flow)
    ports.read_rows.assert_not_called()
    ports.send_rows.assert_not_called()

    # The port may return a newly materialized copy of the same identity.
    ports.read_registered.return_value = replace(RELEASE)
    assert flow.click(token, replace(CONTEXT)) is QueryStatus.SENT
    assert flow.click(token, CONTEXT) is QueryStatus.UNCONFIRMED
    ports.read_rows.assert_called_once_with(RELEASE, INTENT.start, INTENT.end)
    assert ports.read_rows.call_args.args[0] is RELEASE
    ports.send_rows.assert_called_once_with(CONTEXT, ROWS)
    assert ports.send_rows.call_args.args[1] is ROWS
    assert [call.args for call in ports.read_registered.call_args_list] == [(INTENT.metric,)] * 2
    assert ports.read_committed.call_args_list == ports.read_registered.call_args_list
    assert [call.args for call in ports.can_read.call_args_list] == [(CONTEXT, INTENT)] * 2


@pytest.mark.parametrize(
    "context",
    [
        replace(CONTEXT, user_id="U999"),
        replace(CONTEXT, channel_id="C999"),
        replace(CONTEXT, thread_id="1796083200.000002"),
    ],
)
def test_wrong_context_cannot_read_or_spend_the_token(boundary, context):
    flow, ports = boundary
    token = prepare(flow)
    assert flow.click(token, context) is QueryStatus.UNCONFIRMED
    ports.read_registered.assert_called_once_with(INTENT.metric)
    ports.read_rows.assert_not_called()
    ports.send_rows.assert_not_called()
    assert flow.click(token, CONTEXT) is QueryStatus.SENT


@pytest.mark.parametrize("lookup", ["read_registered", "read_committed"])
@pytest.mark.parametrize("state", [None, {"ref": RELEASE.ref}, replace(RELEASE, checksum="b" * 64)])
def test_prepare_requires_matching_registered_and_committed_evidence(boundary, lookup, state):
    flow, ports = boundary
    getattr(ports, lookup).return_value = state
    assert flow.prepare(INTENT, CONTEXT) is QueryStatus.UNAVAILABLE
    ports.read_rows.assert_not_called()
    ports.send_rows.assert_not_called()


@pytest.mark.parametrize(
    "registered, committed",
    [
        (None, RELEASE),
        (RELEASE, None),
        (RELEASE, replace(RELEASE, checksum="b" * 64)),
        (replace(RELEASE, version=5), replace(RELEASE, version=5)),
        (replace(RELEASE, ref="release-copy"), replace(RELEASE, ref="release-copy")),
        (replace(RELEASE, checksum="b" * 64), replace(RELEASE, checksum="b" * 64)),
    ],
)
def test_click_requires_both_current_identities_to_match_the_pinned_identity(
    boundary, registered, committed,
):
    flow, ports = boundary
    token = prepare(flow)
    ports.read_registered.return_value = registered
    ports.read_committed.return_value = committed
    assert flow.click(token, CONTEXT) is QueryStatus.UNAVAILABLE
    ports.read_registered.return_value = ports.read_committed.return_value = RELEASE
    assert flow.click(token, CONTEXT) is QueryStatus.UNCONFIRMED
    ports.read_rows.assert_not_called()
    ports.send_rows.assert_not_called()


@pytest.mark.parametrize("denial", [False, None, 1])
def test_access_must_be_explicit_at_prepare_and_click(boundary, denial):
    flow, ports = boundary
    ports.can_read.return_value = denial
    assert flow.prepare(INTENT, CONTEXT) is QueryStatus.DENIED
    ports.read_registered.assert_not_called()

    ports.can_read.return_value = True
    token = prepare(flow)
    ports.can_read.return_value = denial
    assert flow.click(token, CONTEXT) is QueryStatus.DENIED
    ports.can_read.return_value = True
    assert flow.click(token, CONTEXT) is QueryStatus.UNCONFIRMED
    ports.read_rows.assert_not_called()
    ports.send_rows.assert_not_called()


@pytest.mark.parametrize("during_recheck", [False, True])
def test_expiry_prevents_reading_even_during_rechecks(boundary, during_recheck):
    flow, ports = boundary
    token = prepare(flow)
    if during_recheck:
        ports.clock.side_effect = [9, 10]
    else:
        ports.clock.return_value = 10
    assert flow.click(token, CONTEXT) is QueryStatus.UNCONFIRMED
    ports.read_rows.assert_not_called()
    ports.send_rows.assert_not_called()


@pytest.mark.parametrize(
    "port",
    ["read_registered", "read_committed", "can_read", "read_rows", "send_rows"],
)
def test_click_port_failures_return_status_and_consume_the_token(boundary, port):
    flow, ports = boundary
    token = prepare(flow)
    getattr(ports, port).side_effect = RuntimeError("private backend detail")
    assert flow.click(token, CONTEXT) is QueryStatus.FAILED
    assert flow.click(token, CONTEXT) is QueryStatus.UNCONFIRMED
    if port != "send_rows":
        ports.send_rows.assert_not_called()
    else:
        ports.send_rows.assert_called_once_with(CONTEXT, ROWS)


@pytest.mark.parametrize(
    "metric, start, end",
    [
        ("../release", INTENT.start, INTENT.end),
        ("SELECT units", INTENT.start, INTENT.end),
        ("", INTENT.start, INTENT.end),
        (INTENT.metric, "2026-12-01", INTENT.end),
        (INTENT.metric, datetime(2026, 12, 1), INTENT.end),
        (INTENT.metric, INTENT.end, INTENT.start),
    ],
)
def test_intent_rejects_unstructured_inputs(metric, start, end):
    with pytest.raises(ValueError):
        QueryIntent(metric, start, end)


def test_invalid_context_and_release_evidence_are_rejected(boundary):
    flow, ports = boundary
    with pytest.raises(ValueError):
        SlackQueryContext(CONTEXT.user_id, CONTEXT.channel_id, "thread\0suffix")
    with pytest.raises(ValueError):
        ReleaseIdentity(RELEASE.version, RELEASE.ref, "not-a-checksum")
    assert flow.prepare(INTENT, ("U123", "C456", CONTEXT.thread_id)) is QueryStatus.DENIED
    assert flow.prepare({"metric": INTENT.metric, "ref": RELEASE.ref}, CONTEXT) is QueryStatus.INVALID
    ports.read_registered.assert_not_called()

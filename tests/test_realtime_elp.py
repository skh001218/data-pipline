from dataclasses import replace
from datetime import date
from unittest.mock import Mock

import pytest

from serving.realtime_elp import RealtimeElp
from serving.realtime_query import EVENT_TYPES, METRICS, SOURCE, MenuSelection

CHANNEL = "channel-1"
USER = "user-1"
THREAD = "thread-1"
CONFIRMATION = "approved"
SELECTION = MenuSelection(
    "rt.events_1m", date(2024, 1, 1), date(2024, 1, 2), 1, "event_type", "purchase",
)
START_MS = 1_704_067_200_000
FAILURE = {"ok": False}


@pytest.fixture
def adapter():
    # A one-use approval, scoped to every argument.
    approvals = {(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION)}

    def consume(*scope):
        if scope not in approvals:
            return False
        approvals.remove(scope)
        return True

    confirm = Mock(side_effect=consume)
    fetch = Mock(return_value=[])
    publish = Mock(return_value="post-1")
    elp = RealtimeElp(
        fetch=fetch,
        allowed_channels=[CHANNEL, "channel-2"],
        allowed_users=[USER, "user-2"],
        confirm=confirm,
        publish=publish,
    )
    return elp, confirm, fetch, publish


def test_metrics_list_returns_only_catalog_metadata(adapter):
    elp, confirm, fetch, publish = adapter
    assert elp.metrics_list(CHANNEL, USER) == [
        {
            "metric": key,
            "name": metric.name,
            "definition": metric.definition,
            "source": SOURCE,
            "unit": metric.unit,
            "window_minutes": metric.window_minutes,
            "dimension": metric.dimension,
            "allowed_dimension_values": EVENT_TYPES if metric.dimension == "event_type" else None,
        }
        for key, metric in METRICS.items()
    ]
    confirm.assert_not_called()
    fetch.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize(("channel", "user"), [("unknown", USER), (CHANNEL, "unknown")])
def test_both_allowlists_apply_to_catalog_and_query(adapter, channel, user):
    elp, confirm, fetch, publish = adapter
    assert elp.metrics_list(channel, user) == []
    assert elp.query(channel, user, THREAD, SELECTION, CONFIRMATION) == FAILURE
    confirm.assert_not_called()
    fetch.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize(("thread", "selection", "confirmation"), [
    (THREAD, replace(SELECTION, metric="rt.unknown"), CONFIRMATION),
    (THREAD, replace(SELECTION, window_minutes=5), CONFIRMATION),
    (THREAD, replace(SELECTION, dimension_value="unknown"), CONFIRMATION),
    (THREAD, replace(SELECTION, end=SELECTION.start), CONFIRMATION),
    (THREAD, {"metric": SELECTION.metric}, CONFIRMATION),
    (" ", SELECTION, CONFIRMATION),
    (THREAD, SELECTION, None),
    (THREAD, SELECTION, ""),
])
def test_invalid_request_never_reaches_confirmation_or_query(adapter, thread, selection, confirmation):
    elp, confirm, fetch, publish = adapter
    assert elp.query(CHANNEL, USER, thread, selection, confirmation) == FAILURE
    confirm.assert_not_called()
    fetch.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize(("channel", "user", "thread", "selection", "confirmation"), [
    ("channel-2", USER, THREAD, SELECTION, CONFIRMATION),
    (CHANNEL, "user-2", THREAD, SELECTION, CONFIRMATION),
    (CHANNEL, USER, "thread-2", SELECTION, CONFIRMATION),
    (CHANNEL, USER, THREAD, replace(SELECTION, dimension_value="view"), CONFIRMATION),
    (CHANNEL, USER, THREAD, replace(SELECTION, start=date(2024, 1, 2), end=date(2024, 1, 3)), CONFIRMATION),
    (CHANNEL, USER, THREAD, SELECTION, "wrong-token"),
])
def test_confirmation_binds_exact_scope(adapter, channel, user, thread, selection, confirmation):
    elp, confirm, fetch, publish = adapter
    assert elp.query(channel, user, thread, selection, confirmation) == FAILURE
    confirm.assert_called_once_with(channel, user, thread, selection, confirmation)
    fetch.assert_not_called()
    publish.assert_not_called()
    assert elp.query(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION) == {
        "ok": True, "location": "post-1",
    }


def test_clickhouse_date_query_publishes_both_statuses_and_only_returns_location(adapter):
    elp, confirm, fetch, publish = adapter
    fetch.return_value = [
        {
            "window_start": START_MS + offset,
            "window_end": START_MS + offset + 60_000,
            "dimension": "purchase",
            "revision": 3,
            "result": '{"count":91827}',
            "status": status,
            "updated_at": START_MS + offset + 60_000,
            "job_version": "fixture-v1",
        }
        for offset, status in [(0, "final"), (60_000, "provisional")]
    ]

    assert elp.query(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION) == {
        "ok": True, "location": "post-1",
    }
    confirm.assert_called_once_with(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION)
    fetch.assert_called_once()
    sql, params, timeout = fetch.call_args.args
    assert "FROM rt.events_1m\n" in sql
    assert "status =" not in sql
    assert params == {
        "start_ms": START_MS,
        "end_ms": START_MS + 86_400_000,
        "dimension_value": "purchase",
    }
    assert timeout == 10
    publish.assert_called_once()
    channel, user, thread, result = publish.call_args.args
    assert (channel, user, thread) == (CHANNEL, USER, THREAD)
    assert result["start"] == "2024-01-01T00:00:00.000Z"
    assert result["end"] == "2024-01-02T00:00:00.000Z"
    assert result["data_as_of"] == "2024-01-01T00:02:00.000Z"
    assert result["status"] == "mixed"
    assert result["status_label"] == "잠정·확정"
    assert [row["status"] for row in result["rows"]] == ["final", "provisional"]
    assert result["rows"][0]["result"] == {"count": 91827}

    assert elp.query(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION) == FAILURE
    assert confirm.call_count == 2
    fetch.assert_called_once()
    publish.assert_called_once()


@pytest.mark.parametrize("stage", ["confirm", "fetch", "publish"])
def test_callback_errors_return_only_failure_without_fallback(adapter, stage):
    elp, confirm, fetch, publish = adapter
    callbacks = {"confirm": confirm, "fetch": fetch, "publish": publish}
    callbacks[stage].side_effect = RuntimeError('private payload {"count":91827}')
    assert elp.query(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION) == FAILURE
    confirm.assert_called_once()
    if stage == "confirm":
        fetch.assert_not_called()
    else:
        fetch.assert_called_once()
    if stage == "publish":
        publish.assert_called_once()
    else:
        publish.assert_not_called()


def test_truthy_confirmation_response_does_not_grant_approval(adapter):
    elp, confirm, fetch, publish = adapter
    confirm.side_effect = None
    confirm.return_value = "true"
    assert elp.query(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION) == FAILURE
    fetch.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize("receipt", [
    None,
    True,
    "",
    "post-1\n",
    "post 1",
    "a" * 257,
    '{"count":91827}',
    {"ok": True, "location": "post-1", "rows": [{"count": 91827}]},
])
def test_invalid_publisher_receipt_cannot_leak_payload(adapter, receipt):
    elp, _, fetch, publish = adapter
    publish.return_value = receipt
    assert elp.query(CHANNEL, USER, THREAD, SELECTION, CONFIRMATION) == FAILURE
    fetch.assert_called_once()
    publish.assert_called_once()

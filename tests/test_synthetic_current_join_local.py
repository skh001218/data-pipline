"""Compare the current and event-time paths on the same fixed synthetic input."""
import pytest

from generalization.source_v2.current_join_local import run_synthetic_current_join
from generalization.source_v2.event_time_join_local import run_synthetic_event_time_join


_EVENTS = (("past", "p", 10), ("control", "q", 10))
_CLOSED = (("p", 10, 20), ("p", 30, 40), ("q", 1, None))
_CURRENT = ("p", 20, None)


def test_current_uses_open_interval_not_latest_timestamp():
    # A newer closed record must not displace the declared open one.
    versions = (*_CLOSED, _CURRENT)
    historical = run_synthetic_event_time_join(_EVENTS, versions, key_verified=True)
    current = run_synthetic_current_join(_EVENTS, versions, key_verified=True)
    assert historical.plan.status == current.plan.status == "safe"
    assert historical.plan.execution_ready is current.plan.execution_ready is False
    then, now = [[(r.event_id, r.event_ts, r.valid_from, r.valid_to) for r in x.rows]
                 for x in (historical, current)]
    assert then == [("control", 10, 1, None), ("past", 10, 10, 20)]
    assert now == [("control", 10, 1, None), ("past", 10, 20, None)]
    print(f"then={then}; current={now}; execution_ready=False")


@pytest.mark.parametrize(("versions", "reason"), [
    (_CLOSED, "event_without_current_version"),
    ((*_CLOSED, _CURRENT, ("p", 21, None)), "event_with_multiple_current_versions"),
])
def test_bad_current_match_refuses_even_with_valid_control(versions, reason):
    result = run_synthetic_current_join(_EVENTS, versions, key_verified=True)
    assert (result.plan.status, result.plan.reasons, result.rows) == ("reject", (reason,), ())
    assert result.plan.execution_ready is False
    print(f"current reject: {reason}; rows={result.rows}")


def test_unique_current_match_is_not_independent_key_proof():
    result = run_synthetic_current_join(_EVENTS, (*_CLOSED, _CURRENT), key_verified=False)
    assert (result.plan.status, result.plan.reasons, result.rows) == (
        "unknown", ("path[0]:missing_key_proof",), (),
    )
    print(f"current without key proof: {result.plan.reasons}; rows={result.rows}")

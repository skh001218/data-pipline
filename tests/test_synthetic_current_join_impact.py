"""Verify selection of impacted synthetic events, not execution of a refresh."""
import pytest

from generalization.source_v2 import current_join_impact as impact


_EVENTS = (("p_recent", "p", 90), ("ignored", "other", 5), ("p_past", "p", 10), ("q_past", "q", 2))
_P_CLOSED = ("p", 1, 50)
_P_OPEN = ("p", 50, None)
_Q_OPEN = ("q", 20, None)


def test_current_impact_includes_all_history_for_explicit_keys():
    # The unrelated event has no current row; it must not enter the candidate join.
    result = impact.select_synthetic_current_impact(
        _EVENTS, (_P_CLOSED, _P_OPEN, _Q_OPEN), changed_product_keys=("q", "p"), key_verified=True,
    )
    assert result.plan.status == "safe" and result.plan.execution_ready is False
    assert result.event_ids == ("p_past", "p_recent", "q_past")
    print(f"selected: {result.event_ids}; excluded=ignored; execution_ready=False")


@pytest.mark.parametrize(("versions", "key_verified", "status", "reason"), [
    ((_P_CLOSED, _Q_OPEN), True, "reject", "event_without_current_version"),
    ((_P_CLOSED, _P_OPEN, ("p", 51, None), _Q_OPEN), True, "reject", "event_with_multiple_current_versions"),
    ((_P_CLOSED, _P_OPEN, _Q_OPEN), False, "unknown", "path[0]:missing_key_proof"),
])
def test_current_impact_never_returns_partial_targets(versions, key_verified, status, reason):
    # q has a valid current row even if p is missing or ambiguous.
    result = impact.select_synthetic_current_impact(
        _EVENTS, versions, changed_product_keys=("p", "q"), key_verified=key_verified,
    )
    assert (result.plan.status, result.plan.reasons, result.event_ids) == (status, (reason,), ())
    assert result.plan.execution_ready is False
    print(f"{status}: {reason}; event_ids={result.event_ids}")


def test_no_affected_events_do_not_invoke_join(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("no candidates should not trigger a join")

    monkeypatch.setattr(impact, "run_synthetic_current_join", forbidden)
    for keys in ((), ("unreferenced",)):
        result = impact.select_synthetic_current_impact(_EVENTS, (), changed_product_keys=keys, key_verified=False)
        assert (result.plan.status, result.event_ids, result.plan.execution_ready) == ("no_candidates", (), False)

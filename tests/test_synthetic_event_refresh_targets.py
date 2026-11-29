"""Verify the union of explicit direct changes and validated current-join impact."""
import pytest

from generalization.source_v2.event_refresh_targets import select_synthetic_event_refresh_targets


_EVENTS = (("modified", "p", 1), ("past", "q", 2), ("added", "other", 3), ("ignore", "other", 4))
_DIRECT = ("modified", "deleted", "added", "modified")
_VERSIONS = (("p", 20, None), ("q", 20, None))


def test_union_deduplicates_and_includes_id_absent_from_current_events():
    # The direct deletion is explicit; it cannot be recovered from the remaining event snapshot.
    assert all(event[0] != "deleted" for event in _EVENTS)
    result = select_synthetic_event_refresh_targets(
        _EVENTS, _VERSIONS, direct_event_ids=_DIRECT, changed_product_keys=("q", "p"), key_verified=True,
    )
    assert result.event_ids == ("added", "deleted", "modified", "past")
    assert result.current_impact_plan.status == "safe"
    assert result.current_impact_plan.execution_ready is False
    print(f"union={result.event_ids}; current_impact={result.current_impact_plan.status}")


@pytest.mark.parametrize(("versions", "key_verified", "status", "reason"), [
    ((_VERSIONS[1],), True, "reject", "event_without_current_version"),
    ((*_VERSIONS, ("p", 21, None)), True, "reject", "event_with_multiple_current_versions"),
    (_VERSIONS, False, "unknown", "path[0]:missing_key_proof"),
])
def test_impact_failure_blocks_even_direct_targets(versions, key_verified, status, reason):
    # A valid q match and direct IDs independent of the join must not leak on failure.
    result = select_synthetic_event_refresh_targets(
        _EVENTS, versions, direct_event_ids=_DIRECT, changed_product_keys=("p", "q"), key_verified=key_verified,
    )
    assert (result.current_impact_plan.status, result.current_impact_plan.reasons, result.event_ids) == (
        status, (reason,), (),
    )
    assert result.current_impact_plan.execution_ready is False
    print(f"{status}: {reason}; targets={result.event_ids}")


def test_no_current_impact_is_not_a_failure():
    result = select_synthetic_event_refresh_targets(
        _EVENTS, (), direct_event_ids=_DIRECT, changed_product_keys=("unreferenced",), key_verified=False,
    )
    assert result.current_impact_plan.status == "no_candidates"
    assert result.event_ids == ("added", "deleted", "modified")
    print(f"no current impact: targets={result.event_ids}")

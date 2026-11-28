"""Attach event-time match observations to one synthetic join-plan decision."""
from collections import Counter
from dataclasses import dataclass, field
from typing import Literal

from .fanout import EdgeEvidence, Step, decide_fanout


# Fixed logical endpoints for the single synthetic SCD2 lab traversal, not a live mapping.
_FROM, _TO = "events.product_id", "products.product_id"


@dataclass(frozen=True)
class SyntheticEventTimeJoinPlan:
    status: str
    reasons: tuple[str, ...]
    execution_ready: Literal[False] = field(default=False, init=False)


def plan_synthetic_event_time_join(
    event_ids: tuple[str, ...], observations: tuple[tuple[str, bool], ...], *,
    as_of: str, key_verified: bool,
) -> SyntheticEventTimeJoinPlan:
    """Use the fixed synthetic edge's complete left-join output as match evidence.

    The caller supplies independent event IDs and the matched/not-matched flag
    from each row of the approved half-open query. An absent output is not zero.
    This does not discover paths, prove physical keys, or authorize execution.
    """
    if as_of != "event_time":
        return SyntheticEventTimeJoinPlan("unknown", ("unsupported_as_of_mode",))
    unconfirmed = SyntheticEventTimeJoinPlan("unknown", ("unconfirmed_event_match_observation",))
    if not event_ids or len(set(event_ids)) != len(event_ids):
        return unconfirmed

    expected = set(event_ids)
    matched: Counter[str] = Counter()
    placeholders: Counter[str] = Counter()
    for event_id, is_match in observations:
        if event_id not in expected or type(is_match) is not bool:
            return unconfirmed
        (matched if is_match else placeholders)[event_id] += 1
    # LEFT JOIN emits either matching rows or exactly one unmatched placeholder per event.
    if any((placeholders[e] != 0 if matched[e] else placeholders[e] != 1) for e in expected):
        return unconfirmed
    reasons = []
    if any(matched[e] == 0 for e in expected):
        reasons.append("event_without_scd2_version")
    if any(matched[e] > 1 for e in expected):
        reasons.append("event_with_multiple_scd2_versions")
    if reasons:
        return SyntheticEventTimeJoinPlan("reject", tuple(reasons))

    # Bind positive temporal evidence to this edge only; retain independent key proof.
    edge = EdgeEvidence(cardinality="many_to_one", key_verified=key_verified, scd2_match="exactly_one")
    verdict = decide_fanout([f"{_FROM} -> {_TO}"], [Step(0, _FROM, _TO, edge)],
                           measure_table="events", target_table="products",
                           measure_side_proven=True, path_resolved_unique=True)
    return SyntheticEventTimeJoinPlan(verdict.status, verdict.reasons)

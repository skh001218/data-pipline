"""Collect local synthetic refresh target IDs without executing a refresh."""
from dataclasses import dataclass

from .current_join_impact import select_synthetic_current_impact
from .event_time_join import SyntheticEventTimeJoinPlan
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS, _key


@dataclass(frozen=True)
class SyntheticEventRefreshTargets:
    current_impact_plan: SyntheticEventTimeJoinPlan
    event_ids: tuple[str, ...] = ()


def select_synthetic_event_refresh_targets(
    events: tuple[Event, ...], versions: tuple[Version, ...], *,
    direct_event_ids: tuple[str, ...], changed_product_keys: tuple[str, ...], key_verified: bool,
) -> SyntheticEventRefreshTargets:
    """Combine explicit added/modified/deleted IDs and validated current-value impact."""
    # Direct IDs are bounded and validated, but need not exist in the current snapshot.
    if (type(direct_event_ids) is not tuple or len(direct_event_ids) > _MAX_FIXTURE_ROWS
            or any(not _key(event_id) for event_id in direct_event_ids)):
        raise ValueError("invalid_synthetic_direct_event_ids")
    impact = select_synthetic_current_impact(
        events, versions, changed_product_keys=changed_product_keys, key_verified=key_verified,
    )
    # An empty dimension impact is normal; failed evidence blocks even direct targets.
    if impact.plan.status not in ("safe", "no_candidates"):
        return SyntheticEventRefreshTargets(impact.plan)
    return SyntheticEventRefreshTargets(impact.plan, tuple(sorted(set(direct_event_ids).union(impact.event_ids))))

"""Select synthetic event IDs affected by explicitly supplied current-value changes."""
from dataclasses import dataclass

from .current_join_local import run_synthetic_current_join
from .event_time_join import SyntheticEventTimeJoinPlan
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS, _key, _tick


@dataclass(frozen=True)
class SyntheticCurrentImpact:
    plan: SyntheticEventTimeJoinPlan
    event_ids: tuple[str, ...] = ()


def select_synthetic_current_impact(
    events: tuple[Event, ...], versions: tuple[Version, ...], *,
    changed_product_keys: tuple[str, ...], key_verified: bool,
) -> SyntheticCurrentImpact:
    """Identify candidates only; do not detect changes, recalculate, or publish."""
    # Validate the bounded selection input before using product keys or event IDs.
    if (type(events) is not tuple or len(events) > _MAX_FIXTURE_ROWS
            or type(versions) is not tuple or len(versions) > _MAX_FIXTURE_ROWS
            or type(changed_product_keys) is not tuple or len(changed_product_keys) > _MAX_FIXTURE_ROWS
            or type(key_verified) is not bool
            or any(not _key(key) for key in changed_product_keys)
            or any(type(row) is not tuple or len(row) != 3 or not _key(row[0])
                   or not _key(row[1]) or not _tick(row[2]) for row in events)
            or len({event[0] for event in events}) != len(events)):
        raise ValueError("invalid_synthetic_current_impact_fixture")

    # Current changes affect all related events, not only events in the open interval.
    changed = set(changed_product_keys)
    candidates = tuple(event for event in events if event[1] in changed)
    if not candidates:
        return SyntheticCurrentImpact(SyntheticEventTimeJoinPlan("no_candidates", ()))

    # Publish no candidate IDs unless the entire selected batch passes the existing join gate.
    joined = run_synthetic_current_join(candidates, versions, key_verified=key_verified)
    if joined.plan.status != "safe":
        return SyntheticCurrentImpact(joined.plan)
    return SyntheticCurrentImpact(joined.plan, tuple(row.event_id for row in joined.rows))

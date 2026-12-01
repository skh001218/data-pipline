"""Select explicitly open versions for a fixed, local synthetic current join."""
from collections import Counter
from contextlib import closing
import sqlite3

from .event_time_join import SyntheticEventTimeJoinPlan
from .event_time_join_local import (
    Event, SyntheticEventTimeResult, SyntheticEventTimeRow, Version,
    _MAX_FIXTURE_ROWS, _key, _tick,
)
from .fanout import EdgeEvidence, Step, decide_fanout


# This lab's SCD2 invariant defines current as valid_to IS NULL, not MAX(valid_from).
_CURRENT_SQL = """
    select e.event_id, e.product_id, e.event_ts, v.valid_from, v.valid_to,
           case when v.valid_from is not null then 'active' end
    from temp.events as e
    left join temp.dim_product_scd2_b as v
      on e.product_id = v.product_id and v.valid_to is null
    order by e.event_id, v.valid_from
"""


def run_synthetic_current_join(
    events: tuple[Event, ...], versions: tuple[Version, ...], *, key_verified: bool,
) -> SyntheticEventTimeResult:
    """Return current matches only if every event has one and key proof is present."""
    # Keep the event-time fixture shape and bounds without changing its execution path.
    if (type(events) is not tuple or not 0 < len(events) <= _MAX_FIXTURE_ROWS
            or type(versions) is not tuple or len(versions) > _MAX_FIXTURE_ROWS
            or type(key_verified) is not bool
            or any(type(row) is not tuple or len(row) != 3 or not _key(row[0])
                   or not _key(row[1]) or not _tick(row[2]) for row in events)
            or any(type(row) is not tuple or len(row) != 3 or not _key(row[0])
                   or not _tick(row[1]) or (row[2] is not None and
                   (not _tick(row[2]) or row[2] <= row[1])) for row in versions)):
        raise ValueError("invalid_synthetic_current_fixture")
    ids = {event[0] for event in events}
    if len(ids) != len(events):
        raise ValueError("invalid_synthetic_current_fixture")

    # Load only the columns used locally; callers cannot supply SQL or a connection.
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("create temp table events (event_id text primary key not null, "
                   "product_id text not null, event_ts integer not null)")
        db.execute("create temp table dim_product_scd2_b (product_id text not null, "
                   "valid_from integer not null, valid_to integer)")
        db.executemany("insert into temp.events values (?, ?, ?)", events)
        db.executemany("insert into temp.dim_product_scd2_b values (?, ?, ?)", versions)
        db.execute("pragma query_only = on")
        rows = db.execute(_CURRENT_SQL).fetchall()

    # Count matches for all input IDs before exposing any joined row.
    counts = Counter(row[0] for row in rows if row[3] is not None)
    reasons = []
    if any(counts[event_id] == 0 for event_id in ids):
        reasons.append("event_without_current_version")
    if any(counts[event_id] > 1 for event_id in ids):
        reasons.append("event_with_multiple_current_versions")
    if reasons:
        return SyntheticEventTimeResult(SyntheticEventTimeJoinPlan("reject", tuple(reasons)))

    # The match count does not replace independent proof of join-key uniqueness.
    left, right = "events.product_id", "products.product_id"
    evidence = EdgeEvidence(cardinality="many_to_one", key_verified=key_verified, scd2_match="exactly_one")
    verdict = decide_fanout((f"{left} -> {right}",), (Step(0, left, right, evidence),),
                           measure_table="events", target_table="products",
                           measure_side_proven=True, path_resolved_unique=True)
    plan = SyntheticEventTimeJoinPlan(verdict.status, verdict.reasons)
    if verdict.status != "safe":
        return SyntheticEventTimeResult(plan)
    return SyntheticEventTimeResult(plan, tuple(SyntheticEventTimeRow(*row) for row in rows))

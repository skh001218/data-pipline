"""Run the fixed event-time contract against disposable synthetic rows only."""
from contextlib import closing
from dataclasses import dataclass
import sqlite3

from ingest.scd2_lab import as_of_sql

from .event_time_join import SyntheticEventTimeJoinPlan, plan_synthetic_event_time_join


# Bound both sides of the in-memory fixture, including potential overlapping matches.
_MAX_FIXTURE_ROWS = 256
Event = tuple[str, str, int]
Version = tuple[str, int, int | None]


@dataclass(frozen=True)
class SyntheticEventTimeRow:
    event_id: str
    product_id: str
    event_ts: int
    valid_from: int
    valid_to: int | None
    product_state: str


@dataclass(frozen=True)
class SyntheticEventTimeResult:
    plan: SyntheticEventTimeJoinPlan
    rows: tuple[SyntheticEventTimeRow, ...] = ()


def _key(value: object) -> bool:
    return type(value) is str and bool(value)


def _tick(value: object) -> bool:
    return type(value) is int and -(1 << 63) <= value < 1 << 63


def run_synthetic_event_time_join(
    events: tuple[Event, ...], versions: tuple[Version, ...], *, key_verified: bool,
) -> SyntheticEventTimeResult:
    """Release the same observed rows only after all input events pass the existing gate."""
    # Enforce the synthetic records before opening a database; key proof is not inferred.
    if (type(events) is not tuple or not 0 < len(events) <= _MAX_FIXTURE_ROWS
            or type(versions) is not tuple or len(versions) > _MAX_FIXTURE_ROWS
            or type(key_verified) is not bool
            or any(type(row) is not tuple or len(row) != 3 or not _key(row[0])
                   or not _key(row[1]) or not _tick(row[2]) for row in events)
            or any(type(row) is not tuple or len(row) != 3 or not _key(row[0])
                   or not _tick(row[1]) or (row[2] is not None and
                   (not _tick(row[2]) or row[2] <= row[1])) for row in versions)):
        raise ValueError("invalid_synthetic_event_time_fixture")
    event_ids = tuple(row[0] for row in events)
    if len(set(event_ids)) != len(event_ids):
        raise ValueError("invalid_synthetic_event_time_fixture")

    # Reuse the lab SELECT verbatim and populate only its fixed temporary relations.
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("create temp table events (event_id text primary key not null, "
                   "product_id text not null, event_ts integer not null)")
        db.execute("create temp table dim_product_scd2_b (product_id text not null, "
                   "price integer, brand text, category_id text, is_deleted integer, "
                   "valid_from integer not null, valid_to integer)")
        db.executemany("insert into temp.events values (?, ?, ?)", events)
        db.executemany("insert into temp.dim_product_scd2_b values (?, 0, 'x', 'x', 0, ?, ?)", versions)
        db.execute("pragma query_only = on")
        observed = db.execute(as_of_sql("temp", "temp", "b").as_string()).fetchall()

    # Preserve unmatched placeholders for verification; never expose a partial join.
    plan = plan_synthetic_event_time_join(
        event_ids, tuple((row[0], row[3] is not None) for row in observed),
        as_of="event_time", key_verified=key_verified,
    )
    if plan.status != "safe":
        return SyntheticEventTimeResult(plan)
    return SyntheticEventTimeResult(plan, tuple(SyntheticEventTimeRow(*row) for row in observed))

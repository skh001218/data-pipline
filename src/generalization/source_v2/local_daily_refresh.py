"""Run one locked synthetic daily refresh and return a non-publishing receipt."""
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .refresh_impact import plan_synthetic_timestamp_correction
from .refresh_overlap import run_synthetic_refresh_once


_MART = "daily_event_totals"
_Event = tuple[str, str, int]
_Row = tuple[str, int, int]


@dataclass(frozen=True)
class LocalRefreshReceipt:
    status: Literal["matched_offline", "mismatch_offline", "failed_offline", "skipped_overlap"]
    reason: str | None = None
    affected_days: tuple[str, ...] = ()
    rows: tuple[_Row, ...] = ()
    synthetic_arrived_at: datetime | None = None
    synthetic_ended_at: datetime | None = None
    synthetic_arrival_to_end_us: int | None = None
    publication_allowed: Literal[False] = field(default=False, init=False)
    published_at: None = field(default=None, init=False)


def refresh_synthetic_daily(
    scratch: Path, config, events: tuple[_Event, ...], prior_rows: tuple[_Row, ...], *,
    event_id: str, corrected_time: str, arrived_at: datetime, ended_at: datetime,
) -> LocalRefreshReceipt:
    """Splice only affected days, then compare to a full rebuild of the updated fixture.

    The caller supplies all fixture events, an immutable previous candidate,
    and explicit synthetic timing. No production state is read or changed.
    """
    if (any(type(value) is not datetime or value.utcoffset() != timedelta(0)
            for value in (arrived_at, ended_at)) or ended_at < arrived_at):
        return LocalRefreshReceipt("failed_offline", "invalid_synthetic_timing")
    elapsed = (ended_at - arrived_at) // timedelta(microseconds=1)
    receipt = LocalRefreshReceipt("skipped_overlap", "same_mart_busy")

    def record(status, reason=None, *, days=(), rows=()):
        # This is arrival-to-local-end supplied evidence, never publication latency.
        return LocalRefreshReceipt(status, reason, days, rows, arrived_at, ended_at, elapsed)

    def refresh():
        nonlocal receipt
        targets = tuple(event for event in events if event[0] == event_id)
        if len(targets) != 1:
            receipt = record("failed_offline", "correction_target_not_unique")
            return
        try:
            impact = plan_synthetic_timestamp_correction(
                datetime.fromisoformat(targets[0][1]), datetime.fromisoformat(corrected_time),
                window_dependency=None,
            )
            updated = tuple((key, corrected_time if key == event_id else time, amount)
                            for key, time, amount in events)
            days = tuple(period.start.isoformat() for period in impact.day_aggregate)
            # Parse date keys as dates; do not accidentally match a string prefix.
            affected = tuple(event for event in updated
                             if datetime.fromisoformat(event[1]).date().isoformat() in days)
        except (TypeError, ValueError):
            receipt = record("failed_offline", "invalid_synthetic_correction")
            return
        sliced = prepare_daily_aggregate(config, _MART, affected)
        if sliced.status != "ready_offline":
            receipt = record("failed_offline", sliced.reason, days=days)
            return
        # Replacing an affected date includes dropping its old row when it emptied.
        untouched = tuple(row for row in prior_rows if row[0] not in days)
        incremental = tuple(sorted(untouched + sliced.rows))
        full = prepare_daily_aggregate(config, _MART, updated)
        if full.status != "ready_offline":
            receipt = record("failed_offline", full.reason, days=days)
        elif incremental != full.rows:
            receipt = record("mismatch_offline", "full_recalculation_mismatch", days=days)
        else:
            receipt = record("matched_offline", days=days, rows=incremental)

    run_synthetic_refresh_once(scratch, _MART, refresh)
    return receipt

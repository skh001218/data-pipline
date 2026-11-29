"""Refresh the fixed synthetic daily aggregate without publishing anything."""
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import DirectEventChange, _utc_day, plan_synthetic_event_refresh_periods
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS
from .refresh_overlap import run_synthetic_refresh_once


_MART = "daily_event_totals"
_DailyRow = tuple[str, int, int]
_AggregateEvent = tuple[str, str, int]


@dataclass(frozen=True)
class LocalRefreshReceipt:
    status: Literal["matched_offline", "mismatch_offline", "failed_offline", "skipped_overlap"]
    reasons: tuple[str, ...] = ()
    affected_days: tuple[str, ...] = ()
    rows: tuple[_DailyRow, ...] = ()
    publication_allowed: Literal[False] = field(default=False, init=False)
    published_at: None = field(default=None, init=False)


def refresh_synthetic_daily(
    config, updated_events: tuple[_AggregateEvent, ...], prior_rows: tuple[_DailyRow, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...], changes: tuple[DirectEventChange, ...],
    confirmed_event_times: tuple[tuple[str, datetime], ...], changed_product_keys: tuple[str, ...],
    key_verified: bool, scratch: Path | None = None,
) -> LocalRefreshReceipt:
    """Refresh once; cooperating synthetic callers pass the same private local scope."""
    receipt = LocalRefreshReceipt("skipped_overlap", ("same_mart_busy",))
    entered = False

    def refresh() -> None:
        nonlocal receipt, entered
        entered = True
        receipt = _refresh_synthetic_daily(
            config, updated_events, prior_rows, events=events, versions=versions, changes=changes,
            confirmed_event_times=confirmed_event_times, changed_product_keys=changed_product_keys,
            key_verified=key_verified,
        )

    try:
        if scratch is None:
            # Preserve standalone calls without introducing a shared default lock namespace.
            with TemporaryDirectory(prefix="synthetic-daily-refresh-") as private:
                run_synthetic_refresh_once(Path(private), _MART, refresh)
        else:
            run_synthetic_refresh_once(scratch, _MART, refresh)
    except (OSError, ValueError):
        if entered:
            raise
        return LocalRefreshReceipt("failed_offline", ("synthetic_refresh_lock_unavailable",))
    return receipt


def _refresh_synthetic_daily(
    config, updated_events: tuple[_AggregateEvent, ...], prior_rows: tuple[_DailyRow, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...], changes: tuple[DirectEventChange, ...],
    confirmed_event_times: tuple[tuple[str, datetime], ...], changed_product_keys: tuple[str, ...],
    key_verified: bool,
) -> LocalRefreshReceipt:
    """Use the UTC daily plan and a complete post-change aggregate fixture."""
    # Bind the refresh to the existing planner; callers cannot supply precomputed dates.
    try:
        plan = plan_synthetic_event_refresh_periods(
            events, versions, changes=changes, confirmed_event_times=confirmed_event_times,
            changed_product_keys=changed_product_keys, key_verified=key_verified,
        )
    except ValueError:
        return LocalRefreshReceipt("failed_offline", ("invalid_synthetic_refresh_plan_input",))
    if plan.status != "ready_offline":
        return LocalRefreshReceipt("failed_offline", plan.reasons)
    days = tuple(period.start.isoformat() for period in plan.day_aggregate)
    selected = set(days)

    # Keep the aggregate fixture bounded and use the same explicit UTC convention as the plan.
    if (type(updated_events) is not tuple or len(updated_events) > _MAX_FIXTURE_ROWS
            or type(prior_rows) is not tuple or len(prior_rows) > _MAX_FIXTURE_ROWS):
        return LocalRefreshReceipt("failed_offline", ("synthetic_fixture_limit",))
    if any(type(row) is not tuple or len(row) != 3 or type(row[0]) is not str
           or type(row[1]) is not int or type(row[2]) is not int for row in prior_rows):
        return LocalRefreshReceipt("failed_offline", ("invalid_prior_daily_rows",))
    try:
        affected = tuple(event for event in updated_events
                         if _utc_day(datetime.fromisoformat(event[1])).isoformat() in selected)
    except (IndexError, TypeError, ValueError):
        return LocalRefreshReceipt("failed_offline", ("invalid_synthetic_event",))

    sliced = prepare_daily_aggregate(config, _MART, affected)
    if sliced.status != "ready_offline":
        return LocalRefreshReceipt("failed_offline", (sliced.reason or "daily_slice_failed",))
    # Reuse #179's splice: replacing a planned day drops its old row when it emptied.
    untouched = tuple(row for row in prior_rows if row[0] not in selected)
    incremental = tuple(sorted(untouched + sliced.rows))
    # The full rebuild is only an oracle; it never supplies the returned rows.
    full = prepare_daily_aggregate(config, _MART, updated_events)
    if full.status != "ready_offline":
        return LocalRefreshReceipt("failed_offline", (full.reason or "daily_rebuild_failed",))
    if incremental != full.rows:
        return LocalRefreshReceipt("mismatch_offline", ("full_recalculation_mismatch",), days)
    return LocalRefreshReceipt("matched_offline", affected_days=days, rows=incremental)

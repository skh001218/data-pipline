"""Refresh only planned UTC months of a bounded synthetic COUNT/SUM fixture."""
from base64 import b32encode
from dataclasses import dataclass, field
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from .daily_aggregate import _generate_daily_fixture_for_monthly_rollup
from .daily_aggregate_candidate import _Event
from .event_refresh_periods import DirectEventChange, _utc_day, plan_synthetic_event_refresh_periods
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS
from .month_window_boundary import utc_month_start
from .monthly_additive import SyntheticMonthlyAdditive, summarize_synthetic_monthly_additive
from .refresh_overlap import run_synthetic_refresh_once


@dataclass(frozen=True)
class LocalMonthlyRefreshReceipt:
    status: Literal["matched_offline", "mismatch_offline", "failed_offline", "skipped_overlap"]
    reasons: tuple[str, ...] = ()
    affected_months: tuple[date, ...] = ()
    rows: tuple[SyntheticMonthlyAdditive, ...] = ()
    publication_allowed: Literal[False] = field(default=False, init=False)


def refresh_synthetic_monthly_additive(
    config, name: str, updated_events: tuple[_Event, ...],
    prior_rows: tuple[SyntheticMonthlyAdditive, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...],
    changes: tuple[DirectEventChange, ...], confirmed_event_times: tuple[tuple[str, datetime], ...],
    changed_product_keys: tuple[str, ...], key_verified: bool, scratch: Path | None = None,
) -> LocalMonthlyRefreshReceipt:
    """Refresh once; cooperating monthly callers share a private local scratch."""
    # Validate the existing COUNT/SUM declaration before deriving any local lock name.
    try:
        if type(name) is not str:
            raise ValueError
        model = _generate_daily_fixture_for_monthly_rollup(config, name)
        # Encode the validated name without narrowing its schema or using it as a path.
        digest = sha256(model.name.encode("utf-8")).digest()
        mart_id = "monthly_" + b32encode(digest).decode("ascii").rstrip("=").lower()
    except ValueError:
        return LocalMonthlyRefreshReceipt("failed_offline", ("aggregate_configuration_refused",))

    receipt = LocalMonthlyRefreshReceipt("skipped_overlap", ("same_mart_busy",))
    entered = False

    def refresh() -> None:
        nonlocal receipt, entered
        entered = True
        receipt = _refresh_synthetic_monthly_additive(
            config, name, updated_events, prior_rows, events=events, versions=versions,
            changes=changes, confirmed_event_times=confirmed_event_times,
            changed_product_keys=changed_product_keys, key_verified=key_verified,
        )

    try:
        if scratch is None:
            # Standalone calls retain isolation; there is no shared default lock directory.
            with TemporaryDirectory(prefix="synthetic-monthly-refresh-") as private:
                run_synthetic_refresh_once(Path(private), mart_id, refresh)
        else:
            run_synthetic_refresh_once(scratch, mart_id, refresh)
    except (OSError, ValueError):
        if entered:
            raise
        return LocalMonthlyRefreshReceipt("failed_offline", ("synthetic_refresh_lock_unavailable",))
    return receipt


def _refresh_synthetic_monthly_additive(
    config, name: str, updated_events: tuple[_Event, ...],
    prior_rows: tuple[SyntheticMonthlyAdditive, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...],
    changes: tuple[DirectEventChange, ...], confirmed_event_times: tuple[tuple[str, datetime], ...],
    changed_product_keys: tuple[str, ...], key_verified: bool,
) -> LocalMonthlyRefreshReceipt:
    """Use a complete post-change raw snapshot; prior totals are caller-owned."""
    # Require the existing plan to succeed before either aggregate receives input.
    try:
        plan = plan_synthetic_event_refresh_periods(
            events, versions, changes=changes, confirmed_event_times=confirmed_event_times,
            changed_product_keys=changed_product_keys, key_verified=key_verified,
        )
    except ValueError:
        return LocalMonthlyRefreshReceipt("failed_offline", ("invalid_synthetic_refresh_plan_input",))
    if plan.status != "ready_offline":
        return LocalMonthlyRefreshReceipt("failed_offline", plan.reasons)
    months = tuple(period.start for period in plan.month_aggregate)
    selected = set(months)

    if (type(updated_events) is not tuple or len(updated_events) > _MAX_FIXTURE_ROWS
            or type(prior_rows) is not tuple or len(prior_rows) > _MAX_FIXTURE_ROWS):
        return LocalMonthlyRefreshReceipt("failed_offline", ("synthetic_fixture_limit",))
    if any(type(row) is not SyntheticMonthlyAdditive or type(row.month) is not date
           or row.month.day != 1 or type(row.event_count) is not int
           or type(row.amount_minor_sum) is not int for row in prior_rows):
        return LocalMonthlyRefreshReceipt("failed_offline", ("invalid_prior_monthly_rows",))
    if len({row.month for row in prior_rows}) != len(prior_rows):
        return LocalMonthlyRefreshReceipt("failed_offline", ("duplicate_prior_month_key",))

    # Select all raw rows in planned months, not just the changed event IDs.
    affected: list[_Event] = []
    try:
        for row in updated_events:
            if type(row) is not tuple or len(row) != 3 or type(row[1]) is not str:
                raise ValueError
            if utc_month_start(_utc_day(datetime.fromisoformat(row[1]))) in selected:
                affected.append(row)
    except ValueError:
        return LocalMonthlyRefreshReceipt("failed_offline", ("invalid_synthetic_event",))
    try:
        refreshed = summarize_synthetic_monthly_additive(config, name, tuple(affected))
        # Drop selected prior months even when the new snapshot has no rows for them.
        untouched = tuple(row for row in prior_rows if row.month not in selected)
        incremental = tuple(sorted(untouched + refreshed, key=lambda row: row.month))
        # Rebuild from the unfiltered snapshot as an oracle, never as the returned result.
        full = summarize_synthetic_monthly_additive(config, name, updated_events)
    except ValueError as error:
        return LocalMonthlyRefreshReceipt("failed_offline", (str(error),))
    if incremental != full:
        return LocalMonthlyRefreshReceipt("mismatch_offline", ("full_recalculation_mismatch",), months)
    return LocalMonthlyRefreshReceipt("matched_offline", affected_months=months, rows=incremental)

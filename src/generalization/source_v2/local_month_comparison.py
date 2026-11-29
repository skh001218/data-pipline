"""Evaluate only the confirmed UTC months in a synthetic comparison plan."""
from calendar import monthrange
from collections.abc import Mapping
from dataclasses import replace
from datetime import date, timedelta

from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .month_window_boundary import UTCObservationRange
from .previous_period_change import SyntheticMonthChange, compare_synthetic_month_amount


def compare_synthetic_refresh_months(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *,
    observed_from: date, observed_until: date,
) -> tuple[SyntheticMonthChange, ...] | None:
    """Return target-month diagnostics, or None when the comparison plan is held."""
    # Keep a held plan distinct from a ready plan with no affected months.
    if plan.status != "ready_offline" or plan.month_window is None or plan.window_hold_reason is not None:
        return None
    scope = UTCObservationRange(observed_from, observed_until)
    # Forward explicit bounds and the checked snapshot without filling missing days.
    return tuple(compare_synthetic_month_amount(
        daily, month_utc=month.start, observed_from=scope.start, observed_until=scope.end,
    ) for month in plan.month_window)


def refresh_synthetic_month_comparison(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate,
    prior: Mapping[date, SyntheticMonthChange], *,
    result_from: date | None = None, result_until: date | None = None,
    observed_from: date | None = None, observed_until: date | None = None,
) -> tuple[SyntheticMonthChange, ...] | None:
    """Return the full merged candidate for explicit [result_from, result_until).

    Result bounds must be UTC month starts; observation bounds are independent
    UTC dates. The caller must supply a checked post-change daily snapshot that
    satisfies the current calculator's requirements, and prior rows valid for
    the current definition and observation scope. This function cannot attest
    snapshot freshness. Missing dates and outside/partial diagnostics retain the
    existing comparison policy; observation coverage is never inferred.

    Only unaffected in-range prior rows are needed. None means refusal, with no
    candidate or partial rows returned. Neither acceptance nor refusal mutates
    prior or applies, saves, or publishes the candidate.
    """
    if (plan.status != "ready_offline" or plan.month_window is None
            or plan.window_hold_reason is not None
            or daily.status != "ready_offline" or daily.definition_identity is None):
        return None
    # Require both scopes before reading prior rows or invoking the calculator.
    if (type(result_from) is not date or type(result_until) is not date
            or result_from.day != 1 or result_until.day != 1 or result_from >= result_until):
        return None
    if (type(observed_from) is not date or type(observed_until) is not date
            or observed_from >= observed_until):
        return None
    scope = UTCObservationRange(observed_from, observed_until)

    # Intersect the confirmed dependency plan first; overlapping month evidence
    # calculates once. The legacy public comparison function remains unchanged.
    targets = {period.start: period for period in plan.month_window
               if result_from <= period.start < result_until}
    bounded = replace(plan, month_window=tuple(targets[m] for m in sorted(targets)))
    months = []
    month = result_from
    while month < result_until:
        months.append(month)
        month += timedelta(days=monthrange(month.year, month.month)[1])

    # Validate the complete untouched portion before any calculation. Access
    # only requested keys, never iterate the caller's possibly wider mapping.
    untouched = {}
    for month in months:
        if month not in targets:
            row = prior.get(month)
            if not isinstance(row, SyntheticMonthChange) or row.month_utc != month:
                return None
            untouched[month] = row
    try:
        changed = compare_synthetic_refresh_months(
            bounded, daily, observed_from=scope.start, observed_until=scope.end,
        )
    except ValueError:
        # A late calculator refusal must not expose an already calculated prefix.
        return None
    if changed is None:
        return None
    merged = {**untouched, **{row.month_utc: row for row in changed}}
    return tuple(merged[month] for month in months)

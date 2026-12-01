"""Evaluate only the confirmed UTC months in a synthetic comparison plan."""
from calendar import monthrange
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import date, timedelta
from pathlib import Path
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .month_window_boundary import UTCObservationRange
from .previous_period_change import SyntheticMonthChange, compare_synthetic_month_amount
from .refresh_overlap import run_synthetic_refresh_once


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
    selection = _select_synthetic_month_comparison(
        plan, daily, result_from=result_from, result_until=result_until,
        observed_from=observed_from, observed_until=observed_until,
    )
    if selection is None:
        return None
    return _refresh_selected_month_comparison(selection, daily, prior)


@dataclass(frozen=True)
class _MonthComparisonSelection:
    """원본과 prior를 읽지 않는 검증·대상 선정 결과다."""

    plan: SyntheticEventRefreshPeriods
    months: tuple[date, ...]
    scope: UTCObservationRange


def _select_synthetic_month_comparison(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *,
    result_from: date | None, result_until: date | None,
    observed_from: date | None, observed_until: date | None,
) -> _MonthComparisonSelection | None:
    """기존 검증을 공유하되 미확정 계획과 확인된 빈 대상을 구분한다."""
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

    # 확인된 영향월을 명시 기간에 교차하고 중복 월은 한 번만 선정한다.
    targets = {period.start: period for period in plan.month_window
               if result_from <= period.start < result_until}
    bounded = replace(plan, month_window=tuple(targets[m] for m in sorted(targets)))
    months = []
    month = result_from
    while month < result_until:
        months.append(month)
        month += timedelta(days=monthrange(month.year, month.month)[1])

    return _MonthComparisonSelection(bounded, tuple(months), scope)


def _refresh_selected_month_comparison(
    selection: _MonthComparisonSelection, daily: DailyAggregateCandidate,
    prior: Mapping[date, SyntheticMonthChange],
) -> tuple[SyntheticMonthChange, ...] | None:
    """검증된 대상만 계산하며 기존 prior 검증·병합·거부 계약을 유지한다."""
    bounded, months, scope = selection.plan, selection.months, selection.scope
    targets = {period.start for period in bounded.month_window}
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
    changed_by_month = {row.month_utc: row for row in changed}
    if len(changed_by_month) != len(changed) or changed_by_month.keys() != targets:
        return None
    merged = {**untouched, **changed_by_month}
    return tuple(merged[month] for month in months)


def refresh_synthetic_month_comparison_once(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate,
    prior: Mapping[date, SyntheticMonthChange], *, scratch: Path, mart_id: str,
    result_from: date | None = None, result_until: date | None = None,
    observed_from: date | None = None, observed_until: date | None = None,
) -> tuple[Literal["ran_offline", "skipped_overlap"], tuple[SyntheticMonthChange, ...] | None]:
    """공유한 비공개 디렉터리와 mart 잠금 아래 기존 합성 비교를 한 번 실행한다."""
    candidate: tuple[SyntheticMonthChange, ...] | None = None

    def refresh() -> None:
        nonlocal candidate
        # 입력 검사와 직전 행 조회를 포함한 기존 API 전체를 잠금 안에서 실행한다.
        candidate = refresh_synthetic_month_comparison(
            plan, daily, prior, result_from=result_from, result_until=result_until,
            observed_from=observed_from, observed_until=observed_until,
        )

    # 기간을 잠금 키에 넣지 않고 경합 상태와 기존 반환 후보를 분리한다.
    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    return status, candidate

"""Build a local trailing-average candidate only after a full UTC replay agrees."""
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_day_comparison import compare_synthetic_refresh_days
from .local_moving_average_comparison import _require_comparable_period, compare_synthetic_seven_day_average
from .month_window_boundary import UTCObservationRange
from .moving_average import SyntheticSevenDayAverage
from .refresh_overlap import run_synthetic_refresh_once

_Rows = tuple[tuple[date, SyntheticSevenDayAverage], ...]


def refresh_verified_synthetic_seven_day_average(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> _Rows | None:
    """Return a complete verified candidate; the caller owns any adoption.

    A refused plan or non-matching replay returns None. Invalid period, observation
    or fixture evidence raises without returning any candidate rows.
    """
    if plan.status != 'ready_offline':
        return None
    start, end = _require_comparable_period(period, incremental_scope, full_scope)
    assert full_scope is not None  # The shared evidence gate checks its exact type.
    daily = prepare_daily_aggregate(config, name, updated_events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'moving_average_daily_rebuild_failed')
    full_scope.require_days((date.fromisoformat(day) for day, _, _ in daily.rows),
                            reason='moving_average_event_outside_observation')
    delta = compare_synthetic_refresh_days(plan, daily, window_dependency='trailing_7_days', period=period)
    if delta is None:
        return None

    # Splice only requested dates into a new result; reuse retained row objects as-is.
    affected = {row.as_of_utc: row for row in delta}
    combined: dict[date, SyntheticSevenDayAverage] = {}
    for ordinal in range(start, end):
        day = date.fromordinal(ordinal)
        row = affected[day] if day in affected else prior.get(day)
        if row is not None:
            combined[day] = row

    # Rebuild again from raw input, not from the candidate's daily or trailing aggregates.
    reports = compare_synthetic_seven_day_average(
        config, name, combined, updated_events,
        period=period, incremental_scope=incremental_scope, full_scope=full_scope,
    )
    if any(report.status != 'matched_offline' for report in reports):
        return None
    return tuple(combined.items())


def refresh_verified_synthetic_seven_day_average_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    scratch: Path, mart_id: str,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> tuple[Literal['ran_offline', 'skipped_overlap'], _Rows | None]:
    """호출자 지정 마트 잠금 안에서만 검증 후보를 만들고 적용은 호출자에게 맡긴다.

    같은 비공개 디렉터리와 마트 ID는 기간과 관계없이 경합한다.
    경합 시 후보 없이 반환하고 기존 실행의 예외는 그대로 전파한다.
    """
    candidate: _Rows | None = None

    def refresh() -> None:
        nonlocal candidate
        # 입력 조회부터 후보 조립과 전체 대조까지 모두 잠금 획득 뒤에 수행한다.
        candidate = refresh_verified_synthetic_seven_day_average(
            config, name, plan, prior, updated_events,
            period=period, incremental_scope=incremental_scope, full_scope=full_scope,
        )

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    return status, candidate

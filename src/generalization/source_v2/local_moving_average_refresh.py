"""Build a local trailing-average candidate only after a full UTC replay agrees."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_day_comparison import compare_synthetic_refresh_days
from .local_moving_average_comparison import (
    SyntheticSevenDayComparison, _require_comparable_period, compare_synthetic_seven_day_average,
)
from .month_window_boundary import UTCObservationRange
from .moving_average import SyntheticSevenDayAverage
from .refresh_overlap import run_synthetic_refresh_once

_Rows = tuple[tuple[date, SyntheticSevenDayAverage], ...]


@dataclass(frozen=True)
class SyntheticSevenDayRefreshResult:
    """일치 시 전체 후보만, 불일치 시 날짜별 차이만 담는 오프라인 결과다.

    경합과 계획 거부는 비교 불일치와 별개의 상태다. 입력/범위 검증 예외는
    결과로 바꾸지 않고 그대로 전파하며 이 API는 후보를 저장하거나 적용하지 않는다.
    """

    status: Literal['matched_offline', 'mismatch_offline', 'refused_plan', 'skipped_overlap']
    candidate: _Rows | None = None
    differences: tuple[SyntheticSevenDayComparison, ...] = ()


def _refresh_verified_synthetic_seven_day_average(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> SyntheticSevenDayRefreshResult:
    """기존 안전 가드를 공유하고 단 한 번의 날짜별 대조로 결과를 결정한다."""
    if plan.status != 'ready_offline':
        return SyntheticSevenDayRefreshResult('refused_plan')
    start, end = _require_comparable_period(period, incremental_scope, full_scope)
    assert full_scope is not None  # 공용 범위 검증에서 정확한 타입까지 확인한다.
    daily = prepare_daily_aggregate(config, name, updated_events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'moving_average_daily_rebuild_failed')
    full_scope.require_days((date.fromisoformat(day) for day, _, _ in daily.rows),
                            reason='moving_average_event_outside_observation')
    delta = compare_synthetic_refresh_days(plan, daily, window_dependency='trailing_7_days', period=period)
    if delta is None:
        return SyntheticSevenDayRefreshResult('refused_plan')

    # 요청 날짜만 새 결과에 조립하고 유지되는 기존 행 객체는 그대로 재사용한다.
    affected = {row.as_of_utc: row for row in delta}
    combined: dict[date, SyntheticSevenDayAverage] = {}
    for ordinal in range(start, end):
        day = date.fromordinal(ordinal)
        row = affected[day] if day in affected else prior.get(day)
        if row is not None:
            combined[day] = row

    # 원본 재구축 대조는 한 번만 수행하고 동일 보고서로 차이와 후보 채택을 결정한다.
    reports = compare_synthetic_seven_day_average(
        config, name, combined, updated_events,
        period=period, incremental_scope=incremental_scope, full_scope=full_scope,
    )
    differences = tuple(report for report in reports if report.status != 'matched_offline')
    if differences:
        return SyntheticSevenDayRefreshResult('mismatch_offline', differences=differences)
    return SyntheticSevenDayRefreshResult('matched_offline', candidate=tuple(combined.items()))


def refresh_verified_synthetic_seven_day_average(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> _Rows | None:
    """기존 단독 계약대로 완전 일치 후보 또는 None을 반환하며 예외를 그대로 전파한다."""
    return _refresh_verified_synthetic_seven_day_average(
        config, name, plan, prior, updated_events,
        period=period, incremental_scope=incremental_scope, full_scope=full_scope,
    ).candidate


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


def refresh_verified_synthetic_seven_day_average_with_differences_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    scratch: Path, mart_id: str,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> SyntheticSevenDayRefreshResult:
    """동일 비공개 scratch/마트 잠금 안에서 후보 또는 일치 제외 차이를 조립한다.

    행의 평균 None은 관측 누락이며 행 누락이 아니다. 경합에서는 입력 조회와
    계산/대조를 수행하지 않는다. 잠금/입력/범위 오류는 정확히 그대로 전파한다.
    """
    result: SyntheticSevenDayRefreshResult | None = None

    def refresh() -> None:
        nonlocal result
        # 입력 조회부터 차이 필터링과 후보/반환 객체 조립까지 모두 잠금 안이다.
        result = _refresh_verified_synthetic_seven_day_average(
            config, name, plan, prior, updated_events,
            period=period, incremental_scope=incremental_scope, full_scope=full_scope,
        )

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    if status == 'skipped_overlap':
        return SyntheticSevenDayRefreshResult('skipped_overlap')
    assert result is not None
    return result

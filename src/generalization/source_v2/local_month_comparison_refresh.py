"""단일 마트 잠금 안에서 전월 부분 갱신과 독립 전체 대조를 조립한다."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from ._mart_checks import check_return, collect_checks
from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_month_comparison import (
    _refresh_selected_month_comparison, _select_synthetic_month_comparison,
)
from .local_month_comparison_replay import (
    SyntheticMonthComparisonReplay, replay_synthetic_month_comparison,
)
from .previous_period_change import SyntheticMonthChange
from .refresh_overlap import run_synthetic_refresh_once


@dataclass(frozen=True)
class SyntheticMonthComparisonRefreshResult:
    """전체 일치에만 후보를 담고 불일치·월 키 누락은 월별 진단으로 보존한다."""

    status: Literal['matched_offline', 'mismatch_offline', 'refused_refresh',
                    'refused_replay', 'no_targets_offline', 'skipped_overlap']
    candidate: tuple[SyntheticMonthChange, ...] | None = None
    diagnostics: tuple[SyntheticMonthComparisonReplay, ...] = ()


def refresh_verified_synthetic_month_comparison_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    daily: DailyAggregateCandidate, prior: Mapping[date, SyntheticMonthChange],
    full_events: tuple[tuple[str, str, int], ...], *, scratch: Path, mart_id: str,
    result_from: date | None = None, result_until: date | None = None,
    observed_from: date | None = None, observed_until: date | None = None,
    full_result_from: date | None = None, full_result_until: date | None = None,
    full_observed_from: date | None = None, full_observed_until: date | None = None,
) -> SyntheticMonthComparisonRefreshResult:
    """부분 갱신 → 독립 전체 replay → 반환 조립을 한 번의 잠금으로 수행한다.

    daily는 변경 후 검증된 부분 계산용 후보이며 full_events는 호출자가 별도로
    확인한 같은 snapshot의 전체 합성 원본이어야 한다. 이 API가 원본의 독립성이나
    최신성을 증명하지는 않는다. 증분 정의는 실제 daily에서 가져오고 명시한 계산
    기간·관측 범위를 그대로 replay에 전달한다. full 쪽 선언은 별도로 필요하다.

    경합에서는 callback과 입력 조회를 실행하지 않는다. 미확정/잘못된 계획 및
    입력의 거부와 확인된 범위 내 대상 없음을 구분하며 둘 다 전체 대조를 생략한다.
    대상이 없으면 prior도 읽지 않는다. 성공한 부분 갱신에만 replay를 한 번 호출한다.
    정상적인 전월 0 또는 관측 누락의 None은 기존 replay 정책대로 일치 가능하다.
    거부와 불일치에서는 부분 행을 노출하지 않는다. 기존 예외는 전파하며 원본과
    prior를 수정하거나 후보를 저장·반영하지 않는다. 모든 호출은 같은 비공개
    scratch와 mart_id를 공유해야 기존 단독 래퍼와도 경합한다.
    """
    result: SyntheticMonthComparisonRefreshResult | None = None

    def refresh() -> None:
        nonlocal result
        # 원본·prior 조회 없이 공용 검증과 순수 대상 선정을 한 번 수행한다.
        selection = _select_synthetic_month_comparison(
            plan, daily, result_from=result_from, result_until=result_until,
            observed_from=observed_from, observed_until=observed_until,
        )
        if selection is None:
            result = SyntheticMonthComparisonRefreshResult('refused_refresh')
            return
        if not selection.plan.month_window:
            result = SyntheticMonthComparisonRefreshResult('no_targets_offline')
            return
        candidate = _refresh_selected_month_comparison(selection, daily, prior)
        if candidate is None:
            result = SyntheticMonthComparisonRefreshResult('refused_refresh')
            return
        # 실제 부분 계산의 정의·기간·관측 범위와 별도 full 선언으로 한 번 대조한다.
        with collect_checks() as seen:
            reports = replay_synthetic_month_comparison(
                config, name, full_events, {row.month_utc: row for row in candidate},
                incremental_definition_identity=daily.definition_identity,
                incremental_result_from=result_from, incremental_result_until=result_until,
                incremental_observed_from=observed_from, incremental_observed_until=observed_until,
                full_result_from=full_result_from, full_result_until=full_result_until,
                full_observed_from=full_observed_from, full_observed_until=full_observed_until,
            )
            if reports is None:
                result = SyntheticMonthComparisonRefreshResult('refused_replay')
                return
            # 차이와 키 누락은 원래 월 진단으로 보존한다.
            matched = all(report.status == 'matched_offline' for report in reports)
            if matched:
                keys = tuple((row.month_utc,) for row in candidate)
                check_return(keys, ('previous_period_raw',), seen)
                matched = (tuple(month for (month,) in keys)
                           == tuple(report.month_utc for report in reports)
                           == selection.months)
        result = SyntheticMonthComparisonRefreshResult(
            'matched_offline' if matched else 'mismatch_offline',
            candidate=candidate if matched else None, diagnostics=reports,
        )

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    if status == 'skipped_overlap':
        return SyntheticMonthComparisonRefreshResult('skipped_overlap')
    assert result is not None
    return result

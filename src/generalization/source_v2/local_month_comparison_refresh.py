"""단일 마트 잠금 안에서 전월 부분 갱신과 독립 전체 대조를 조립한다."""
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_month_comparison import (
    _refresh_selected_month_comparison, _select_synthetic_month_comparison,
)
from .local_month_comparison_replay import (
    SyntheticMonthComparisonReplay, _capture_full_replay, replay_synthetic_month_comparison,
)
from .month_window_boundary import UTCObservationRange
from .object_rank import MartDefinitionIdentity
from .previous_period_change import SyntheticMonthChange
from .refresh_overlap import run_synthetic_refresh_once


@dataclass(frozen=True)
class SyntheticMonthComparisonRefreshResult:
    """전체 일치에만 후보를 담고 불일치·월 키 누락은 월별 진단으로 보존한다."""

    status: Literal['matched_offline', 'mismatch_offline', 'refused_refresh',
                    'refused_replay', 'no_targets_offline', 'skipped_overlap']
    candidate: tuple[SyntheticMonthChange, ...] | None = None
    diagnostics: tuple[SyntheticMonthComparisonReplay, ...] = ()


# 로컬 수신 payload는 값·식별자·원본·경로 없이 월과 필드 이름만 담는다.
_MonthMismatches = tuple[tuple[date, tuple[str, ...]], ...]
_MismatchSink = Callable[[_MonthMismatches], None]


def _notify_month_mismatches(
    result: SyntheticMonthComparisonRefreshResult, sink: _MismatchSink | None,
) -> None:
    """기존 공통 대조 결과를 소비하고 실제 차이 여러 월을 한 번에 전달한다."""
    if sink is None or result.status != 'mismatch_offline':
        return
    mismatches = tuple(
        (report.month_utc, report.differing_fields) for report in result.diagnostics
        if report.status == 'mismatch_offline' and report.differing_fields
    )
    if not mismatches:
        return
    # 수신 실패만 격리한다. 계산·검증·조립 예외나 BaseException은 삼키지 않는다.
    try:
        sink(mismatches)
    except Exception:
        pass


def refresh_verified_synthetic_month_comparison_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    daily: DailyAggregateCandidate, prior: Mapping[date, SyntheticMonthChange],
    full_events: tuple[tuple[str, str, int], ...], *, scratch: Path, mart_id: str,
    result_from: date | None = None, result_until: date | None = None,
    observed_from: date | None = None, observed_until: date | None = None,
    full_result_from: date | None = None, full_result_until: date | None = None,
    full_observed_from: date | None = None, full_observed_until: date | None = None,
    on_mismatch: _MismatchSink | None = None,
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

    on_mismatch는 호출자가 명시 연결하는 로컬 메모리 수신기(예: list.append)다.
    기본은 무알림이며 실제 차이가 있는 월과 필드 이름 tuple만 잠금 안에서 한 번
    전달한다. 수신기의 Exception은 정상 반환에 영향을 주지 않는다. 파일이나
    외부 전송 수신기를 제공하지 않으며 재시도·저장도 하지 않는다.
    """
    result: SyntheticMonthComparisonRefreshResult | None = None

    def refresh() -> None:
        nonlocal result
        result = _refresh_verified_synthetic_month_comparison(
            config, name, plan, daily, prior, full_events,
            result_from=result_from, result_until=result_until,
            observed_from=observed_from, observed_until=observed_until,
            full_result_from=full_result_from, full_result_until=full_result_until,
            full_observed_from=full_observed_from, full_observed_until=full_observed_until,
        )
        _notify_month_mismatches(result, on_mismatch)

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    if status == 'skipped_overlap':
        return SyntheticMonthComparisonRefreshResult('skipped_overlap')
    assert result is not None
    return result


def _refresh_verified_synthetic_month_comparison(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    daily: DailyAggregateCandidate, prior: Mapping[date, SyntheticMonthChange],
    full_events: tuple[tuple[str, str, int], ...], *,
    result_from: date | None = None, result_until: date | None = None,
    observed_from: date | None = None, observed_until: date | None = None,
    full_result_from: date | None = None, full_result_until: date | None = None,
    full_observed_from: date | None = None, full_observed_until: date | None = None,
) -> SyntheticMonthComparisonRefreshResult:
    """기존 대조 seam과 진단 계약을 두 잠금 래퍼가 한 번씩 재사용한다."""
    # 원본·prior 조회 없이 공용 검증과 순수 대상 선정을 한 번 수행한다.
    selection = _select_synthetic_month_comparison(
        plan, daily, result_from=result_from, result_until=result_until,
        observed_from=observed_from, observed_until=observed_until,
    )
    if selection is None:
        return SyntheticMonthComparisonRefreshResult('refused_refresh')
    if not selection.plan.month_window:
        return SyntheticMonthComparisonRefreshResult('no_targets_offline')
    candidate = _refresh_selected_month_comparison(selection, daily, prior)
    if candidate is None:
        return SyntheticMonthComparisonRefreshResult('refused_refresh')
    # 실제 부분 계산의 정의·기간·관측 범위와 별도 full 선언으로 한 번 대조한다.
    reports = replay_synthetic_month_comparison(
        config, name, full_events, {row.month_utc: row for row in candidate},
        incremental_definition_identity=daily.definition_identity,
        incremental_result_from=result_from, incremental_result_until=result_until,
        incremental_observed_from=observed_from, incremental_observed_until=observed_until,
        full_result_from=full_result_from, full_result_until=full_result_until,
        full_observed_from=full_observed_from, full_observed_until=full_observed_until,
    )
    if reports is None:
        return SyntheticMonthComparisonRefreshResult('refused_replay')
    # 차이와 키 누락은 원래 월 진단을 보존하고 완전 일치에만 전체 후보를 담는다.
    matched = all(report.status == 'matched_offline' for report in reports)
    return SyntheticMonthComparisonRefreshResult(
        'matched_offline' if matched else 'mismatch_offline',
        candidate=candidate if matched else None, diagnostics=reports,
    )


@dataclass(frozen=True)
class SyntheticMonthComparisonReplacementEvidence:
    """독립 원본 오라클이 전체 tuple과 실제 정의·UTC 범위를 검증한 근거다.

    전월은 직전 달력월이며 양수 기준값에만 비율을 계산한다. 정상 0과 관측
    누락의 None도 전체 검증 대상이다. 비교 결과만으로 이 근거를 만들면 안 된다.
    """

    definition_identity: MartDefinitionIdentity
    period: UTCObservationRange
    observation_scope: UTCObservationRange
    full_rows: tuple[SyntheticMonthChange, ...]


@dataclass(frozen=True)
class SyntheticMonthComparisonReplacementResult:
    """기존 진단·정상 증분 후보와 독립 검증된 교체 제안을 별도로 보존한다."""

    diagnostics: SyntheticMonthComparisonRefreshResult
    replacement_candidate: tuple[SyntheticMonthChange, ...] | None = None


_FullVerifier = Callable[
    [MartDefinitionIdentity, UTCObservationRange, UTCObservationRange,
     tuple[SyntheticMonthChange, ...]],
    SyntheticMonthComparisonReplacementEvidence | None,
]


def refresh_verified_synthetic_month_comparison_with_replacement_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    daily: DailyAggregateCandidate, prior: Mapping[date, SyntheticMonthChange],
    full_events: tuple[tuple[str, str, int], ...], *,
    scratch: Path, mart_id: str, verify_full: _FullVerifier | None,
    result_from: date | None = None, result_until: date | None = None,
    observed_from: date | None = None, observed_until: date | None = None,
    full_result_from: date | None = None, full_result_until: date | None = None,
    full_observed_from: date | None = None, full_observed_until: date | None = None,
    on_mismatch: _MismatchSink | None = None,
) -> SyntheticMonthComparisonReplacementResult:
    """동일 마트 잠금 안에서 단 한 번 대조한 전체 행만 독립 검증한다.

    verify_full은 호출자가 신뢰하는 로컬 독립 원본 오라클이다. 실제 정의와
    명시 UTC 출력 기간·관측 범위 및 전체 tuple을 모두 검증한 뒤 근거를 내야
    한다. 콜백의 독립성은 API가 증명하지 못한다. 비교 자체는 검증 근거가 아니다.
    실제 필드 차이가 있어야 한 번 호출하며 누락 단독·일치·거부에는 호출하지
    않는다. 진짜 차이와 누락이 섞여도 전체 tuple 검증이 필요하다. equal copy나
    이전 실행의 tuple은 거부한다. 기존 예외를 전파하며 저장·반영하지 않는다.
    on_mismatch의 로컬 메모리 수신 계약은 일반 API와 같다. 교체 근거가 없어도
    실제 차이는 알리며, 검증과 최종 조립이 성공한 뒤 같은 잠금에서 한 번 전달한다.
    """
    result: SyntheticMonthComparisonReplacementResult | None = None

    def refresh() -> None:
        nonlocal result
        with _capture_full_replay() as captured:
            diagnostics = _refresh_verified_synthetic_month_comparison(
                config, name, plan, daily, prior, full_events,
                result_from=result_from, result_until=result_until,
                observed_from=observed_from, observed_until=observed_until,
                full_result_from=full_result_from, full_result_until=full_result_until,
                full_observed_from=full_observed_from, full_observed_until=full_observed_until,
            )
        candidate: tuple[SyntheticMonthChange, ...] | None = None
        if (verify_full is not None and len(captured) == 1
                and diagnostics.status == 'mismatch_offline'
                and any(report.status == 'mismatch_offline' and report.differing_fields
                        for report in diagnostics.diagnostics)):
            replay = captured[0]
            if type(replay.definition_identity) is MartDefinitionIdentity:
                evidence = verify_full(replay.definition_identity, replay.period,
                                       replay.observation_scope, replay.rows)
                if (type(evidence) is SyntheticMonthComparisonReplacementEvidence
                        and type(evidence.definition_identity) is MartDefinitionIdentity
                        and evidence.definition_identity == replay.definition_identity
                        and type(evidence.period) is UTCObservationRange
                        and evidence.period == replay.period
                        and type(evidence.observation_scope) is UTCObservationRange
                        and evidence.observation_scope == replay.observation_scope
                        and evidence.full_rows is replay.rows):
                    candidate = replay.rows
        # 독립 검증과 최종 결과 조립까지 동일 잠금을 유지한다.
        result = SyntheticMonthComparisonReplacementResult(diagnostics, candidate)
        _notify_month_mismatches(diagnostics, on_mismatch)

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    if status == 'skipped_overlap':
        return SyntheticMonthComparisonReplacementResult(
            SyntheticMonthComparisonRefreshResult('skipped_overlap'),
        )
    assert result is not None
    return result

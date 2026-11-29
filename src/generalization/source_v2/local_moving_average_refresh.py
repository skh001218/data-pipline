"""Build a local trailing-average candidate only after a full UTC replay agrees."""
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_day_comparison import compare_synthetic_refresh_days
from .local_moving_average_comparison import (
    SyntheticSevenDayComparison, _capture_full_replay, _require_comparable_period,
    compare_synthetic_seven_day_average,
)
from .month_window_boundary import UTCObservationRange
from .moving_average import SyntheticSevenDayAverage
from .object_rank import MartDefinitionIdentity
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


# 로컬 메모리 payload는 값·식별자·원본·경로 없이 UTC 날짜와 필드 이름만 담는다.
_DayMismatches = tuple[tuple[date, tuple[str, ...]], ...]
_MismatchSink = Callable[[_DayMismatches], None]


def _notify_day_mismatches(
    result: SyntheticSevenDayRefreshResult, sink: _MismatchSink | None,
) -> None:
    """기존 실제 대조를 재사용하여 여러 날짜의 필드 차이를 한 번에 전달한다."""
    if sink is None or result.status != 'mismatch_offline':
        return
    mismatches = tuple(
        (report.day_utc, report.differing_fields)
        for report in sorted(result.differences, key=lambda row: row.day_utc)
        if report.status == 'mismatch_offline' and report.differing_fields
    )
    if not mismatches:
        return
    # 수신기의 Exception만 격리한다. 계산·검증 예외와 BaseException은 전파한다.
    try:
        sink(mismatches)
    except Exception:
        pass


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
    on_mismatch: _MismatchSink | None = None,
) -> _Rows | None:
    """기존 단독 계약대로 완전 일치 후보 또는 None을 반환하며 예외를 전파한다.

    on_mismatch는 호출자가 명시하는 로컬 메모리 수신기(예: list.append)다.
    기본 None은 무알림이며 날짜 오름차순 실제 필드 차이 tuple만 한 번 전달한다.
    수신기의 Exception만 격리하고 파일/외부 전송·재시도·저장은 제공하지 않는다.
    """
    result = _refresh_verified_synthetic_seven_day_average(
        config, name, plan, prior, updated_events,
        period=period, incremental_scope=incremental_scope, full_scope=full_scope,
    )
    _notify_day_mismatches(result, on_mismatch)
    return result.candidate


def refresh_verified_synthetic_seven_day_average_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    scratch: Path, mart_id: str,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
    on_mismatch: _MismatchSink | None = None,
) -> tuple[Literal['ran_offline', 'skipped_overlap'], _Rows | None]:
    """호출자 지정 마트 잠금 안에서만 검증 후보를 만들고 적용은 호출자에게 맡긴다.

    같은 비공개 디렉터리와 마트 ID는 기간과 관계없이 경합한다.
    경합 시 후보 없이 반환하고 기존 실행의 예외는 그대로 전파한다.
    on_mismatch의 로컬 메모리 수신 계약은 단독 API와 같으며 최종 조립 뒤
    동일 잠금 안에서 한 번 전달한다. 경합·거부·일치·누락 단독은 알리지 않는다.
    """
    candidate: _Rows | None = None

    def refresh() -> None:
        nonlocal candidate
        # 입력 조회부터 후보 조립과 전체 대조까지 모두 잠금 획득 뒤에 수행한다.
        result = _refresh_verified_synthetic_seven_day_average(
            config, name, plan, prior, updated_events,
            period=period, incremental_scope=incremental_scope, full_scope=full_scope,
        )
        candidate = result.candidate
        # 중첩 공개 API로 포워딩하지 않고 최종 후보 조립 뒤 같은 잠금에서 전달한다.
        _notify_day_mismatches(result, on_mismatch)

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    return status, candidate


def refresh_verified_synthetic_seven_day_average_with_differences_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    scratch: Path, mart_id: str,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
    on_mismatch: _MismatchSink | None = None,
) -> SyntheticSevenDayRefreshResult:
    """동일 비공개 scratch/마트 잠금 안에서 후보 또는 일치 제외 차이를 조립한다.

    행의 평균 None은 관측 누락이며 행 누락이 아니다. 경합에서는 입력 조회와
    계산/대조를 수행하지 않는다. 잠금/입력/범위 오류는 정확히 그대로 전파한다.
    on_mismatch는 단독 API와 같은 로컬 메모리 수신기로, 누락을 제외한 실제
    필드 차이만 최종 결과 조립 뒤 같은 잠금 안에서 한 번 전달한다.
    """
    result: SyntheticSevenDayRefreshResult | None = None

    def refresh() -> None:
        nonlocal result
        # 입력 조회부터 차이 필터링과 후보/반환 객체 조립까지 모두 잠금 안이다.
        result = _refresh_verified_synthetic_seven_day_average(
            config, name, plan, prior, updated_events,
            period=period, incremental_scope=incremental_scope, full_scope=full_scope,
        )
        _notify_day_mismatches(result, on_mismatch)

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    if status == 'skipped_overlap':
        return SyntheticSevenDayRefreshResult('skipped_overlap')
    assert result is not None
    return result


@dataclass(frozen=True)
class SyntheticSevenDayReplacementEvidence:
    """신뢰하는 로컬 독립 오라클이 검증을 끝낸 정확한 전체 tuple의 근거다.

    정의는 실제 대조의 daily.definition_identity다. 이 경로의 의미는 UTC 기준
    당일 포함 직전 7일 COUNT/SUM의 7분의 1이며 월 경계에서 초기화하지 않는다.
    관측 결손은 averages=None으로 유지한다. 정의 식별자 자체는 이 고정된
    trailing-7 계산의 독립 검증이나 적용 승인을 대신하지 않는다.
    """

    definition_identity: MartDefinitionIdentity
    period: UTCObservationRange
    observation_scope: UTCObservationRange
    full_rows: _Rows


@dataclass(frozen=True)
class SyntheticSevenDayReplacementResult:
    """기존 진단과 독립 검증된 전체 교체 제안을 분리하며 저장/적용하지 않는다."""

    diagnostics: SyntheticSevenDayRefreshResult
    replacement_candidate: _Rows | None = None


_FullVerifier = Callable[
    [MartDefinitionIdentity, UTCObservationRange, UTCObservationRange, _Rows],
    SyntheticSevenDayReplacementEvidence | None,
]


def refresh_verified_synthetic_seven_day_average_with_replacement_once(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    scratch: Path, mart_id: str,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
    verify_full: _FullVerifier | None,
    on_mismatch: _MismatchSink | None = None,
) -> SyntheticSevenDayReplacementResult:
    """동일 마트 잠금 안에서 한 번 대조한 전체 행만 독립 검증에 전달한다.

    verify_full은 호출자가 신뢰하는 로컬 검증 코드다. 정의/명시 UTC 출력 기간/
    관측 범위/정확한 full tuple을 독립 원본 오라클로 검사한 후 근거 또는 None을
    반환해야 한다. 대조 판정을 검증 근거로 사용해서는 안 된다. API는 임의 코드의
    독립성을 판별할 수 없으므로 신뢰 경계는 이 콜백이며, 복제 tuple은 거부한다.
    단순 누락이나 일치는 검증을 시작하지 않는다. 실제 필드 차이와 누락이 섞여도
    전체 tuple 검증이 필요하다. 콜백 예외를 포함한 기존 예외는 그대로 전파한다.
    on_mismatch의 로컬 메모리 수신 계약은 단독 API와 같다. 교체 근거가 없어도
    실제 차이는 알리며 검증과 최종 조립이 성공한 뒤 동일 잠금에서 한 번 전달한다.
    """
    result: SyntheticSevenDayReplacementResult | None = None

    def refresh() -> None:
        nonlocal result
        with _capture_full_replay() as captured:
            diagnostics = _refresh_verified_synthetic_seven_day_average(
                config, name, plan, prior, updated_events,
                period=period, incremental_scope=incremental_scope, full_scope=full_scope,
            )
        candidate: _Rows | None = None
        # 실제 필드 불일치가 먼저 확인되어야 독립 오라클을 호출할 수 있다.
        if (verify_full is not None and len(captured) == 1
                and any(row.status == 'mismatch_offline' and row.differing_fields
                        for row in diagnostics.differences)):
            replay = captured[0]
            if type(replay.definition_identity) is MartDefinitionIdentity:
                evidence = verify_full(replay.definition_identity, replay.period,
                                       replay.observation_scope, replay.rows)
                if (type(evidence) is SyntheticSevenDayReplacementEvidence
                        and type(evidence.definition_identity) is MartDefinitionIdentity
                        and evidence.definition_identity == replay.definition_identity
                        and type(evidence.period) is UTCObservationRange
                        and evidence.period == replay.period
                        and type(evidence.observation_scope) is UTCObservationRange
                        and evidence.observation_scope == replay.observation_scope
                        and evidence.full_rows is replay.rows):
                    candidate = replay.rows
        # 차이 필터링, 독립 검증, 최종 후보와 반환 객체 조립까지 잠금을 유지한다.
        result = SyntheticSevenDayReplacementResult(diagnostics, candidate)
        _notify_day_mismatches(diagnostics, on_mismatch)

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    if status == 'skipped_overlap':
        return SyntheticSevenDayReplacementResult(SyntheticSevenDayRefreshResult('skipped_overlap'))
    assert result is not None
    return result

"""한 관측 범위의 합성 첫 view cohort를 독립 전체 집계와 대조한다."""
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from .actor_sequence import generate_actor_sequence
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .local_actor_sequence_period import (
    CompleteSequenceHistory, LocalActorSequencePeriods, PeriodKey, StageCounts,
    _aggregate_periods, _counts, _outcomes, _period_key, _periods, _prior, _raw,
    refresh_synthetic_actor_sequence_periods,
)
from .local_actor_sequence_refresh import ActorSequenceChange, _event
from .month_window_boundary import UTCObservationRange


@dataclass(frozen=True)
class LocalActorSequencePeriodComparison:
    """어떤 상태에서도 원시·prior·부분 및 전체 후보 행을 공개하지 않는다."""

    status: Literal['matched_offline', 'mismatch_offline', 'incomparable_offline']
    differences: tuple[PeriodKey, ...] = ()
    reasons: tuple[str, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def _scope(scope, scope_confirmed, prior_confirmed):
    # 행 접근이나 계산에 앞서 호출자가 명시한 공통 범위와 prior 전제를 확인한다.
    if (type(scope) is not UTCObservationRange or scope_confirmed is not True
            or prior_confirmed is not True):
        raise ValueError
    if (type(scope.start) is not date or type(scope.end) is not date
            or scope.start >= scope.end):
        raise ValueError


def _scoped_period(key, scope):
    _period_key(key)
    # 월은 관측 모집단의 최초 view 월이다. 부분 월도 허용하되 범위와 겹쳐야 한다.
    # 월 키의 경계로 raw 관측 범위를 추론하거나 확장하지 않는다.
    window = key[1]
    if window.start >= scope.end or window.end_exclusive <= scope.start:
        raise ValueError


def _scoped_rows(rows, scope):
    checked = _prior(rows)
    for key in checked:
        _scoped_period(key, scope)
    return checked


def _full_periods(model, post) -> dict[PeriodKey, StageCounts]:
    # 이 경로는 prior·영향 기간·부분 결과를 받지 않는다. 모든 시작 cohort를 만든다.
    cohorts = {}
    for row, keys in _outcomes(model, post).values():
        for key in keys:
            cohorts.setdefault(key, []).append(row)
    totals = _aggregate_periods(model, cohorts)
    checked = _prior(totals)
    if checked.keys() != cohorts.keys():
        raise ValueError
    for key, counts in checked.items():
        _counts(counts)
        if counts[0] != len(cohorts[key]):
            raise ValueError
    return checked


def compare_synthetic_actor_sequence_periods(
    config, name: str, history: CompleteSequenceHistory, prior_rows, *,
    changes: tuple[ActorSequenceChange, ...], scope: UTCObservationRange,
    scope_confirmed: bool, prior_confirmed: bool,
) -> LocalActorSequencePeriodComparison:
    """같은 config/name·완전 post 이력을 기존 부분 갱신과 독립 전체 경로에 공유한다.

    scope는 모든 raw 이벤트에 적용할 명시적 반열림 UTC 관측 범위이며,
    scope_confirmed=True로 확인해야 한다. 날짜·월 집계 키에서 추론하지 않는다.
    prior_confirmed=True는 prior가 같은 퍼널 정의, 같은 관측 범위 모집단의
    변경 전 상태이며 UTC 168시간 포함 정책으로 계산되었다는 호출자의 증명이다.
    변경 증거의 before/after와 비퍼널 이벤트도 이 범위 안에 있어야 한다.
    완전성·동일 정의·범위의 출처는 raw 값으로 추론하지 않으며 호출자가 책임진다.

    월은 관측 범위 모집단의 최초 view 일 귀속 월이다. 관측은 달력 월 전체나
    결제 월을 의미하지 않는다. 첫 view부터 UTC 경과 168시간 정각 포함과 실제
    이벤트 순서는 기존 정의를 그대로 사용한다. 전체 actor raw 이력은 자르지 않는다.
    빈 cohort는 행을 만들지 않는 sparse 집계이며 전체 키 합집합에서 값과
    누락·추가를 비교한다. 정렬한 날짜·월 키만 반환한다. 부분 갱신 거부나 잘못된
    raw/후보는 불일치와 구분하여 비교 불가로 원자적으로 반환한다.

    기존 합성 행 상한 및 격리된 인메모리 실행만 재사용한다. 입력을 변경하거나
    저장·적재·교체하지 않고 어느 상태에서도 후보 행이나 예외 원문을 반환하지 않는다.
    """
    try:
        _scope(scope, scope_confirmed, prior_confirmed)
        # 검증 가능한 범위·원시 오류는 부분 갱신과 SQL을 실행하기 전에 거부한다.
        post = _raw(history)
        scope.require_days((row[3].date() for row in post.values()), reason='raw_outside_scope')
        if type(changes) is not tuple or len(changes) > _MAX_FIXTURE_ROWS:
            raise ValueError
        for change in changes:
            if type(change) is not ActorSequenceChange:
                raise ValueError
            for row in (change.before, change.after):
                if row is not None:
                    _event(row)
                    _periods(row[3])
                    scope.require_days((row[3].date(),), reason='change_outside_scope')
        prior = _scoped_rows(prior_rows, scope)
        model = generate_actor_sequence(config, name)
        incremental = refresh_synthetic_actor_sequence_periods(
            config, name, history, prior, changes=changes)
        if (type(incremental) is not LocalActorSequencePeriods
                or incremental.status != 'ready_offline' or incremental.reasons
                or incremental.execution_ready is not False):
            raise ValueError
        selected = _scoped_rows(incremental.rows, scope)
        if (type(incremental.affected_periods) is not tuple
                or len(incremental.affected_periods) > 2 * _MAX_FIXTURE_ROWS):
            raise ValueError
        for key in incremental.affected_periods:
            _scoped_period(key, scope)
        if incremental.affected_periods != tuple(sorted(set(incremental.affected_periods))):
            raise ValueError
        expected = _full_periods(model, post)
        differences = tuple(key for key in sorted(selected.keys() | expected.keys())
                            if selected.get(key) != expected.get(key))
        return LocalActorSequencePeriodComparison(
            'mismatch_offline' if differences else 'matched_offline', differences)
    except Exception:
        # 매핑·구성·계산 오류도 원시 값이나 부분 진단 없이 고정 사유로만 거부한다.
        return LocalActorSequencePeriodComparison(
            'incomparable_offline', reasons=('actor_sequence_period_comparison_rejected',))

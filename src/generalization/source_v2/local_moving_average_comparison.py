"""Compare synthetic incremental trailing averages to a raw-input full replay."""
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .month_window_boundary import UTCObservationRange
from .object_rank import MartDefinitionIdentity
from .moving_average import SyntheticSevenDayAverage, _WINDOW_DAYS, summarize_synthetic_seven_day_average

_Status = Literal['matched_offline', 'mismatch_offline', 'missing_incremental']
_FIELDS = ('window_start', 'averages', 'observed_days', 'missing_days', 'partial_period')


@dataclass(frozen=True)
class SyntheticSevenDayComparison:
    """Per-day comparison only; no action is taken on a difference."""

    day_utc: date
    status: _Status
    differing_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class _FullReplay:
    """대조 자체가 검증한 daily 정의와 동일 실행의 전체 행을 보관한다."""

    definition_identity: MartDefinitionIdentity | None
    period: UTCObservationRange
    observation_scope: UTCObservationRange
    rows: tuple[tuple[date, SyntheticSevenDayAverage], ...]


# 공개 대조의 인자/반환 계약과 기존 호출 스파이를 바꾸지 않는 실행별 수집 통로다.
# 전역 가변 버퍼 대신 context token으로 중첩 실행과 예외 뒤의 이전 상태를 복원한다.
_FULL_REPLAY_CAPTURE: ContextVar[list[_FullReplay] | None] = ContextVar(
    'synthetic_seven_day_full_replay', default=None,
)


@contextmanager
def _capture_full_replay() -> Iterator[list[_FullReplay]]:
    captured: list[_FullReplay] = []
    token = _FULL_REPLAY_CAPTURE.set(captured)
    try:
        yield captured
    finally:
        _FULL_REPLAY_CAPTURE.reset(token)


def compare_synthetic_seven_day_average(
    config, name: str, incremental: Mapping[date, SyntheticSevenDayAverage],
    updated_events: tuple[tuple[str, str, int], ...], *,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> tuple[SyntheticSevenDayComparison, ...]:
    """Replay every date in the shared explicit output period from raw synthetic events.

    The half-open observation scopes must match and cover the trailing context.
    Dates inside an attested range can still lack a daily observation.
    """
    start, end = _require_comparable_period(period, incremental_scope, full_scope)
    assert full_scope is not None  # The shared evidence gate checks its exact type.

    # Validate and rebuild daily buckets from the raw snapshot, never from incremental output.
    daily = prepare_daily_aggregate(config, name, updated_events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'moving_average_daily_rebuild_failed')
    full_scope.require_days((date.fromisoformat(day) for day, _, _ in daily.rows),
                            reason='moving_average_event_outside_observation')

    captured = _FULL_REPLAY_CAPTURE.get()
    full_rows: list[tuple[date, SyntheticSevenDayAverage]] = []
    reports: list[SyntheticSevenDayComparison] = []
    for ordinal in range(start, end):
        day = date.fromordinal(ordinal)
        expected = summarize_synthetic_seven_day_average(daily, as_of_utc=day)
        if captured is not None:
            full_rows.append((day, expected))
        actual = incremental.get(day)
        if actual is None:
            # The full replay still produced a record for this day, even if its average is undefined.
            reports.append(SyntheticSevenDayComparison(day, 'missing_incremental'))
            continue
        if type(actual) is not SyntheticSevenDayAverage or actual.as_of_utc != day:
            raise ValueError('invalid_incremental_moving_average_row')
        if actual.averages is not None and (
            type(actual.averages) is not tuple or len(actual.averages) != 2
            or any(type(value) is not Fraction for value in actual.averages)
        ):
            raise ValueError('invalid_incremental_moving_average_row')
        differences = tuple(field for field in _FIELDS if getattr(actual, field) != getattr(expected, field))
        reports.append(SyntheticSevenDayComparison(day, 'mismatch_offline' if differences else 'matched_offline',
                                                  differences))
    if captured is not None:
        # 전체 기간 대조가 끝난 경우에만 계산된 객체를 한 번 tuple로 고정한다.
        assert period is not None
        captured.append(_FullReplay(daily.definition_identity, period, full_scope, tuple(full_rows)))
    return tuple(reports)


def _require_comparable_period(
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> tuple[int, int]:
    """Validate shared observation evidence before either calculation reads inputs."""
    if type(period) is not UTCObservationRange:
        raise ValueError('moving_average_period_unconfirmed')
    if type(incremental_scope) is not UTCObservationRange or type(full_scope) is not UTCObservationRange:
        raise ValueError('moving_average_observation_unconfirmed')
    if incremental_scope != full_scope:
        raise ValueError('moving_average_observation_mismatch')
    start, end = period.start.toordinal(), period.end.toordinal()
    if start - (_WINDOW_DAYS - 1) < full_scope.start.toordinal() or period.end > full_scope.end:
        raise ValueError('moving_average_window_outside_observation')
    if end - start > _MAX_FIXTURE_ROWS:
        raise ValueError('synthetic_fixture_limit')
    return start, end

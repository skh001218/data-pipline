"""확인된 전체 합성 원본으로 전월 대비 증분 결과를 읽기 전용 재검증한다."""
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, fields
from datetime import date
from typing import Literal

from .daily_aggregate import generate_daily_aggregate
from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .month_window_boundary import UTCObservationRange
from .object_rank import MartDefinitionIdentity
from .previous_period_change import SyntheticMonthChange, compare_synthetic_month_amount


@dataclass(frozen=True)
class SyntheticMonthComparisonReplay:
    """원본 값과 적용 후보를 포함하지 않는 월별 진단만 반환한다."""

    month_utc: date
    status: Literal['matched_offline', 'mismatch_offline', 'missing_incremental']
    differing_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class _FullReplay:
    """동일 실행이 실제 재구축한 정의와 명시 UTC 범위 및 전체 행이다."""

    definition_identity: MartDefinitionIdentity
    period: UTCObservationRange
    observation_scope: UTCObservationRange
    rows: tuple[SyntheticMonthChange, ...]


# 기존 공개 대조 seam을 유지하며 중첩 실행과 예외에도 수집 상태를 복원한다.
_FULL_REPLAY_CAPTURE: ContextVar[list[_FullReplay] | None] = ContextVar(
    'synthetic_month_comparison_full_replay', default=None,
)


@contextmanager
def _capture_full_replay() -> Iterator[list[_FullReplay]]:
    captured: list[_FullReplay] = []
    token = _FULL_REPLAY_CAPTURE.set(captured)
    try:
        yield captured
    finally:
        _FULL_REPLAY_CAPTURE.reset(token)


def _valid_range(start: date | None, end: date | None, *, monthly: bool = False) -> bool:
    return (type(start) is date and type(end) is date and start < end
            and (not monthly or (start.day == 1 and end.day == 1)))


def replay_synthetic_month_comparison(
    config, name: str, full_events: tuple[tuple[str, str, int], ...],
    incremental: Mapping[date, SyntheticMonthChange], *,
    incremental_definition_identity: MartDefinitionIdentity | None = None,
    incremental_result_from: date | None = None,
    incremental_result_until: date | None = None,
    full_result_from: date | None = None,
    full_result_until: date | None = None,
    incremental_observed_from: date | None = None,
    incremental_observed_until: date | None = None,
    full_observed_from: date | None = None,
    full_observed_until: date | None = None,
) -> tuple[SyntheticMonthComparisonReplay, ...] | None:
    """확인된 동일 snapshot의 증분 결과와 독립 전체 재계산을 비교한다.

    호출자는 full_events가 변경 후의 확인된 전체 합성 snapshot임을 보장해야 한다.
    증분 행은 같은 snapshot에서 계산되어야 하며, 전달한 정의 식별자는 실제
    증분 daily 후보의 MartDefinitionIdentity여야 한다. 증분 결과 기간과 관측
    범위 역시 실제 계산 메타데이터여야 한다. 이 API는 그 출처나 최신성을
    증명하지 않는다. full 쪽 기간과 관측 범위도 별도로 명시해야 한다.

    결과 기간은 UTC 월초의 반열림 구간, 관측 범위는 독립적인 UTC 날짜의
    반열림 구간이다. 어느 쪽도 행이나 원본 날짜에서 추정하지 않는다.
    전체 원본은 필터링 없이 기존 prepare 검증에 전달한다. 합성 fixture의
    기존 제한도 그대로 적용한다. 범위 밖 증분 키는 조회하지 않으며, 요청된
    월의 키 부재만 missing_incremental이다. 행 내부 None은 정상 진단 값이다.

    미확정/불일치 메타데이터, 잘못된 입력, 재구축 실패는 None으로 거부한다.
    성공 시 날짜순 frozen 진단만 반환하며 저장, 반영, 잠금 작업은 하지 않는다.
    """
    # 양쪽의 명시 메타데이터 검사를 행 조회 및 월 계산보다 먼저 끝낸다.
    if (not _valid_range(incremental_result_from, incremental_result_until, monthly=True)
            or not _valid_range(full_result_from, full_result_until, monthly=True)
            or (incremental_result_from, incremental_result_until) != (full_result_from, full_result_until)
            or not _valid_range(incremental_observed_from, incremental_observed_until)
            or not _valid_range(full_observed_from, full_observed_until)
            or (incremental_observed_from, incremental_observed_until)
            != (full_observed_from, full_observed_until)
            or not isinstance(incremental_definition_identity, MartDefinitionIdentity)):
        return None

    assert full_result_from is not None and full_result_until is not None
    assert full_observed_from is not None and full_observed_until is not None
    # 원본 제한과 별개로 월 순회도 기존 합성 fixture 상한으로 제한한다.
    month_count = ((full_result_until.year - full_result_from.year) * 12
                   + full_result_until.month - full_result_from.month)
    if month_count > _MAX_FIXTURE_ROWS:
        return None

    # 원본을 순회하기 전에 실제 config를 기존 생성기로 검증하고 정의를 대조한다.
    try:
        definition = generate_daily_aggregate(config, name).definition_identity
    except ValueError:
        return None
    if definition is None or definition != incremental_definition_identity:
        return None
    daily = prepare_daily_aggregate(config, name, full_events)
    # 재구축한 후보 자체의 정의도 확인하여 사전 검사 결과만 신뢰하지 않는다.
    if (daily.status != 'ready_offline' or daily.definition_identity != definition):
        return None

    months = []
    month = full_result_from
    while month < full_result_until:
        months.append(month)
        # 마지막 월 뒤를 불필요하게 계산하지 않아 date.max 경계도 넘지 않는다.
        month = date(month.year + (month.month == 12), month.month % 12 + 1, 1)

    # 요청된 키만 한 번 읽는다. 잘못된 행은 계산 전에 전부 거부한다.
    absent = object()
    rows = tuple(incremental.get(month, absent) for month in months)
    if any(row is not absent and not isinstance(row, SyntheticMonthChange) for row in rows):
        return None
    captured = _FULL_REPLAY_CAPTURE.get()
    full_rows: list[SyntheticMonthChange] = []
    reports = []
    try:
        for month, row in zip(months, rows):
            full = compare_synthetic_month_amount(
                daily, month_utc=month,
                observed_from=full_observed_from, observed_until=full_observed_until,
            )
            if captured is not None:
                full_rows.append(full)
            if row is absent:
                reports.append(SyntheticMonthComparisonReplay(month, 'missing_incremental'))
                continue
            # None 동등성도 포함해 실제로 다른 필드 이름만 선언 순서대로 보고한다.
            different = tuple(f.name for f in fields(SyntheticMonthChange)
                              if getattr(row, f.name) != getattr(full, f.name))
            reports.append(SyntheticMonthComparisonReplay(
                month, 'mismatch_offline' if different else 'matched_offline', different,
            ))
    except ValueError:
        # 뒤늦은 계산 거부에도 중간 진단이나 후보를 노출하지 않는다.
        return None
    if captured is not None:
        # 모든 월 계산과 대조가 성공한 실행에서만 정확한 행 객체를 tuple로 고정한다.
        captured.append(_FullReplay(
            daily.definition_identity, UTCObservationRange(full_result_from, full_result_until),
            UTCObservationRange(full_observed_from, full_observed_until), tuple(full_rows),
        ))
    return tuple(reports)

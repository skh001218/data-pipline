"""동일 UTC 범위의 전체 합성 원시 replay로 순위 진단만 반환한다."""
from collections.abc import Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import timedelta
import sqlite3
from typing import Literal

from .event_refresh_periods import Period, _month, _utc_day
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .local_object_rank_refresh import RankEvent, _execute_rank, _key, _period_in_scope
from .month_window_boundary import UTCObservationRange
from .object_rank import MartDefinitionIdentity, generate_object_rank


@dataclass(frozen=True)
class RankComparisonMetadata:
    """실제 산출 정의·N·그레인·반열림 UTC 관측 범위의 호출자 증명이다."""

    definition_identity: MartDefinitionIdentity
    top_n: int
    grain: Literal['day_aggregate', 'month_aggregate']
    scope: UTCObservationRange
    scope_confirmed: bool


@dataclass(frozen=True)
class CompleteRankSnapshot:
    """관측 범위 전체의 변경 후 N 적용 전 원시임을 호출자가 확인한다."""

    rows: tuple[RankEvent, ...]
    complete: bool


@dataclass(frozen=True)
class RankPeriodDifference:
    period: Period
    differing_fields: tuple[str, ...]


@dataclass(frozen=True)
class LocalObjectRankComparison:
    status: Literal['matched_offline', 'mismatch_offline', 'incomparable_offline']
    differences: tuple[RankPeriodDifference, ...] = ()
    reasons: tuple[str, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def _metadata(metadata, config, name):
    # 행과 원시를 읽기 전에 양쪽 실제 config를 각각 다시 검증한다.
    if (type(metadata) is not RankComparisonMetadata
            or type(metadata.definition_identity) is not MartDefinitionIdentity
            or type(metadata.top_n) is not int
            or metadata.grain not in ('day_aggregate', 'month_aggregate')
            or type(metadata.scope) is not UTCObservationRange
            or metadata.scope_confirmed is not True):
        raise ValueError('explicit_rank_metadata_required')
    if (metadata.grain == 'month_aggregate'
            and (metadata.scope.start.day != 1 or metadata.scope.end.day != 1)):
        raise ValueError('complete_rank_month_scope_required')
    model = generate_object_rank(config, name)
    if (model.definition_identity != metadata.definition_identity
            or model.params != (metadata.top_n,)):
        raise ValueError('rank_definition_or_n_mismatch')
    return model


def _periods(metadata):
    scope = metadata.scope
    count = ((scope.end - scope.start).days if metadata.grain == 'day_aggregate' else
             (scope.end.year - scope.start.year) * 12 + scope.end.month - scope.start.month)
    if count > _MAX_FIXTURE_ROWS:
        raise ValueError('synthetic_fixture_limit')
    periods = []
    day = scope.start
    for _ in range(count):
        period = (Period(day, day + timedelta(days=1))
                  if metadata.grain == 'day_aggregate' else _month(day))
        periods.append(period)
        day = period.end_exclusive
    return tuple(periods)


def _validate_ranks(rows, n):
    if type(rows) is not tuple or len(rows) > min(n, _MAX_FIXTURE_ROWS):
        raise ValueError('invalid_comparison_rank_rows')
    keys, ranks = set(), set()
    # 산출된 tuple 순서를 보존한다. 순서 오류는 보정하지 않고 대조에서 진단한다.
    for row in rows:
        if (type(row) is not tuple or len(row) != 3 or not _key(row[0])
                or type(row[1]) is not int or not 1 <= row[1] <= _MAX_FIXTURE_ROWS
                or type(row[2]) is not int or not 1 <= row[2] <= len(rows)
                or row[0] in keys or row[2] in ranks):
            raise ValueError('invalid_comparison_rank_rows')
        keys.add(row[0])
        ranks.add(row[2])


def _differences(actual, expected):
    # 키별 값과 tuple 내 키 순서를 따로 진단하며 원래 행을 정렬하지 않는다.
    left = {row[0]: row for row in actual}
    right = {row[0]: row for row in expected}
    fields = []
    if left.keys() != right.keys():
        fields.append('object_id')
    for index, name in ((1, 'event_count'), (2, 'object_rank')):
        if any(left[key][index] != right[key][index] for key in left.keys() & right.keys()):
            fields.append(name)
    if left.keys() == right.keys() and tuple(left) != tuple(right):
        fields.append('tuple_order')
    return tuple(fields)


# 호출 국소 수집기는 공개 반환을 확장하지 않으며 중첩 대조에 상속하지 않는다.
_rank_capture = ContextVar('synthetic_rank_capture', default=None)


def compare_synthetic_object_rank(
    incremental_config, full_config, name, incremental_rows, full_raw, *,
    incremental_metadata, full_metadata,
) -> LocalObjectRankComparison:
    """기존 진단 계약을 유지하며 당회 성공 replay만 내부 수집기에 전달한다."""
    capture = _rank_capture.get()
    token = _rank_capture.set(None)
    try:
        return _compare_synthetic_object_rank(
            incremental_config, full_config, name, incremental_rows, full_raw,
            incremental_metadata=incremental_metadata, full_metadata=full_metadata,
            _capture=capture,
        )
    finally:
        _rank_capture.reset(token)


def _compare_synthetic_object_rank(
    incremental_config, full_config, name, incremental_rows, full_raw, *,
    incremental_metadata, full_metadata, _capture=None,
) -> LocalObjectRankComparison:
    """확인된 동일 snapshot의 기존 순위와 독립 전체 원시 replay를 대조한다.

    양쪽 metadata는 실제 산출 정의이며 각각의 config로 재검증한다. 동일한
    정확 int N, 명시 그레인과 확인된 동일 반열림 UTC 관측 범위가 필수다.
    월 범위는 완전한 월로 정렬한다. 모든 메타 검사와 기간 상한 검사는 행
    접근·재계산보다 먼저 끝낸다. 범위의 모든 Period 키가 반드시 있어야 한다.

    full_raw는 해당 범위 전체의 변경 후 원시 tuple(event_id, object_id,
    UTC datetime)만 받는다. 증분·prior·top N 행을 원시 입력으로 사용하지 않는다.
    완전성 및 동일 snapshot 출처 증명은 신뢰하는 호출자의 책임이며, 행에서
    추론하지 않는다. complete=True인 빈 tuple은 확인된 빈 관측 범위다.
    기간별 빈 순위 tuple도 누락과 다르다. 범위 밖 원시나 순위 키를 거부한다.

    기존 합성 행/기간 상한과 SQLite :memory:만 사용한다. 기존 순위 tuple의
    순서와 값을 그대로 비교한다. 일치는 차이 기간 없음, 불일치는 기간·필드만
    반환하며, 비교 불가는 부분 진단 없이 원자적으로 거부한다. 입력을 변경하지
    않으며 순위·교체 후보를 반환하거나 결과를 저장·교체·게시하지 않는다.
    """
    try:
        _metadata(incremental_metadata, incremental_config, name)
        model = _metadata(full_metadata, full_config, name)
        if incremental_metadata != full_metadata:
            raise ValueError('rank_metadata_mismatch')
        periods = _periods(full_metadata)
        if (type(full_raw) is not CompleteRankSnapshot or full_raw.complete is not True
                or type(full_raw.rows) is not tuple):
            raise ValueError('complete_rank_snapshot_required')
        if len(full_raw.rows) > _MAX_FIXTURE_ROWS:
            raise ValueError('synthetic_fixture_limit')
        if not isinstance(incremental_rows, Mapping):
            raise ValueError('invalid_comparison_period_mapping')
        if len(incremental_rows) > _MAX_FIXTURE_ROWS:
            raise ValueError('synthetic_fixture_limit')
        selected = {}
        total = 0
        for period, rows in incremental_rows.items():
            _period_in_scope(period, full_metadata.grain, full_metadata.scope)
            _validate_ranks(rows, full_metadata.top_n)
            total += len(rows)
            if total > _MAX_FIXTURE_ROWS:
                raise ValueError('synthetic_fixture_limit')
            selected[period] = rows
        if selected.keys() != set(periods):
            raise ValueError('missing_comparison_rank_period')

        # 모든 원시를 검증한 뒤 전체 범위를 독립 분할한다. top N으로 줄이지 않는다.
        partitioned = {period: [] for period in periods}
        seen = set()
        for row in full_raw.rows:
            if (type(row) is not tuple or len(row) != 3 or not _key(row[0])
                    or not _key(row[1]) or row[0] in seen):
                raise ValueError('invalid_rank_event_or_duplicate')
            day = _utc_day(row[2])
            full_metadata.scope.require_days((day,), reason='rank_raw_outside_scope')
            period = (Period(day, day + timedelta(days=1))
                      if full_metadata.grain == 'day_aggregate' else _month(day.replace(day=1)))
            partitioned[period].append(row)
            seen.add(row[0])
        differences = []
        full_rows = [] if _capture is not None else None
        for period in periods:
            expected = _execute_rank(model, partitioned[period])
            if full_rows is not None:
                full_rows.append((period, expected))
            fields = _differences(selected[period], expected)
            if fields:
                differences.append(RankPeriodDifference(period, fields))
        if _capture is not None:
            _capture.append(tuple(full_rows))
        return LocalObjectRankComparison(
            'mismatch_offline' if differences else 'matched_offline', tuple(differences))
    except (ValueError, TypeError, KeyError, OverflowError, sqlite3.Error):
        # 호출자 입력과 SQLite의 예외 원문은 진단으로 내보내지 않는다.
        return LocalObjectRankComparison(
            'incomparable_offline', reasons=('invalid_rank_comparison_input',),
        )

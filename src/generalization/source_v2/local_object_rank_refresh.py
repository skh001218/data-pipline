"""명시 확인된 전체 합성 기간을 메모리에서만 재계산한다."""
from collections import Counter
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
import sqlite3
from typing import Literal

from ._mart_checks import check_return, collect_checks, require_check
from .event_refresh_periods import Period, _month, _utc_day, plan_synthetic_event_refresh_periods
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .month_window_boundary import UTCObservationRange
from .object_rank import generate_object_rank


RankRow = tuple[str, int, int]
RankEvent = tuple[str, str, datetime]


@dataclass(frozen=True)
class CompleteRankPeriod:
    """호출자가 해당 기간의 N 적용 전 전체 post-image임을 명시 확인한다."""
    rows: tuple[RankEvent, ...]
    complete: bool


@dataclass(frozen=True)
class LocalObjectRankRefresh:
    status: Literal['ready_offline', 'failed_offline']
    reasons: tuple[str, ...] = ()
    rows: dict[Period, tuple[RankRow, ...]] | None = None
    execution_ready: Literal[False] = field(default=False, init=False)


def _key(value):
    # 원문을 정규화하지 않으며 공백·제어문자·비ASCII 합성 키는 거부한다.
    return type(value) is str and bool(value) and all(33 <= ord(char) <= 126 for char in value)


def _period_in_scope(period, grain, scope):
    if (type(period) is not Period or type(period.start) is not date
            or type(period.end_exclusive) is not date):
        raise ValueError('invalid_rank_period')
    expected = (Period(period.start, period.start + timedelta(days=1))
                if grain == 'day_aggregate' else _month(period.start))
    if (period != expected or (grain == 'month_aggregate' and period.start.day != 1)
            or not scope.start <= period.start < period.end_exclusive <= scope.end):
        raise ValueError('rank_period_outside_scope_or_grain')


def _execute_rank(model, rows):
    """검증된 합성 원시만 메모리에서 기존 SQL·params·검사로 실행한다."""
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('create temp table synthetic_rank_events '
                   '(event_id text primary key, object_id text not null)')
        db.executemany('insert into temp.synthetic_rank_events values (?, ?)',
                       ((event_id, object_id) for event_id, object_id, _ in rows))
        ranked = tuple(db.execute(model.sql, model.params).fetchall())
        db.execute('create temp table synthetic_rank_results '
                   '(object_id text, event_count integer, object_rank)')
        db.executemany('insert into temp.synthetic_rank_results values (?, ?, ?)', ranked)
        require_check('rank_sql', not db.execute(model.rank_check_sql, model.params).fetchall(),
                      'synthetic_rank_check_failed')
        return ranked


def _validated_period_events(period, evidence, post):
    if (type(evidence) is not CompleteRankPeriod or evidence.complete is not True
            or type(evidence.rows) is not tuple):
        raise ValueError('complete_rank_period_required')
    if len(evidence.rows) + len(post) > _MAX_FIXTURE_ROWS:
        raise ValueError('synthetic_fixture_limit')
    for row in evidence.rows:
        if (type(row) is not tuple or len(row) != 3 or not _key(row[0])
                or not _key(row[1]) or row[0] in post):
            raise ValueError('invalid_rank_event_or_duplicate')
        day = _utc_day(row[2])
        if not period.start <= day < period.end_exclusive:
            raise ValueError('rank_input_outside_period')
        post[row[0]] = row[2]
    return evidence.rows


def _checked_rank(model, rows):
    ranked = _execute_rank(model, rows)
    counts = Counter(object_id for _, object_id, _ in rows)
    by_rank = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    expected = tuple((object_id, count, rank) for rank, (object_id, count)
                     in enumerate(by_rank[:model.params[0]], 1))
    require_check('rank_raw', ranked == expected, 'synthetic_rank_raw_mismatch')
    return ranked


def _run_rank_period(config, name, rows, *, period, grain, scope, history_complete):
    if grain not in ('day_aggregate', 'month_aggregate') or type(scope) is not UTCObservationRange:
        raise ValueError('explicit_rank_scope_and_grain_required')
    _period_in_scope(period, grain, scope)
    model = generate_object_rank(config, name)
    raw = _validated_period_events(period, CompleteRankPeriod(rows, history_complete), {})
    return _checked_rank(model, raw)


def refresh_synthetic_object_rank(
    config, name, period_inputs, prior_rows, *, grain, scope, scope_confirmed,
    events, versions, changes, confirmed_event_times, changed_product_keys, key_verified,
) -> LocalObjectRankRefresh:
    """기존 계획의 일/월 영향 기간만 원본 SQL로 계산한 전체 후보를 반환한다.

    grain은 day_aggregate 또는 month_aggregate를 반드시 명시한다. scope는
    UTCObservationRange이며 scope_confirmed=True가 필요하다. period_inputs는
    Period -> CompleteRankPeriod 매핑이다. 각 영향 기간마다 complete=True인
    전체 post-image tuple(event_id, object_id, UTC datetime)이 필요하다.
    확인된 빈 tuple은 빈 기간이며 누락·미확인과 다르다. 완전성 확인은 신뢰하는
    호출자의 책임이고 이 함수는 부분 입력에서 완전성을 추론하지 않는다.
    prior_rows는 같은 정의·그레인·범위의 Period -> 순위 tuple 매핑이다.
    영향 없는 입력 값은 조회하지 않으며 prior 값 객체를 그대로 보존한다.
    실패는 rows=None으로 원자적으로 반환하고 호출자 입력을 변경하지 않는다.
    YAML 기간 계약을 확장하지 않으며 저장·교체·게시하지 않는다.
    """
    try:
        if (grain not in ('day_aggregate', 'month_aggregate')
                or type(scope) is not UTCObservationRange or scope_confirmed is not True
                or key_verified is not True):
            raise ValueError('explicit_rank_scope_grain_and_key_confirmation_required')
        if (not isinstance(period_inputs, Mapping) or not isinstance(prior_rows, Mapping)
                or len(prior_rows) > _MAX_FIXTURE_ROWS):
            raise ValueError('invalid_rank_period_mapping')
        model = generate_object_rank(config, name)
        plan = plan_synthetic_event_refresh_periods(
            events, versions, changes=changes, confirmed_event_times=confirmed_event_times,
            changed_product_keys=changed_product_keys, key_verified=key_verified,
        )
        if plan.status != 'ready_offline':
            return LocalObjectRankRefresh('failed_offline', plan.reasons)
        affected = getattr(plan, grain)
        for period in affected:
            _period_in_scope(period, grain, scope)
        scope.require_days((_utc_day(moment) for change in changes
                            for moment in (change.before, change.after) if moment is not None),
                           reason='rank_change_outside_scope')
        scope.require_days((_utc_day(moment) for _, moment in confirmed_event_times),
                           reason='rank_confirmation_outside_scope')

        # 기존 값은 검증만 하고 재조립하지 않아 영향 없는 값 객체를 보존한다.
        prior_count = 0
        for period, rows in prior_rows.items():
            _period_in_scope(period, grain, scope)
            if type(rows) is not tuple:
                raise ValueError('invalid_prior_rank_rows')
            prior_count += len(rows)
            if prior_count > _MAX_FIXTURE_ROWS:
                raise ValueError('synthetic_fixture_limit')
            seen_objects = set()
            for rank, row in enumerate(rows, 1):
                if (type(row) is not tuple or len(row) != 3 or not _key(row[0])
                        or type(row[1]) is not int or not 1 <= row[1] <= _MAX_FIXTURE_ROWS
                        or type(row[2]) is not int or row[2] != rank
                        or row[0] in seen_objects or rank > model.params[0]):
                    raise ValueError('invalid_prior_rank_rows')
                seen_objects.add(row[0])

        # 영향 기간의 입력만 조회한다. 중복 이벤트는 기간 사이에서도 거부한다.
        selected = {}
        post = {}
        for period in affected:
            evidence = period_inputs[period]
            selected[period] = _validated_period_events(period, evidence, post)

        # 이동·추가의 정확한 after와 삭제의 부재를 전체 post-image에 대조한다.
        if any(not _key(change.event_id) for change in changes):
            raise ValueError('invalid_rank_change_key')
        for change in changes:
            if change.kind == 'deleted':
                if change.event_id in post:
                    raise ValueError('deleted_rank_event_present')
            elif post.get(change.event_id) != change.after:
                raise ValueError('rank_post_image_mismatch')
        for event_id, moment in confirmed_event_times:
            if not _key(event_id) or post.get(event_id) != moment:
                raise ValueError('rank_confirmed_post_image_mismatch')

        refreshed = {}
        for period, rows in selected.items():
            with collect_checks() as seen:
                ranked = _checked_rank(model, rows)
                check_return(tuple((period.start, key) for key, _, _ in ranked),
                             ('rank_sql', 'rank_raw'), seen)
            refreshed[period] = ranked
        # 모든 기간이 성공한 뒤에만 전체 후보를 조립한다.
        candidate = dict(prior_rows)
        candidate.update(refreshed)
        return LocalObjectRankRefresh('ready_offline', rows=candidate)
    except (ValueError, TypeError, KeyError, OverflowError, sqlite3.Error) as error:
        reason = str(error) if isinstance(error, ValueError) else 'invalid_rank_refresh_input'
        return LocalObjectRankRefresh('failed_offline', (reason,))

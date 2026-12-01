"""완전한 합성 원시 이력으로 첫 view UTC 일·월 집계 후보만 만든다."""
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Literal

import duckdb

from ._mart_checks import check_return, collect_checks, require_check
from .actor_sequence import generate_actor_sequence
from .event_refresh_periods import Period, _month
from .local_actor_sequence_refresh import (
    ActorSequenceChange, SequenceEvent, SequenceRow, _checked_sequence, _direct_sequence, _event, _validated_rows,
)
from .event_time_join_local import _MAX_FIXTURE_ROWS

PeriodKey = tuple[str, Period]
StageCounts = tuple[int, int, int]


@dataclass(frozen=True)
class CompleteSequenceHistory:
    """영향 사용자만이 아닌 전체 합성 모집단의 변경 후 원시 이력이다.

    complete=True는 같은 기간에 남는 무영향 사용자까지 모두 제공했다는
    호출자의 명시적 증거다. 빈 tuple도 완전성이 확인된 경우만 허용한다.
    """
    rows: tuple[SequenceEvent, ...]
    complete: bool


@dataclass(frozen=True)
class LocalActorSequencePeriods:
    status: Literal['ready_offline', 'failed_offline']
    reasons: tuple[str, ...] = ()
    rows: dict[PeriodKey, StageCounts] | None = None
    affected_periods: tuple[PeriodKey, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def _periods(timestamp):
    # 결제·관측 시각에서 역산하지 않고 선택한 원시 view UTC만 사용한다.
    day = timestamp.date()
    return (('day', Period(day, day + timedelta(days=1))),
            ('month', _month(day.replace(day=1))))


def _period_key(key):
    if (type(key) is not tuple or len(key) != 2 or key[0] not in ('day', 'month')
            or type(key[1]) is not Period or type(key[1].start) is not date
            or type(key[1].end_exclusive) is not date):
        raise ValueError
    grain, window = key
    expected = (Period(window.start, window.start + timedelta(days=1)) if grain == 'day'
                else _month(window.start.replace(day=1)))
    if window != expected:
        raise ValueError


def _counts(row, *, empty=False):
    if (type(row) is not tuple or len(row) != 3
            or any(type(v) is not int for v in row)
            or not 0 <= row[2] <= row[1] <= row[0] <= _MAX_FIXTURE_ROWS
            or (not empty and row[0] == 0)):
        raise ValueError


def _prior(prior):
    if not isinstance(prior, Mapping) or len(prior) > 2 * _MAX_FIXTURE_ROWS:
        raise ValueError
    result = {}
    # 검증한 행 객체를 보존하고 외부 매핑을 다시 읽지 않는다.
    for key, counts in prior.items():
        _period_key(key)
        _counts(counts)
        if key in result or len(result) >= 2 * _MAX_FIXTURE_ROWS:
            raise ValueError
        result[key] = counts
    return result


def _raw(history):
    if (type(history) is not CompleteSequenceHistory or history.complete is not True
            or type(history.rows) is not tuple or len(history.rows) > _MAX_FIXTURE_ROWS):
        raise ValueError
    result = {}
    for row in history.rows:
        _event(row)
        # 표현할 수 없는 날짜·월 경계도 원자적으로 거부한다.
        _periods(row[3])
        if row[:2] in result:
            raise ValueError
        result[row[:2]] = row
    return result


def _outcomes(model, raw):
    rows = _checked_sequence(model, tuple(raw.values()))
    checked = {}
    for row in rows:
        if type(row) is not tuple or len(row) != 5 or row[0] in checked:
            raise ValueError
        checked[row[0]] = row
    checked = _validated_rows(checked)
    if set(checked) != {row[0] for row in raw.values() if row[2] == 'view'}:
        raise ValueError
    result = {}
    expected_periods = {}
    for actor, row in checked.items():
        # 동일 실행의 (actor_id, start_event_id)로 원시 view를 정확히 연결한다.
        start = raw[(actor, row[1])]
        if start[2] != 'view':
            raise ValueError
        for event_id, action in zip(row[2:4], ('cart', 'order_paid')):
            if event_id is not None and raw[(actor, event_id)][2] != action:
                raise ValueError
        result[actor] = (row, _periods(start[3]))
        timestamp = start[3]
        expected_periods[actor] = (('day', timestamp.date()), ('month', date(timestamp.year, timestamp.month, 1)))
    require_check(
        'ordered_cohort_raw',
        {actor: tuple((grain, period.start) for grain, period in periods)
         for actor, (_, periods) in result.items()} == expected_periods,
        'independent_actor_cohort_mismatch',
    )
    return result


def _aggregate_periods(model, cohorts):
    """선정된 기간만 기존 stage SQL·불변식으로 같은 cohort를 집계한다."""
    if not cohorts:
        return {}
    result = {}
    with duckdb.connect(':memory:', config={
        'threads': '1', 'enable_external_access': 'false',
        'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false',
    }) as db:
        db.execute("set TimeZone = 'UTC'")
        db.execute('create table synthetic_actor_sequence_result '
                   '(actor_id varchar, start_event_id varchar, cart_event_id varchar, '
                   'paid_event_id varchar, sequence_status varchar)')
        for key, rows in cohorts.items():
            db.execute('delete from synthetic_actor_sequence_result')
            if rows:
                db.executemany('insert into synthetic_actor_sequence_result values (?, ?, ?, ?, ?)', rows)
            if db.execute(model.actor_grain_check_sql).fetchall():
                raise ValueError
            db.execute('drop table if exists synthetic_actor_stage_reach')
            db.sql(model.stage_reach_sql).create('synthetic_actor_stage_reach')
            if db.execute(model.reach_check_sql).fetchall():
                raise ValueError
            counts = db.table('synthetic_actor_stage_reach').fetchall()
            if len(counts) != 1:
                raise ValueError
            result[key] = counts[0]
    return result


def _checked_period_counts(model, cohorts):
    totals = _aggregate_periods(model, cohorts)
    if not isinstance(totals, Mapping) or set(totals) != set(cohorts):
        raise ValueError('actor_period_keys_mismatch')
    for counts in totals.values():
        _counts(counts, empty=True)
    require_check('ordered_monotone', all(0 <= paid <= cart <= view for view, cart, paid in totals.values()),
                  'ordered_stage_counts_increase')
    expected = {key: (len(rows), sum(row[2] is not None for row in rows),
                      sum(row[4] == 'reached' for row in rows)) for key, rows in cohorts.items()}
    require_check('ordered_period_raw', totals == expected, 'independent_actor_period_counts_mismatch')
    return {key: counts for key, counts in totals.items() if counts[0]}


def _run_ordered_periods(config, name, rows, *, history_complete):
    raw = _raw(CompleteSequenceHistory(rows, history_complete))
    model = generate_actor_sequence(config, name)
    cohorts = {}
    for row, periods in _outcomes(model, raw).values():
        for key in periods:
            cohorts.setdefault(key, []).append(row)
    return _checked_period_counts(model, cohorts)


def _direct_affected_counts(raw, affected):
    starts = {(grain, period.start) for grain, period in affected}
    totals = {}
    for actor, view_id, cart_id, _, status in _direct_sequence(raw.values()).values():
        day = raw[actor, view_id][3].date()
        for key in (('day', day), ('month', date(day.year, day.month, 1))):
            if key in starts:
                views, carts, paid = totals.get(key, (0, 0, 0))
                totals[key] = (views + 1, carts + (cart_id is not None), paid + (status == 'reached'))
    return totals


def refresh_synthetic_actor_sequence_periods(
    config, name: str, history: CompleteSequenceHistory,
    prior_rows: Mapping[PeriodKey, StageCounts], *, changes: tuple[ActorSequenceChange, ...],
) -> LocalActorSequencePeriods:
    """첫 view 기준 영향 일·월의 변경 후 전체 cohort만 교체한 후보다.

    prior는 같은 정의·모집단과 UTC 경과 168시간 포함 정책으로 계산한
    직전 합성 후보여야 한다. 이전 정책 결과를 소급 채택하거나 마이그레이션하지
    않는다. 완전한 post와 정확한
    before/after 변경 증거로 영향 사용자의 이전 원시 이력을 복원한다.
    기존 #372 실행기를 재사용하며 순서 충족 시 168시간 정각도 도달에 포함한다.
    미변경 사용자를 포함한 전체 post 결과에서 영향 기간 cohort를 선택하고,
    확인된 빈 기간만 제거한다. 영향 밖 prior 행은 같은 객체로 유지한다.
    저장·운영 적재 없이 모든 검증 성공 후에만 두 집계 후보를 공개한다.
    """
    try:
        prior = _prior(prior_rows)
        post = _raw(history)
        model = generate_actor_sequence(config, name)
        if type(changes) is not tuple or len(changes) > _MAX_FIXTURE_ROWS:
            raise ValueError
        active, keys, actors = [], set(), set()
        for change in changes:
            if (type(change) is not ActorSequenceChange
                    or change.kind not in ('added', 'modified', 'deleted')
                    or (change.before is None) != (change.kind == 'added')
                    or (change.after is None) != (change.kind == 'deleted')):
                raise ValueError
            images = tuple(e for e in (change.before, change.after) if e is not None)
            for row in images:
                _event(row)
                _periods(row[3])
            image_keys = {e[:2] for e in images}
            if keys & image_keys:
                raise ValueError
            keys.update(image_keys)
            if len(keys) > _MAX_FIXTURE_ROWS:
                raise ValueError
            if change.after is not None and post.get(change.after[:2]) != change.after:
                raise ValueError
            if change.before is not None and (change.after is None or change.before[:2] != change.after[:2]):
                if change.before[:2] in post:
                    raise ValueError
            if change.before != change.after:
                active.append(change)
                actors.update(e[0] for e in images)
        if not active:
            return LocalActorSequencePeriods('ready_offline', rows=prior)

        # 영향 사용자의 전체 post를 역적용한다. 삭제와 actor 이동도 포함한다.
        before = {key: row for key, row in post.items() if row[0] in actors}
        for change in active:
            if change.after is not None:
                del before[change.after[:2]]
            if change.before is not None:
                if change.before[:2] in before:
                    raise ValueError
                before[change.before[:2]] = change.before
        if len(before) > _MAX_FIXTURE_ROWS:
            raise ValueError
        previous = _outcomes(model, before)
        current = _outcomes(model, post)
        affected = {key for outcome in (previous, current) for actor, (_, periods) in outcome.items()
                    if actor in actors for key in periods}
        ordered = tuple(sorted(affected))
        cohorts = {key: [] for key in ordered}
        for row, periods in current.values():
            for key in periods:
                if key in cohorts:
                    cohorts[key].append(row)
        with collect_checks() as seen:
            replacements = _checked_period_counts(model, cohorts)
            candidate = {key: row for key, row in prior.items() if key not in affected}
            candidate.update(replacements)
            if len(candidate) > 2 * _MAX_FIXTURE_ROWS:
                raise ValueError
            # Read the affected results from the final merge and count them from the raw post-image.
            actual = {(grain, period.start): counts for (grain, period), counts in candidate.items()
                      if (grain, period) in affected}
            require_check('ordered_refresh_raw',
                          replacements.keys() <= affected and actual == _direct_affected_counts(post, affected),
                          'independent_actor_period_refresh_mismatch')
            check_return(tuple((grain, period.start) for grain, period in candidate),
                         ('ordered_monotone', 'ordered_period_raw', 'ordered_refresh_raw'), seen)
        return LocalActorSequencePeriods('ready_offline', rows=candidate, affected_periods=ordered)
    except Exception:
        # 원시 값·예외 메시지를 포함하지 않는 고정 진단으로 후보 전체를 거부한다.
        return LocalActorSequencePeriods('failed_offline', ('actor_sequence_period_rejected',))

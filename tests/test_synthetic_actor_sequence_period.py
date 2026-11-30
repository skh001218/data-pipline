"""첫 view UTC 귀속 부분 집계를 독립 원시 이력 오라클로 확인한다."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone, date
import random

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_actor_sequence_period as local
from generalization.source_v2.local_actor_sequence_refresh import ActorSequenceChange
from generalization.source_v2.event_refresh_periods import Period
from test_elp_source_validate import _example

T = datetime(2026, 1, 31, 23, tzinfo=timezone.utc)


def event(actor, key, action='view', at=T):
    return actor, key, action, at


def period(grain, at):
    start = at.date() if grain == 'day' else at.date().replace(day=1)
    end = start + timedelta(days=1) if grain == 'day' else (
        start.replace(year=start.year + 1, month=1) if start.month == 12
        else start.replace(month=start.month + 1))
    return grain, Period(start, end)


def oracle(raw):
    # 오라클은 제품 SQL·계산 보조 함수를 호출하지 않는다.
    result = {}
    for actor in {e[0] for e in raw}:
        events = sorted((e for e in raw if e[0] == actor), key=lambda e: (e[3], e[1]))
        cursor, chosen = -1, []
        for action in ('view', 'cart', 'order_paid'):
            cursor = next((i for i in range(cursor + 1, len(events)) if events[i][2] == action), len(events))
            if cursor == len(events):
                break
            chosen.append(events[cursor])
        if not chosen:
            continue
        counts = (1, int(len(chosen) >= 2), int(len(chosen) == 3 and
                  chosen[2][3] - chosen[0][3] <= timedelta(hours=168)))
        for grain in ('day', 'month'):
            key = period(grain, chosen[0][3])
            result[key] = tuple(a + b for a, b in zip(result.get(key, (0, 0, 0)), counts))
    return result


def run(before, post, changes, prior=None):
    return local.refresh_synthetic_actor_sequence_periods(
        _load(_example()), 'view_to_paid_funnel', local.CompleteSequenceHistory(post, True),
        oracle(before) if prior is None else prior, changes=changes)


def test_january_view_february_paid_and_status_semantics():
    rows = [event('paid', '01'), event('paid', '02', 'cart'),
            event('paid', '03', 'order_paid', T + timedelta(hours=2)),
            event('view_only', '01'), event('cart_only', '01'), event('cart_only', '02', 'cart'),
            event('no_view', '02', 'cart'), event('no_view', '03', 'order_paid')]
    for delta in (-1, 0, 1):
        a = str(delta)
        rows += [event(a, 'z', 'cart'), event(a, 'Z'), event(a, 'A', 'cart'),
                 event(a, '~', 'order_paid', T + timedelta(hours=168, microseconds=delta))]
    rows = tuple(rows)
    snapshot = deepcopy(rows)
    result = run((), rows, tuple(ActorSequenceChange('added', None, e) for e in rows))
    assert result.status == 'ready_offline' and result.rows == oracle(rows)
    assert result.rows == {period(g, T): (6, 5, 3) for g in ('day', 'month')}
    assert rows == snapshot
    assert result.execution_ready is False
    print('Jan 31 first view / Feb 1 paid: January cohort; view/cart incomplete; 168h -1us reached, exact reached, +1us outside; raw paid times unchanged')


def test_move_delete_empty_late_cart_and_paid_preserve_unaffected(monkeypatch):
    old = T.replace(hour=23, minute=59, second=59, microsecond=999999)
    new = old + timedelta(microseconds=1)
    keep = T - timedelta(days=20)
    before = (event('move', '01', at=old), event('move', '02', 'cart', new),
              event('stay', '01', at=old), event('drop', '01', at=keep),
              event('far', '01', at=T + timedelta(days=50)),
              event('unchanged_jan', '01', at=old), event('unchanged_feb', '01', at=new))
    changes = (ActorSequenceChange('modified', before[0], event('move', '01', at=new)),
               ActorSequenceChange('deleted', before[3], None),
               ActorSequenceChange('added', None, event('stay', '02', 'cart', new)),
               ActorSequenceChange('added', None, event('stay', '03', 'order_paid', new)))
    post = tuple(e for e in before if e not in (before[0], before[3])) + tuple(c.after for c in changes if c.after)
    prior = oracle(before)
    aggregate = local._aggregate_periods
    calls = []
    def spy(model, cohorts):
        calls.extend(cohorts)
        return aggregate(model, cohorts)
    monkeypatch.setattr(local, '_aggregate_periods', spy)
    result = run(before, post, changes, prior)
    assert result.rows == oracle(post)
    expected = {period(g, at) for g in ('day', 'month') for at in (old, new, keep)}
    assert set(result.affected_periods) == expected == set(calls)
    assert len(calls) == len(expected)
    assert period('day', keep) not in result.rows
    for grain in ('day', 'month'):
        key = period(grain, T + timedelta(days=50))
        assert key not in calls and result.rows[key] is prior[key]
    assert result.rows[period('day', old)] == (2, 1, 1)
    assert result.rows[period('day', new)] == (2, 1, 0)
    assert result.rows[period('month', old)] == (2, 1, 1)
    print('UTC midnight/month move + delete + late cart/paid: old/new union; remaining cohort included; confirmed empty day removed; far aggregates=0, prior row identity preserved')


def test_late_payment_refreshes_first_view_period_only():
    before = (event('a', '01'), event('a', '02', 'cart'))
    paid = event('a', '03', 'order_paid', T + timedelta(hours=2))
    result = run(before, (*before, paid), (ActorSequenceChange('added', None, paid),))
    assert result.rows == oracle((*before, paid))
    assert set(result.affected_periods) == {period(g, T) for g in ('day', 'month')}


def test_first_view_deletion_uses_actual_next_selected_view():
    before = (event('a', '01'), event('a', '02', at=T + timedelta(days=3)),
              event('a', '03', 'cart', T + timedelta(days=4)))
    result = run(before, before[1:], (ActorSequenceChange('deleted', before[0], None),))
    assert result.rows == oracle(before[1:])
    assert set(result.affected_periods) == {period(g, t) for g in ('day', 'month') for t in (T, before[1][3])}
    assert period('day', T) not in result.rows and period('month', T) not in result.rows


def test_random_partial_matches_independent_full_raw_oracle():
    rng = random.Random(373)
    for _ in range(20):
        before = tuple(event(str(a), str(i), rng.choice(('view', 'cart', 'order_paid', 'search')),
                             T + timedelta(hours=rng.randrange(-100, 250)))
                       for a in range(8) for i in range(5))
        removed = rng.choice(before)
        added = event(removed[0], removed[1], rng.choice(('view', 'cart', 'order_paid')),
                      T + timedelta(hours=rng.randrange(-100, 250)))
        post = tuple(added if e == removed else e for e in before)
        result = run(before, post, (ActorSequenceChange('modified', removed, added),))
        assert result.status == 'ready_offline' and result.rows == oracle(post)
    print('20 seeded partial refreshes matched independent Python full raw-history oracle')


@pytest.mark.parametrize('case', ['missing_after', 'incomplete', 'duplicate', 'naive', 'nonutc',
    'limit', 'bad_change', 'duplicate_change', 'old_delete', 'bad_prior_range', 'bad_prior_stage',
    'bad_stage', 'stage_failure', 'sequence_failure', 'missing_start', 'overflow', 'missing_history'])
def test_atomic_rejections(case, monkeypatch):
    view = event('a', '01')
    paid = event('a', '03', 'order_paid', T + timedelta(hours=2))
    before = (view, event('a', '02', 'cart'))
    post = (*before, paid)
    changes = (ActorSequenceChange('added', None, paid),)
    prior = oracle(before)
    history = local.CompleteSequenceHistory(post, True)
    if case == 'missing_after': history = replace(history, rows=before)
    elif case == 'incomplete': history = replace(history, complete=False)
    elif case == 'duplicate': history = replace(history, rows=post * 2)
    elif case in ('naive', 'nonutc', 'overflow'):
        at = (T.replace(tzinfo=None) if case == 'naive' else
              T.astimezone(timezone(timedelta(hours=9))) if case == 'nonutc' else
              datetime.max.replace(tzinfo=timezone.utc))
        bad = event('a', '01', at=at)
        history = replace(history, rows=(bad, *post[1:]))
    elif case == 'limit': history = replace(history, rows=tuple(event('a', str(i)) for i in range(257)))
    elif case == 'bad_change': changes = (replace(changes[0], kind='modified'),)
    elif case == 'duplicate_change': changes *= 2
    elif case == 'old_delete': changes = (ActorSequenceChange('deleted', view, None),)
    elif case == 'bad_prior_range': prior = {('month', Period(date(2026, 1, 2), date(2026, 2, 1))): (1, 1, 0)}
    elif case == 'bad_prior_stage': prior = {period('day', T): (1, 0, 1)}
    elif case == 'bad_stage': monkeypatch.setattr(local, '_aggregate_periods', lambda *args: {period('day', T): (1, 0, 1)})
    elif case == 'stage_failure':
        original = local.generate_actor_sequence
        monkeypatch.setattr(local, 'generate_actor_sequence', lambda *a: replace(original(*a), reach_check_sql='select 1'))
    elif case == 'sequence_failure':
        def broken(*args): raise ValueError('PRIVATE timestamp')
        monkeypatch.setattr(local, '_execute_sequence', broken)
    elif case == 'missing_start': monkeypatch.setattr(local, '_execute_sequence', lambda *args: (('a', 'missing', None, None, 'not_reached'),))
    elif case == 'missing_history': history = None
    snapshot, identities = deepcopy(prior), dict(prior)
    result = local.refresh_synthetic_actor_sequence_periods(_load(_example()), 'view_to_paid_funnel', history, prior, changes=changes)
    assert result.status == 'failed_offline' and result.rows is None
    assert result.reasons == ('actor_sequence_period_rejected',)
    assert result.affected_periods == () and 'PRIVATE' not in repr(result)
    assert prior == snapshot and all(prior[k] is v for k, v in identities.items())


def test_no_changes_preserves_objects_without_calculation(monkeypatch):
    raw = (event('a', '01'),)
    prior = oracle(raw)
    def forbidden(*args): raise AssertionError('no calculation')
    monkeypatch.setattr(local, '_execute_sequence', forbidden)
    monkeypatch.setattr(local, '_aggregate_periods', forbidden)
    for changes in ((), (ActorSequenceChange('modified', raw[0], raw[0]),)):
        result = run(raw, raw, changes, prior)
        assert result.rows == prior and all(result.rows[k] is v for k, v in prior.items())
        assert result.affected_periods == ()


def test_all_deleted_confirmed_empty():
    raw = (event('a', '01'),)
    result = run(raw, (), (ActorSequenceChange('deleted', raw[0], None),))
    assert result.status == 'ready_offline' and result.rows == {}


def test_cart_deletion_and_actor_move_update_original_cohorts():
    before = (event('a', '01'), event('a', '02', 'cart'),
              event('a', '03', 'order_paid', T + timedelta(hours=2)),
              event('b', '01', at=T + timedelta(days=3)))
    moved = event('b', '02', 'cart', T + timedelta(days=4))
    changes = (ActorSequenceChange('modified', before[1], moved),)
    post = (before[0], *before[2:], moved)
    result = run(before, post, changes)
    assert result.status == 'ready_offline' and result.rows == oracle(post)
    assert result.rows[period('day', T)] == (1, 0, 0)
    assert result.rows[period('day', before[3][3])] == (1, 1, 0)
    print('cart actor move: both actual first-view cohorts updated, paid without cart excluded')


def test_existing_sql_and_isolated_connections_reused(monkeypatch):
    before = (event('a', '01'), event('a', '02', 'cart'), event('keep', '01'))
    paid = event('a', '03', 'order_paid', T + timedelta(hours=2))
    model = local.generate_actor_sequence(_load(_example()), 'view_to_paid_funnel')
    connect = local.duckdb.connect
    statements, connections = [], []
    class Tracked:
        def __init__(self, db): self.db = db
        def __enter__(self): return self
        def __exit__(self, *_): self.db.close()
        def execute(self, sql, *args):
            statements.append(sql)
            return self.db.execute(sql, *args)
        def executemany(self, sql, rows): return self.db.executemany(sql, rows)
        def sql(self, sql):
            statements.append(sql)
            return self.db.sql(sql)
        def table(self, name): return self.db.table(name)
    def isolated(target, *, config):
        assert target == ':memory:'
        assert config == {'threads': '1', 'enable_external_access': 'false',
                          'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false'}
        db = connect(target, config=config)
        connections.append(db)
        return Tracked(db)
    monkeypatch.setattr(local.duckdb, 'connect', isolated)
    result = run(before, (*before, paid), (ActorSequenceChange('added', None, paid),))
    assert result.rows == oracle((*before, paid))
    assert len(connections) == 3
    assert statements.count(model.sql) == 2
    assert statements.count(model.stage_reach_sql) == 2
    assert statements.count(model.reach_check_sql) == 2
    assert statements.count("set TimeZone = 'UTC'") == 3
    for db in connections:
        with pytest.raises(local.duckdb.Error): db.execute('select 1')
    print('existing #372 sequence executor + verbatim stage/reach SQL; all DuckDB connections memory-only, single-thread, UTC, external/extensions off, closed')


def test_prior_single_read_and_reject_missing_period_totals(monkeypatch):
    before = (event('a', '01'), event('far', '01', at=T + timedelta(days=50)))
    paid = event('a', '02', 'order_paid', T + timedelta(hours=2))
    class Once(dict):
        scans = 0
        def items(self):
            self.scans += 1
            assert self.scans == 1
            return super().items()
    prior = Once(oracle(before))
    result = run(before, (*before, paid), (ActorSequenceChange('added', None, paid),), prior)
    assert result.rows == oracle((*before, paid)) and prior.scans == 1
    monkeypatch.setattr(local, '_aggregate_periods', lambda *args: {})
    result = run(before, (*before, paid), (ActorSequenceChange('added', None, paid),))
    assert result.status == 'failed_offline' and result.rows is None


@pytest.mark.parametrize('delta,paid_reach', [(-1, 1), (0, 1), (1, 0)])
def test_january_start_boundary_paid_partial_refresh(delta, paid_reach):
    # 첫 조회는 1월 31일, 정각 결제는 다음 달이며 결제 원본은 이동하지 않는다.
    before = (event('a', '01'), event('a', '02', 'cart'),
              event('keep', '01', at=T - timedelta(days=20)))
    paid = event('a', '03', 'order_paid', T + timedelta(hours=168, microseconds=delta))
    post = (*before, paid)
    prior = oracle(before)
    snapshot, raw_snapshot = deepcopy(prior), deepcopy(post)
    result = run(before, post, (ActorSequenceChange('added', None, paid),), prior)
    assert result.status == 'ready_offline' and result.rows == oracle(post)
    assert result.rows[period('day', T)] == (1, 1, paid_reach)
    assert result.rows[period('month', T)] == (2, 1, paid_reach)
    assert set(result.affected_periods) == {period(g, T) for g in ('day', 'month')}
    assert period('month', paid[3]) not in result.rows
    assert paid[3] == datetime(2026, 2, 7, 23, tzinfo=timezone.utc) + timedelta(microseconds=delta)
    assert paid[3].utcoffset() == timedelta(0)
    assert post == raw_snapshot and prior == snapshot
    assert result.rows[period('day', before[2][3])] is prior[period('day', before[2][3])]
    print(f'Jan 31 -> Feb 7 23:00 UTC {delta:+d}us: January day/month paid reach={paid_reach}; paid UTC/month unchanged')


def test_exact_boundary_without_ordered_cart_is_not_reached():
    # 정각이라도 결제가 cart보다 앞선 ASCII 동시각 순서면 도달이 아니다.
    rows = (event('a', '01'), event('a', '03', 'cart', T + timedelta(hours=168)),
            event('a', '02', 'order_paid', T + timedelta(hours=168)))
    result = run((), rows, tuple(ActorSequenceChange('added', None, e) for e in rows))
    assert result.status == 'ready_offline' and result.rows == oracle(rows)
    assert result.rows == {period(g, T): (1, 1, 0) for g in ('day', 'month')}

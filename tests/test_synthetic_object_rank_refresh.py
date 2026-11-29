"""기간별 전체 합성 입력으로만 순위를 재계산한다."""
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timezone

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_object_rank_refresh as local
from generalization.source_v2.event_refresh_periods import DirectEventChange, Period
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_elp_mart_plan_rank_generation import SYNTHETIC


def ts(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def oracle(rows, n=2):
    counts = Counter(row[1] for row in rows)
    return tuple((key, count, rank) for rank, (key, count) in
                 enumerate(sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:n], 1))


def fixture(grain='day_aggregate'):
    before, after = ts('2024-01-31T23:59:59'), ts('2024-02-01T00:00:00')
    if grain == 'day_aggregate':
        p = Period(date(2024, 1, 31), date(2024, 2, 1))
        q = Period(date(2024, 2, 1), date(2024, 2, 2))
        untouched = Period(date(2024, 2, 2), date(2024, 2, 3))
    else:
        p = Period(date(2024, 1, 1), date(2024, 2, 1))
        q = Period(date(2024, 2, 1), date(2024, 3, 1))
        untouched = Period(date(2024, 3, 1), date(2024, 4, 1))
    left = (('a1', 'a', before), ('b1', 'b', before), ('c1', 'c', before))
    right = (('move', 'c', after), ('c2', 'c', after), ('b2', 'b', after), ('a2', 'a', after))
    prior = {p: (('c', 2, 1), ('a', 1, 2)), q: (('a', 1, 1), ('b', 1, 2)),
             untouched: (('z', 8, 1),)}
    class Inputs(dict):
        def __getitem__(self, key):
            assert key != untouched, 'unaffected input accessed'
            return super().__getitem__(key)
    inputs = Inputs({p: local.CompleteRankPeriod(left, True),
                     q: local.CompleteRankPeriod(right, True), untouched: object()})
    args = dict(config=_load(SYNTHETIC), name='top_objects', period_inputs=inputs,
                prior_rows=prior, grain=grain,
                scope=UTCObservationRange(date(2024, 1, 1), date(2024, 4, 1)),
                scope_confirmed=True, events=(), versions=(),
                changes=(DirectEventChange('move', 'modified', before, after),),
                confirmed_event_times=(), changed_product_keys=(), key_verified=True)
    return args, p, q, untouched


@pytest.mark.parametrize('grain', ['day_aggregate', 'month_aggregate'])
def test_move_full_period_counter_tie_and_untouched(grain):
    args, p, q, untouched = fixture(grain)
    snapshot = deepcopy(args['prior_rows'])
    result = local.refresh_synthetic_object_rank(**args)
    assert result.status == 'ready_offline'
    for period in (p, q):
        assert result.rows[period] == oracle(args['period_inputs'][period].rows)
    assert result.rows[p] == (('a', 1, 1), ('b', 1, 2))
    assert result.rows[q] == (('c', 2, 1), ('a', 1, 2))
    assert result.rows[untouched] is args['prior_rows'][untouched]
    assert args['prior_rows'] == snapshot
    assert result.execution_ready is False
    print(f'{grain}: independent Counter/sorted match; N=2; ASC ties; untouched identity preserved')


@pytest.mark.parametrize('case', ['missing', 'unconfirmed', 'scope', 'partial_scope', 'outside',
                                  'duplicate', 'noncanonical', 'limit', 'wrong_post', 'old_image',
                                  'grain', 'naive', 'bad_prior', 'confirmed_mismatch'])
def test_reject_atomic(case):
    args, p, q, _ = fixture()
    evidence = args['period_inputs'][q]
    if case == 'missing':
        del args['period_inputs'][q]
    elif case == 'unconfirmed':
        args['period_inputs'][q] = replace(evidence, complete=False)
    elif case == 'scope':
        args['scope_confirmed'] = False
    elif case == 'partial_scope':
        args['scope'] = UTCObservationRange(date(2024, 2, 1), date(2024, 4, 1))
    elif case == 'outside':
        args['period_inputs'][q] = replace(evidence, rows=evidence.rows + (('out', 'z', ts('2024-02-02')),))
    elif case == 'duplicate':
        args['period_inputs'][q] = replace(evidence, rows=evidence.rows + evidence.rows[:1])
    elif case == 'noncanonical':
        args['period_inputs'][q] = replace(evidence, rows=((' x ', 'z', evidence.rows[0][2]),))
    elif case == 'limit':
        args['period_inputs'][q] = replace(evidence, rows=evidence.rows * 257)
    elif case == 'wrong_post':
        args['period_inputs'][q] = replace(evidence, rows=evidence.rows[1:])
    elif case == 'old_image':
        args['period_inputs'][p] = local.CompleteRankPeriod((('move', 'c', args['changes'][0].before),), True)
    elif case == 'grain':
        args['grain'] = None
    elif case == 'naive':
        args['changes'] = (replace(args['changes'][0], after=datetime(2024, 2, 1)),)
    elif case == 'bad_prior':
        args['prior_rows'][p] = ((' a ', 1, 1),)
    elif case == 'confirmed_mismatch':
        args['confirmed_event_times'] = (('move', ts('2024-01-31')),)
    result = local.refresh_synthetic_object_rank(**args)
    assert result.status == 'failed_offline' and result.rows is None
    print(f'{case}: entire candidate rejected')


@pytest.mark.parametrize('kind', ['added', 'deleted'])
def test_added_deleted_and_confirmed_empty(kind):
    args, p, q, _ = fixture()
    change = args['changes'][0]
    args['changes'] = (replace(change, kind=kind, before=None if kind == 'added' else change.before,
                               after=change.after if kind == 'added' else None),)
    if kind == 'deleted':
        args['period_inputs'][p] = local.CompleteRankPeriod((), True)
    result = local.refresh_synthetic_object_rank(**args)
    assert result.status == 'ready_offline'
    assert result.rows[p if kind == 'deleted' else q] == (() if kind == 'deleted' else oracle(args['period_inputs'][q].rows))
    if kind == 'deleted':
        args['period_inputs'][p] = local.CompleteRankPeriod((('move', 'x', change.before),), True)
        assert local.refresh_synthetic_object_rank(**args).rows is None


def test_late_rank_check_failure_releases_no_partial_candidate(monkeypatch):
    args, _, _, _ = fixture()
    original = local.generate_object_rank
    model = original(args['config'], args['name'])
    class Broken:
        sql = model.sql
        params = model.params
        rank_check_sql = "select 'late_failure' where ? >= 1 and exists (select 1 from temp.synthetic_rank_events where event_id = 'move')"
    monkeypatch.setattr(local, 'generate_object_rank', lambda *_: Broken())
    connections = []
    connect = local.sqlite3.connect
    def tracking_connect(target):
        assert target == ':memory:'
        db = connect(target)
        connections.append(db)
        return db
    monkeypatch.setattr(local.sqlite3, 'connect', tracking_connect)
    result = local.refresh_synthetic_object_rank(**args)
    assert len(connections) == 2
    assert result.reasons == ('synthetic_rank_check_failed',)
    assert result.status == 'failed_offline' and result.rows is None
    for db in connections:
        with pytest.raises(local.sqlite3.ProgrammingError):
            db.execute('select 1')
    print('late second-period check failure: no partial rows')


def test_original_sql_params_and_checks_used_per_period(monkeypatch):
    args, _, _, _ = fixture()
    model = local.generate_object_rank(args['config'], args['name'])
    connect = local.sqlite3.connect
    executed = []
    class Tracked(local.sqlite3.Connection):
        def execute(self, sql, params=()):
            if sql in (model.sql, model.rank_check_sql):
                executed.append((sql, params))
            return super().execute(sql, params)
    def memory_only(target):
        assert target == ':memory:'
        return connect(target, factory=Tracked)
    monkeypatch.setattr(local.sqlite3, 'connect', memory_only)
    assert local.refresh_synthetic_object_rank(**args).status == 'ready_offline'
    assert executed == [(model.sql, model.params), (model.rank_check_sql, model.params)] * 2
    print('two dedicated :memory: connections: original SQL, params and checks reused')


def test_current_impact_reuses_planner_and_requires_confirmed_post_image():
    args, p, _, _ = fixture()
    args.update(changes=(), events=(('a1', 'product', 0),), versions=(('product', 0, None),),
                changed_product_keys=('product',),
                confirmed_event_times=(('a1', args['period_inputs'][p].rows[0][2]),))
    result = local.refresh_synthetic_object_rank(**args)
    assert result.status == 'ready_offline'
    assert result.rows[p] == oracle(args['period_inputs'][p].rows)
    args['confirmed_event_times'] = ()
    assert local.refresh_synthetic_object_rank(**args).rows is None


def test_no_impact_reads_no_input_and_preserves_prior_values():
    args, _, _, _ = fixture()
    class Unreadable(dict):
        def __getitem__(self, key):
            raise AssertionError('no impact must not read inputs')
    args.update(changes=(), period_inputs=Unreadable())
    result = local.refresh_synthetic_object_rank(**args)
    assert result.status == 'ready_offline'
    assert all(result.rows[key] is value for key, value in args['prior_rows'].items())


def test_period_yaml_remains_unsupported():
    args, _, _, _ = fixture()
    from generalization.source_v2.validator import assess_safety
    args['config']['marts'][0]['period'] = '2024-01-01..2024-03-31'
    assert assess_safety(args['config'])['configuration_valid'] is True
    result = local.refresh_synthetic_object_rank(**args)
    assert result.rows is None and result.reasons == ('unsupported_synthetic_rank',)

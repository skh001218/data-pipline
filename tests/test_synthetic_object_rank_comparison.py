"""전체 원시 replay와 실제 이동 갱신을 읽기 전용으로 대조한다."""
from dataclasses import replace
from datetime import date

import pytest

from generalization.source_v2 import local_object_rank_comparison as local
from generalization.source_v2.local_object_rank_refresh import refresh_synthetic_object_rank
from generalization.source_v2.object_rank import generate_object_rank
from generalization.source_v2.event_refresh_periods import Period
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_synthetic_object_rank_refresh import fixture, ts


def setup(grain):
    args, p, q, untouched = fixture(grain)
    # 영향 없는 기간까지 전체 원시로 증명한다. top N 밖 c도 원시에 남긴다.
    raw = args['period_inputs'][p].rows + args['period_inputs'][q].rows
    raw += tuple((f'z{i}', 'z', ts(str(untouched.start))) for i in range(8))
    scope = (UTCObservationRange(p.start, untouched.end_exclusive))
    args['scope'] = scope
    refreshed = refresh_synthetic_object_rank(**args)
    assert refreshed.status == 'ready_offline'
    model = generate_object_rank(args['config'], args['name'])
    metadata = local.RankComparisonMetadata(model.definition_identity, 2, grain, scope, True)
    kwargs = dict(incremental_config=args['config'], full_config=args['config'],
                  name=args['name'], incremental_metadata=metadata, full_metadata=metadata,
                  incremental_rows=refreshed.rows,
                  full_raw=local.CompleteRankSnapshot(raw, True))
    return kwargs, p, q, untouched


@pytest.mark.parametrize('grain', ['day_aggregate', 'month_aggregate'])
def test_actual_move_and_independent_full_replay(grain, monkeypatch):
    kwargs, p, q, untouched = setup(grain)
    original = dict(kwargs['incremental_rows'])
    replay_inputs = []
    executed = []
    execute_rank = local._execute_rank
    model = generate_object_rank(kwargs['full_config'], kwargs['name'])
    connect = local.sqlite3.connect
    class Tracked(local.sqlite3.Connection):
        def execute(self, sql, params=()):
            if sql in (model.sql, model.rank_check_sql):
                executed.append((sql, params))
            return super().execute(sql, params)
    def memory_only(target):
        assert target == ':memory:'
        return connect(target, factory=Tracked)
    def capture_raw(model, rows):
        replay_inputs.append(tuple(rows))
        return execute_rank(model, rows)
    monkeypatch.setattr(local.sqlite3, 'connect', memory_only)
    monkeypatch.setattr(local, '_execute_rank', capture_raw)
    report = local.compare_synthetic_object_rank(**kwargs)
    assert report.status == 'matched_offline' and report.differences == ()
    assert tuple(row for rows in replay_inputs for row in rows) == kwargs['full_raw'].rows
    assert len(replay_inputs[0]) == 3 and len(original[p]) == 2
    assert executed == [(model.sql, model.params), (model.rank_check_sql, model.params)] * 3
    assert report.execution_ready is False and not hasattr(report, 'rows')
    assert all(kwargs['incremental_rows'][key] is value for key, value in original.items())
    # 한 영향 없는 기간의 오류도 찾고, 실제 순위나 교체 후보는 반환하지 않는다.
    kwargs['incremental_rows'][untouched] = (('z', 7, 1),)
    report = local.compare_synthetic_object_rank(**kwargs)
    assert report.status == 'mismatch_offline'
    assert tuple(d.period for d in report.differences) == (untouched,)
    assert report.differences[0].differing_fields == ('event_count',)
    print(f'{grain}: actual #369 move; full raw includes ties and objects outside N; all periods checked')


@pytest.mark.parametrize('change,fields', [
    ('order', ('tuple_order',)), ('key', ('object_id',)), ('rank', ('object_rank',)),
])
def test_one_period_difference_without_sort_repair(change, fields):
    kwargs, p, _, _ = setup('day_aggregate')
    rows = kwargs['incremental_rows'][p]
    if change == 'order':
        rows = rows[::-1]
    elif change == 'key':
        rows = (('d', rows[0][1], rows[0][2]), rows[1])
    else:
        rows = ((rows[0][0], rows[0][1], 2), (rows[1][0], rows[1][1], 1))
    kwargs['incremental_rows'][p] = rows
    report = local.compare_synthetic_object_rank(**kwargs)
    assert report.status == 'mismatch_offline'
    assert len(report.differences) == 1 and report.differences[0].period == p
    assert report.differences[0].differing_fields == fields
    assert kwargs['incremental_rows'][p] is rows
    print(f'{change}: mismatch_offline; period={p.start}; fields={fields}')


class Unreadable(dict):
    def __getitem__(self, key):
        raise AssertionError('premature row access')
    def __iter__(self):
        raise AssertionError('premature row access')
    def __len__(self):
        raise AssertionError('premature row access')
    def items(self):
        raise AssertionError('premature row access')


@pytest.mark.parametrize('case', ['identity', 'n_bool', 'n', 'grain', 'scope', 'confirmed',
                                 'config', 'full_identity', 'partial_month', 'period_limit'])
def test_metadata_rejected_before_rows_or_replay(case, monkeypatch):
    kwargs, _, _, _ = setup('month_aggregate')
    meta = kwargs['incremental_metadata']
    if case == 'identity':
        meta = replace(meta, definition_identity=replace(meta.definition_identity, mart_name='other'))
    elif case == 'n_bool':
        meta = replace(meta, top_n=True)
    elif case == 'n':
        meta = replace(meta, top_n=3)
    elif case == 'grain':
        meta = replace(meta, grain='day_aggregate')
    elif case == 'scope':
        meta = replace(meta, scope=UTCObservationRange(date(2024, 1, 1), date(2024, 3, 1)))
    elif case == 'confirmed':
        meta = replace(meta, scope_confirmed=False)
    elif case == 'config':
        kwargs['full_config'] = {}
    elif case == 'full_identity':
        kwargs['full_metadata'] = replace(meta, definition_identity=None)
    else:
        scope = (UTCObservationRange(date(2024, 1, 2), date(2024, 4, 1)) if case == 'partial_month'
                 else UTCObservationRange(date(2000, 1, 1), date(2024, 4, 1)))
        meta = replace(meta, scope=scope)
        kwargs['full_metadata'] = meta
    kwargs['incremental_metadata'] = meta
    kwargs['incremental_rows'] = Unreadable()
    kwargs['full_raw'] = object()
    monkeypatch.setattr(local, '_execute_rank', lambda *_: pytest.fail('premature replay'))
    report = local.compare_synthetic_object_rank(**kwargs)
    assert report.status == 'incomparable_offline' and report.differences == ()


@pytest.mark.parametrize('case', ['missing', 'unconfirmed_raw', 'raw_type', 'outside_raw',
    'duplicate', 'naive', 'bad_key', 'raw_limit', 'outside_period', 'bad_rows', 'bad_count',
    'bad_rank', 'missing_empty'])
def test_rejection_is_atomic_and_preserves_rows(case):
    kwargs, p, q, _ = setup('day_aggregate')
    raw = kwargs['full_raw']
    if case == 'missing':
        del kwargs['incremental_rows'][q]
    elif case == 'unconfirmed_raw':
        kwargs['full_raw'] = replace(raw, complete=False)
    elif case == 'raw_type':
        kwargs['full_raw'] = replace(raw, rows=list(raw.rows))
    elif case == 'outside_raw':
        kwargs['full_raw'] = replace(raw, rows=raw.rows + (('out', 'a', ts('2025-01-01')),))
    elif case == 'duplicate':
        kwargs['full_raw'] = replace(raw, rows=raw.rows + raw.rows[:1])
    elif case == 'naive':
        kwargs['full_raw'] = replace(raw, rows=(('x', 'a', ts('2024-02-01').replace(tzinfo=None)),))
    elif case == 'bad_key':
        kwargs['full_raw'] = replace(raw, rows=((' x ', 'a', ts('2024-02-01')),))
    elif case == 'raw_limit':
        kwargs['full_raw'] = replace(raw, rows=raw.rows * 257)
    elif case == 'outside_period':
        kwargs['incremental_rows'][Period(date(2024, 1, 1), date(2024, 1, 2))] = ()
    elif case == 'bad_rows':
        kwargs['incremental_rows'][q] = []
    elif case == 'bad_count':
        kwargs['incremental_rows'][q] = (('c', True, 1),)
    elif case == 'bad_rank':
        kwargs['incremental_rows'][q] = (('c', 2, 2),)
    else:
        kwargs['full_raw'] = replace(raw, rows=tuple(r for r in raw.rows if r[2].date() != q.start))
        del kwargs['incremental_rows'][q]
    snapshot = dict(kwargs['incremental_rows'])
    # 앞 기간 차이가 있더라도 뒤의 거부가 부분 진단을 노출하면 안 된다.
    kwargs['incremental_rows'][p] = (('a', 8, 1),)
    snapshot[p] = kwargs['incremental_rows'][p]
    report = local.compare_synthetic_object_rank(**kwargs)
    assert report.status == 'incomparable_offline' and report.differences == ()
    assert all(kwargs['incremental_rows'][key] is value for key, value in snapshot.items())
    print(f'{case}: incomparable_offline; no differences; original rows preserved')


def test_input_failure_does_not_echo_raw_exception():
    kwargs, _, _, _ = setup('day_aggregate')

    # 사용자 제공 Mapping의 예외 문자열을 대조 진단에 포함하지 않는다.
    class FailingRows(dict):
        def items(self):
            raise ValueError('synthetic-private-payload')

    rows = FailingRows(kwargs['incremental_rows'])
    snapshot = dict(rows)
    kwargs['incremental_rows'] = rows
    report = local.compare_synthetic_object_rank(**kwargs)
    assert report.status == 'incomparable_offline' and report.differences == ()
    assert report.reasons == ('invalid_rank_comparison_input',)
    assert rows == snapshot and all(rows[key] is value for key, value in snapshot.items())


def test_confirmed_empty_and_late_sql_failure(monkeypatch):
    kwargs, _, q, _ = setup('day_aggregate')
    kwargs['full_raw'] = replace(kwargs['full_raw'], rows=tuple(
        row for row in kwargs['full_raw'].rows if row[2].date() != q.start))
    kwargs['incremental_rows'][q] = ()
    assert local.compare_synthetic_object_rank(**kwargs).status == 'matched_offline'
    original = local._execute_rank
    calls = []
    def fail_late(model, rows):
        calls.append(rows)
        if len(calls) == 2:
            raise ValueError('synthetic_rank_check_failed')
        return original(model, rows)
    monkeypatch.setattr(local, '_execute_rank', fail_late)
    report = local.compare_synthetic_object_rank(**kwargs)
    assert len(calls) == 2 and report.status == 'incomparable_offline'
    assert report.differences == ()
    # 완전히 빈 관측 범위도 명시적으로 확인되면 누락과 구별한다.
    monkeypatch.setattr(local, '_execute_rank', original)
    kwargs['full_raw'] = local.CompleteRankSnapshot((), True)
    kwargs['incremental_rows'] = {period: () for period in kwargs['incremental_rows']}
    assert local.compare_synthetic_object_rank(**kwargs).status == 'matched_offline'

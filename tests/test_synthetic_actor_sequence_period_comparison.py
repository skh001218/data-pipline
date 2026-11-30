"""합성 raw만으로 부분 갱신과 독립 전체 cohort 집계를 대조한다."""
from copy import deepcopy
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_actor_sequence_period as periods
from generalization.source_v2 import local_actor_sequence_period_comparison as local
from generalization.source_v2.local_actor_sequence_refresh import ActorSequenceChange
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_elp_source_validate import _example
from test_synthetic_actor_sequence_period import event, period, oracle, T

SCOPE = UTCObservationRange(date(2026, 1, 10), date(2026, 3, 25))


def run(before, post, changes=(), *, prior=None, history=None, **kwargs):
    return local.compare_synthetic_actor_sequence_periods(
        _load(_example()), 'view_to_paid_funnel',
        periods.CompleteSequenceHistory(post, True) if history is None else history,
        oracle(before) if prior is None else prior, changes=changes,
        **dict(scope=SCOPE, scope_confirmed=True, prior_confirmed=True, **kwargs))


def assert_private(result):
    assert set(asdict(result)) == {'status', 'differences', 'reasons', 'execution_ready'}
    assert result.execution_ready is False
    assert 'PRIVATE' not in repr(result)


def test_completed_refresh_and_independent_fixed_expectations(monkeypatch):
    # 무영향 3월 cohort와 첫 view 없는 원시도 전체 경로에서 그대로 유지한다.
    before = (event('a', '01'), event('a', '02', 'cart'),
              event('keep', '01', at=T + timedelta(days=40)),
              event('PRIVATE_no_view', '01', 'search'))
    paid = event('a', '03', 'order_paid', T + timedelta(hours=2))
    post, changes = (*before, paid), (ActorSequenceChange('added', None, paid),)
    prior = oracle(before)
    snapshot = deepcopy((before, post, changes, prior))
    full_aggregate, seen = local._aggregate_periods, []
    def spy(model, cohorts):
        result = full_aggregate(model, cohorts)
        seen.append(result)
        return result
    monkeypatch.setattr(local, '_aggregate_periods', spy)
    result = run(before, post, changes, prior=prior)
    assert result.status == 'matched_offline' and result.differences == result.reasons == ()
    assert seen == [{period(g, at): counts for at, counts in
                     ((T, (1, 1, 1)), (before[2][3], (1, 0, 0))) for g in ('day', 'month')}]
    assert (before, post, changes, prior) == snapshot
    assert_private(result)


@pytest.mark.parametrize('kind', ['value', 'missing', 'extra'])
@pytest.mark.parametrize('grain', ['day', 'month'])
def test_mock_incremental_only_one_key_differs(kind, grain, monkeypatch):
    raw = (event('a', '01'), event('a', '02', 'cart'))
    expected, key = oracle(raw), period(grain, T)
    if kind == 'value': expected[key] = (1, 0, 0)
    elif kind == 'missing': del expected[key]
    else:
        key = period(grain, T + timedelta(days=40))
        expected[key] = (1, 0, 0)
    # 전체 경로가 증분 결과나 영향 기간을 참조하면 이 대조를 통과할 수 없다.
    monkeypatch.setattr(local, 'refresh_synthetic_actor_sequence_periods',
                        lambda *a, **k: periods.LocalActorSequencePeriods(
                            'ready_offline', rows=expected, affected_periods=()))
    result = run(raw, raw)
    assert result.status == 'mismatch_offline' and result.differences == (key,)
    assert result.reasons == ()
    assert_private(result)


def test_union_is_sparse_sorted_and_empty_is_confirmed(monkeypatch):
    raw = (event('a', '01'),)
    wrong = {period(g, T + timedelta(days=40)): (1, 0, 0) for g in ('month', 'day')}
    monkeypatch.setattr(local, 'refresh_synthetic_actor_sequence_periods',
                        lambda *a, **k: periods.LocalActorSequencePeriods('ready_offline', rows=wrong))
    result = run(raw, raw)
    assert result.differences == tuple(sorted(set(wrong) | set(oracle(raw))))
    monkeypatch.undo()
    result = run(raw, (), (ActorSequenceChange('deleted', raw[0], None),))
    assert result.status == 'matched_offline' and result.differences == ()
    assert run((), ()).status == 'matched_offline'


@pytest.mark.parametrize('delta,reach', [(-1, 1), (0, 1), (1, 0)])
def test_cross_month_inclusive_boundary_fixed_counts(delta, reach, monkeypatch):
    before = (event('a', '01'), event('a', '02', 'cart'))
    paid = event('a', '03', 'order_paid', T + timedelta(hours=168, microseconds=delta))
    # 정각이라도 실제 cart 뒤 순서가 아니면 결제 도달로 세지 않는다.
    failed = (event('bad', '01'), event('bad', '03', 'cart', T + timedelta(hours=168)),
              event('bad', '02', 'order_paid', T + timedelta(hours=168)))
    post = (*before, paid, *failed)
    changes = tuple(ActorSequenceChange('added', None, e) for e in (paid, *failed))
    original, seen = local._aggregate_periods, []
    def spy(model, cohorts):
        counts = original(model, cohorts)
        seen.append(counts)
        return counts
    monkeypatch.setattr(local, '_aggregate_periods', spy)
    result = run(before, post, changes)
    assert result.status == 'matched_offline'
    assert seen == [{period(g, T): (2, 2, reach) for g in ('day', 'month')}]
    assert paid[3].month == 2 and period('month', paid[3]) not in seen[0]


@pytest.mark.parametrize('case', ['incomplete', 'missing_after', 'raw_outside', 'before_outside',
    'nonview_outside', 'duplicate', 'naive', 'nonutc', 'bad_raw', 'limit', 'bad_prior'])
def test_invalid_input_is_incomparable_and_preserved(case):
    before = (event('a', '01'),)
    paid = event('a', '02', 'order_paid', T + timedelta(hours=2))
    post, changes = (*before, paid), (ActorSequenceChange('added', None, paid),)
    prior, complete = oracle(before), True
    if case == 'incomplete': complete = False
    elif case == 'missing_after': post = before
    elif case in ('raw_outside', 'nonview_outside'):
        post += (event('PRIVATE', '01', 'search' if case == 'nonview_outside' else 'view',
                       datetime(2026, 3, 25, tzinfo=timezone.utc)),)
    elif case == 'before_outside':
        changes += (ActorSequenceChange('deleted', event('PRIVATE', '01', 'search',
                    datetime(2026, 1, 9, tzinfo=timezone.utc)), None),)
    elif case == 'duplicate': post *= 2
    elif case == 'naive': post = (event('a', '01', at=T.replace(tzinfo=None)), paid)
    elif case == 'nonutc': post = (event('a', '01', at=T.astimezone(timezone(timedelta(hours=9)))), paid)
    elif case == 'bad_raw': post += (('PRIVATE',),)
    elif case == 'limit': post = tuple(event('a', str(i)) for i in range(257))
    elif case == 'bad_prior': prior[period('day', T)] = (1, 0, 1)
    snapshot = deepcopy((post, changes, prior))
    result = run(before, post, changes, prior=prior,
                 history=periods.CompleteSequenceHistory(post, complete))
    assert result.status == 'incomparable_offline' and result.differences == ()
    assert result.reasons == ('actor_sequence_period_comparison_rejected',)
    assert (post, changes, prior) == snapshot
    assert_private(result)


@pytest.mark.parametrize('kwargs', [dict(scope=None), dict(scope_confirmed=False),
    dict(prior_confirmed=False), dict(scope_confirmed=1), dict(prior_confirmed=1)])
def test_metadata_preflight_before_rows_or_calculation(kwargs, monkeypatch):
    class Unreadable(dict):
        def items(self): raise AssertionError('PRIVATE rows read')
    def forbidden(*a, **k): pytest.fail('계산 전 메타 검증 필요')
    monkeypatch.setattr(local, 'refresh_synthetic_actor_sequence_periods', forbidden)
    monkeypatch.setattr(local, '_raw', forbidden)
    arguments = dict(scope=SCOPE, scope_confirmed=True, prior_confirmed=True)
    arguments.update(kwargs)
    result = local.compare_synthetic_actor_sequence_periods(
        _load(_example()), 'view_to_paid_funnel', None, Unreadable(), changes=(), **arguments)
    assert result.status == 'incomparable_offline'


@pytest.mark.parametrize('candidate', [None, {}, {period('day', T): (0, 0, 0)},
    {period('day', T): (1, 0, 1)},
    {period('day', datetime(2026, 3, 25, tzinfo=timezone.utc)): (1, 0, 0)}])
def test_invalid_incremental_or_rejection_is_incomparable(candidate, monkeypatch):
    raw = (event('a', '01'),)
    # 정상 형태의 빈 매핑은 누락 진단이다. 거부 상태는 rows와 무관하게 비교 불가다.
    status = 'failed_offline' if candidate == {} else 'ready_offline'
    monkeypatch.setattr(local, 'refresh_synthetic_actor_sequence_periods',
                        lambda *a, **k: periods.LocalActorSequencePeriods(status, rows=candidate))
    result = run(raw, raw)
    assert result.status == 'incomparable_offline' and result.differences == ()
    assert_private(result)


def test_same_objects_shared_but_full_does_not_use_prior_or_affected(monkeypatch):
    raw = (event('PRIVATE', '01'),)
    history, prior = periods.CompleteSequenceHistory(raw, True), oracle(raw)
    def fake(config, name, evidence, previous, *, changes):
        assert evidence is history and previous == prior
        return periods.LocalActorSequencePeriods('ready_offline', rows=prior,
                                                  affected_periods=())
    monkeypatch.setattr(local, 'refresh_synthetic_actor_sequence_periods', fake)
    assert run(raw, raw, prior=prior, history=history).status == 'matched_offline'


@pytest.mark.parametrize('source', ['post', 'before', 'prior'])
def test_scope_rejection_precedes_incremental_and_full_computation(source, monkeypatch):
    raw = (event('a', '01'),)
    prior, changes = oracle(raw), ()
    outside = event('PRIVATE', '01', 'search', datetime(2026, 1, 9, tzinfo=timezone.utc))
    if source == 'post': raw += (outside,)
    elif source == 'before': changes = (ActorSequenceChange('deleted', outside, None),)
    else: prior[period('day', outside[3])] = (1, 0, 0)
    def forbidden(*a, **k): pytest.fail('범위 검증보다 계산을 먼저 실행함')
    monkeypatch.setattr(local, 'refresh_synthetic_actor_sequence_periods', forbidden)
    monkeypatch.setattr(local, '_outcomes', forbidden)
    monkeypatch.setattr(local, '_aggregate_periods', forbidden)
    result = run((), raw, changes, prior=prior)
    assert result.status == 'incomparable_offline'
    assert_private(result)


def test_prior_is_read_once_and_objects_are_preserved():
    class Once(dict):
        scans = 0
        def items(self):
            self.scans += 1
            assert self.scans == 1
            return super().items()
    raw = (event('a', '01'),)
    prior = Once(oracle(raw))
    identities = dict(prior)
    result = run(raw, raw, prior=prior)
    assert result.status == 'matched_offline' and prior.scans == 1
    assert all(prior[key] is value for key, value in identities.items())


@pytest.mark.parametrize('failure', ['raise', 'missing', 'invalid'])
def test_full_failure_discards_all_diagnostics(failure, monkeypatch):
    raw = (event('PRIVATE', '01'),)
    def broken(*a):
        if failure == 'raise': raise ValueError('PRIVATE raw value')
        return {} if failure == 'missing' else {period('day', T): (1, 0, 1)}
    monkeypatch.setattr(local, '_aggregate_periods', broken)
    result = run(raw, raw)
    assert result.status == 'incomparable_offline' and result.differences == ()
    assert_private(result)


def test_partial_scope_includes_last_day_but_not_end_day():
    # 월 키는 1일이어도 raw 범위는 1월 10일부터다. 끝 직전의 비퍼널도 보존한다.
    final = datetime(2026, 3, 25, tzinfo=timezone.utc) - timedelta(microseconds=1)
    raw = (event('a', '01', at=datetime(2026, 1, 10, tzinfo=timezone.utc)),
           event('a', '02', 'search', final))
    assert run(raw, raw).status == 'matched_offline'

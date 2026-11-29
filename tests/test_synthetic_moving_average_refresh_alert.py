"""실제 합성 대조의 날짜·필드만 호출자 로컬 메모리에 한 번 전달한다."""
from dataclasses import replace
from datetime import date
from fractions import Fraction
from multiprocessing import get_context
from unittest.mock import patch

import pytest

from generalization.source_v2 import daily_aggregate_candidate as daily
from generalization.source_v2 import local_moving_average_comparison as full
from generalization.source_v2 import local_moving_average_refresh as api
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_incremental_moving_average import _NEW, _independent_full, _plan, _project
from test_synthetic_moving_average_refresh_overlap import _inputs, _OTHER_PERIOD, _SCOPE, _MART

ROUTES = ('basic', 'locked', 'differences', 'replacement')


def attempt(route, scratch, config, prior, events, **overrides):
    kwargs = dict(period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
    kwargs.update(overrides)
    plan = kwargs.pop('plan', _plan(_NEW))
    if route != 'basic':
        kwargs.update(scratch=scratch, mart_id=_MART)
    if route == 'replacement':
        kwargs.setdefault('verify_full', None)
    function = {
        'basic': api.refresh_verified_synthetic_seven_day_average,
        'locked': api.refresh_verified_synthetic_seven_day_average_once,
        'differences': api.refresh_verified_synthetic_seven_day_average_with_differences_once,
        'replacement': api.refresh_verified_synthetic_seven_day_average_with_replacement_once,
    }[route]
    return function(config, 'daily_event_totals', plan, prior, events, **kwargs)


def candidate(route, result):
    if route == 'basic':
        return result
    if route == 'locked':
        return result[1]
    return (result.diagnostics if route == 'replacement' else result).candidate


def alter(prior, days):
    # 갱신 대상 밖 두 날짜를 역순으로 바꿔 날짜 오름차순 payload를 확인한다.
    prior.rows[days[-1]] = replace(prior.rows[days[-1]], averages=(Fraction(99), Fraction(999)))
    prior.rows[days[0]] = replace(prior.rows[days[0]], averages=(Fraction(9), Fraction(99)),
                                observed_days=5, missing_days=(date(2026, 1, 29),), partial_period=True)
    return ((days[0], ('averages', 'observed_days', 'missing_days', 'partial_period')),
            (days[-1], ('averages',)))


def preserved(prior, snapshot):
    assert prior.rows == snapshot and all(prior.rows[d] is row for d, row in snapshot.items())


@pytest.mark.parametrize(('route', 'verification'), [
    ('basic', 'absent'), ('locked', 'absent'), ('differences', 'absent'),
    ('replacement', 'absent'), ('replacement', 'denied'), ('replacement', 'accepted'),
])
def test_real_multiday_exact_payload_single_comparison_and_preservation(tmp_path, route, verification):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    expected = alter(prior, days)
    snapshot = prior.rows.copy()
    verified = []

    def verify(definition, period, scope, rows):
        assert {day: _project(row) for day, row in rows} == _independent_full(events, days)
        verified.append(rows)
        return (api.SyntheticSevenDayReplacementEvidence(definition, period, scope, rows)
                if verification == 'accepted' else None)

    kwargs = {'verify_full': verify} if verification != 'absent' else {}
    baseline = attempt(route, tmp_path, config, prior, events, **kwargs)
    alerts, replayed = [], []
    real = full.summarize_synthetic_seven_day_average

    def replay(*args, **kw):
        replayed.append(kw['as_of_utc'])
        return real(*args, **kw)

    with patch.object(api, 'compare_synthetic_seven_day_average', wraps=full.compare_synthetic_seven_day_average) as compare, \
         patch.object(daily, '_expected_rows', wraps=daily._expected_rows) as raw, \
         patch.object(full, 'summarize_synthetic_seven_day_average', side_effect=replay), \
         patch.object(api, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
        result = attempt(route, tmp_path, config, prior, events, on_mismatch=alerts.append, **kwargs)
    assert result == baseline and candidate(route, result) is None
    assert alerts == [expected] and compare.call_count == 1 and raw.call_count == 2
    assert lock.call_count == (0 if route == 'basic' else 1) and tuple(replayed) == days
    assert type(alerts[0]) is tuple
    assert all(type(d) is date and type(fields) is tuple and all(type(f) is str for f in fields)
               for d, fields in alerts[0])
    if route == 'replacement':
        assert (result.replacement_candidate is not None) == (verification == 'accepted')
        if verification == 'accepted':
            assert result.replacement_candidate is verified[-1]
    preserved(prior, snapshot)
    assert baseline == attempt(route, tmp_path, config, prior, events, **kwargs)
    print(f'route={route}; verification={verification}; payload={alerts}; comparison=1; raw_rebuilds=2; replay_days=10; alerts=1; prior_and_previous_result=preserved')


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize('kind', ['match', 'missing', 'mixed', 'refused', 'delta_refused', 'no_targets', 'no_fields'])
def test_gates_and_mixed_only_actual_fields(tmp_path, route, kind):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    kwargs, alerts = {}, []
    expected = alter(prior, days) if kind in ('mixed', 'no_fields') else None
    if kind in ('missing', 'mixed'):
        del prior.rows[days[-1]]
    if kind == 'refused':
        kwargs.update(plan=_plan(None), period=None)
    if kind == 'no_targets':
        # 대상 날짜가 없는 계획에서도 기존 전체 대조/정상 후보 계약은 보존한다.
        prior.rows = dict(attempt('basic', tmp_path, config, prior, events))
        kwargs['plan'] = replace(_plan(_NEW), day_aggregate=())
    snapshot = prior.rows.copy()
    real = full.compare_synthetic_seven_day_average

    def compare(*args, **kw):
        reports = real(*args, **kw)
        return tuple(replace(r, differing_fields=()) for r in reports) if kind == 'no_fields' else reports

    with patch.object(api, 'compare_synthetic_seven_day_average', side_effect=compare) as comparison, \
         patch.object(api, 'compare_synthetic_refresh_days', wraps=api.compare_synthetic_refresh_days) as delta:
        if kind == 'delta_refused':
            delta.side_effect = lambda *a, **k: None
        result = attempt(route, tmp_path, config, prior, events, on_mismatch=alerts.append, **kwargs)
    assert comparison.call_count == (0 if kind in ('refused', 'delta_refused') else 1)
    assert alerts == ([expected[:1]] if kind == 'mixed' else [])
    if kind in ('match', 'no_targets'):
        rows = candidate(route, result)
        assert dict(rows)[days[0]] is prior.rows[days[0]]
        assert dict(rows)[date(2026, 1, 31)].averages is None
        assert {d: _project(r) for d, r in rows} == _independent_full(events, days)
    else:
        assert candidate(route, result) is None
    if route in ('differences', 'replacement') and kind in ('missing', 'mixed'):
        diagnostics = result.diagnostics if route == 'replacement' else result
        assert any(r.status == 'missing_incremental' for r in diagnostics.differences)
    preserved(prior, snapshot)
    print(f'route={route}; case={kind}; alerts={len(alerts)}; comparison={comparison.call_count}; candidate_and_prior=preserved')


@pytest.mark.parametrize('route', ROUTES)
def test_receiver_failure_no_retry_and_existing_results(tmp_path, route):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    expected = alter(prior, days)
    snapshot = prior.rows.copy()
    verified = []

    def verify(definition, period, scope, rows):
        verified.append(rows)
        return api.SyntheticSevenDayReplacementEvidence(definition, period, scope, rows)

    kwargs = {'verify_full': verify} if route == 'replacement' else {}
    baseline = attempt(route, tmp_path, config, prior, events, **kwargs)
    received, contenders, nested_alerts = [], [], []

    def sink(payload):
        received.append(payload)
        if route != 'basic':
            for contender in ROUTES[1:]:
                nested = attempt(contender, tmp_path, object(), prior, object(), period=None,
                                 on_mismatch=nested_alerts.append)
                contenders.append((contender, nested))
        raise RuntimeError('local_receiver_failure')

    with patch.object(api, 'compare_synthetic_seven_day_average', wraps=full.compare_synthetic_seven_day_average) as compare:
        result = attempt(route, tmp_path, config, prior, events, on_mismatch=sink, **kwargs)
    assert result == baseline and received == [expected] and compare.call_count == 1
    # sink 내부 AssertionError도 격리되므로 검증은 반드시 수신 경계 밖에서 한다.
    assert nested_alerts == [] and len(contenders) == (0 if route == 'basic' else 3)
    for contender, nested in contenders:
        if contender == 'locked':
            assert nested == ('skipped_overlap', None)
        else:
            assert (nested.diagnostics if contender == 'replacement' else nested).status == 'skipped_overlap'
    if route == 'replacement':
        assert result.replacement_candidate is verified[-1]
        assert baseline.replacement_candidate is verified[0]
    assert attempt(route, tmp_path, config, prior, events, **kwargs) == baseline
    preserved(prior, snapshot)
    print(f'route={route}; sink_Exception=isolated; calls=1; retries=0; comparison=1; nested_alerts=0; lock_recovered=True; candidates_and_prior=preserved')


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize('stage', ['daily', 'comparison', 'scope', 'invalid_row', 'sink_BaseException'])
def test_exception_identity_and_recovery(tmp_path, route, stage):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    alter(prior, days)
    alerts = []
    failure = KeyboardInterrupt('local_interrupt') if stage == 'sink_BaseException' else ValueError(stage)

    def sink(payload):
        alerts.append(payload)
        raise failure

    kwargs = {'on_mismatch': sink if stage == 'sink_BaseException' else alerts.append}
    target = 'prepare_daily_aggregate' if stage == 'daily' else 'compare_synthetic_seven_day_average'
    if stage in ('daily', 'comparison'):
        with patch.object(api, target, side_effect=failure), pytest.raises(ValueError) as caught:
            attempt(route, tmp_path, config, prior, events, **kwargs)
        assert caught.value is failure
    elif stage == 'sink_BaseException':
        with pytest.raises(KeyboardInterrupt) as caught:
            attempt(route, tmp_path, config, prior, events, **kwargs)
        assert caught.value is failure
    else:
        if stage == 'scope':
            kwargs['full_scope'] = None
            reason = 'moving_average_observation_unconfirmed'
        else:
            original = prior.rows[days[0]]
            prior.rows[days[0]] = replace(original, averages=(1, 7))
            reason = 'invalid_incremental_moving_average_row'
        with pytest.raises(ValueError, match=f'^{reason}$'):
            attempt(route, tmp_path, config, prior, events, **kwargs)
        if stage == 'invalid_row':
            prior.rows[days[0]] = original
    assert len(alerts) == (1 if stage == 'sink_BaseException' else 0)
    assert full._FULL_REPLAY_CAPTURE.get() is None
    assert candidate(route, attempt(route, tmp_path, config, prior, events)) is None
    print(f'route={route}; exception={stage}; contract=preserved; alerts={len(alerts)}; lock_recovered=True')


def test_verifier_exception_prevents_alert_after_comparison(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    alter(prior, days)
    failure, alerts = RuntimeError('oracle_failure'), []

    def verify(*args):
        raise failure

    with patch.object(api, 'compare_synthetic_seven_day_average', wraps=full.compare_synthetic_seven_day_average) as compare:
        with pytest.raises(RuntimeError) as caught:
            attempt('replacement', tmp_path, config, prior, events, verify_full=verify, on_mismatch=alerts.append)
    assert caught.value is failure and alerts == [] and compare.call_count == 1
    assert full._FULL_REPLAY_CAPTURE.get() is None
    assert attempt('replacement', tmp_path, config, prior, events).diagnostics.status == 'mismatch_offline'
    print('verification_exception_identity=preserved; comparison=1; alerts=0; lock_recovered=True')


def _contender(channel, scratch):
    with channel:
        for _ in range(2):
            assert channel.poll(10) and channel.recv() == 'run'
            config, prior, events, days = _inputs(_OTHER_PERIOD)
            alter(prior, days)
            alerts = []
            with patch.object(api, 'compare_synthetic_seven_day_average', wraps=full.compare_synthetic_seven_day_average) as compare:
                result = attempt('differences', scratch, config, prior, events, on_mismatch=alerts.append)
            channel.send((result.status, compare.call_count, prior.reads, alerts))


@pytest.mark.parametrize('route', ROUTES[1:])
def test_same_child_contender_skips_while_sink_holds_actual_lock(tmp_path, route):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    expected = alter(prior, days)
    ctx = get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, scratch))
    process.start()
    child.close()
    received, held = [], []

    def sink(payload):
        received.append(payload)
        parent.send('run')
        if parent.poll(10):
            held.append(parent.recv())

    with parent:
        try:
            result = attempt(route, scratch, config, prior, events, on_mismatch=sink)
            assert candidate(route, result) is None and received == [expected]
            assert held == [('skipped_overlap', 0, 0, [])]
            parent.send('run')
            assert parent.poll(10), 'released lock contender timeout'
            status, comparisons, reads, alerts = parent.recv()
            assert status == 'mismatch_offline' and comparisons == 1 and reads > 0 and alerts == [expected]
            process.join(10)
            assert process.exitcode == 0
            print(f'route={route}; actual_process_overlap: comparison=reads=alerts=0; same_child_reacquired: comparison=alerts=1; sink_inside_lock=True')
        finally:
            if process.is_alive():
                process.terminate()
                process.join(10)
            if not process.is_alive():
                process.close()

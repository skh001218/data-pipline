"""실제 합성 대조에서만 월·필드 이름을 로컬 메모리로 한 번 전달한다."""
from dataclasses import replace
from datetime import date
from unittest.mock import patch

import pytest

from generalization.source_v2 import daily_aggregate_candidate as source
from generalization.source_v2 import local_month_comparison as local
from generalization.source_v2 import local_month_comparison_refresh as api
from generalization.source_v2 import local_month_comparison_replay as replay
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_incremental_month_comparison import DEC, JAN, FEB, MAR, _plan
from test_synthetic_verified_month_comparison_refresh import (
    MART, RawCounter, inputs, attempt as ordinary,
)
from test_synthetic_month_comparison_refresh_replacement import (
    attempt as replacement, oracle, preserved,
)


def run(route, scratch, daily, prior, events, **kwargs):
    if route == 'ordinary':
        return ordinary(scratch, daily, prior, events, **kwargs)
    return replacement(scratch, daily, prior, events, kwargs.pop('verify', None), **kwargs)


def diagnostics(route, result):
    return result if route == 'ordinary' else result.diagnostics


@pytest.mark.parametrize(('route', 'verification'), [
    ('ordinary', 'absent'), ('replacement', 'absent'),
    ('replacement', 'denied'), ('replacement', 'accepted'),
])
def test_real_multimonth_one_alert_one_comparison_and_preserved_results(tmp_path, route, verification):
    daily, prior, events = inputs()
    # 독립 전체 snapshot의 1월 차이가 1월·2월 진단에 전파된다.
    events += (('local_synthetic_difference', '2027-01-04T12:00:00Z', 11),)
    prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)
    snapshot = prior.rows.copy(), daily.rows, events
    alerts, verified = [], []
    verify = None if verification == 'absent' else (
        oracle(events, verified) if verification == 'accepted' else lambda *args: None)
    kwargs = {'verify': verify} if route == 'replacement' else {}
    baseline = run(route, tmp_path, daily, prior, events, **kwargs)
    raw = RawCounter()
    with patch.object(api, 'replay_synthetic_month_comparison', wraps=replay.replay_synthetic_month_comparison) as compare, \
         patch.object(api, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock, \
         patch.object(source, '_expected_rows', side_effect=raw):
        result = run(route, tmp_path, daily, prior, events, on_mismatch=alerts.append, **kwargs)
    assert result == baseline
    reports = diagnostics(route, result)
    assert reports.status == 'mismatch_offline' and reports.candidate is None
    assert len(alerts) == 1
    assert alerts[0] == tuple((r.month_utc, r.differing_fields) for r in reports.diagnostics
                              if r.status == 'mismatch_offline' and r.differing_fields)
    assert tuple(month for month, fields in alerts[0]) == (JAN, FEB, MAR)
    assert all(type(month).__name__ == 'date' and type(fields) is tuple
               and all(type(field) is str for field in fields) for month, fields in alerts[0])
    assert compare.call_count == lock.call_count == raw.passes == 1 and raw.rows == len(events)
    if route == 'replacement':
        assert (result.replacement_candidate is not None) == (verification == 'accepted')
        if verification == 'accepted':
            assert result.replacement_candidate is verified[-1]
    preserved(snapshot, daily, prior, events)
    assert baseline == run(route, tmp_path, daily, prior, events, **kwargs)
    print(f'route={route}; verification={verification}; real_difference_months=3; alerts=1; comparison=lock=raw_passes=1; prior_and_previous_result=preserved')


@pytest.mark.parametrize('route', ['ordinary', 'replacement'])
@pytest.mark.parametrize('kind', ['match', 'missing', 'mixed', 'empty', 'refused_refresh',
                                  'metadata', 'bad_raw', 'overlap', 'no_fields'])
def test_gates_and_mixed_report_only_real_fields(tmp_path, route, kind):
    daily, prior, events = inputs()
    alerts, kwargs = [], {}
    if kind in ('mixed', 'metadata', 'refused_refresh', 'empty', 'overlap', 'no_fields'):
        prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)
    if kind == 'empty':
        kwargs['plan'] = replace(_plan(), month_window=())
    elif kind == 'refused_refresh':
        daily = replace(daily, status='failed_candidate')
    elif kind == 'metadata':
        kwargs['full_observed_from'] = DEC
    elif kind == 'bad_raw':
        events += (('invalid_synthetic', '2026-10-01T00:00:00+09:00', 1),)
    snapshot = prior.rows.copy(), daily.rows, events
    real_partial = local._refresh_selected_month_comparison
    real_replay = replay.replay_synthetic_month_comparison

    def partial(*args):
        rows = real_partial(*args)
        return tuple(r for r in rows if r.month_utc != JAN) if kind in ('missing', 'mixed') else rows

    def full(*args, **metadata):
        reports = real_replay(*args, **metadata)
        return tuple(replace(r, differing_fields=()) for r in reports) if kind == 'no_fields' else reports

    raw = RawCounter()
    with patch.object(api, '_refresh_selected_month_comparison', side_effect=partial), \
         patch.object(api, 'replay_synthetic_month_comparison', side_effect=full) as compare, \
         patch.object(source, '_expected_rows', side_effect=raw):
        def call():
            return run(route, tmp_path, daily, prior, events, on_mismatch=alerts.append, **kwargs)
        if kind == 'overlap':
            held = []
            run_synthetic_refresh_once(tmp_path, MART, lambda: held.append(call()))
            result = held[0]
        else:
            result = call()
    expected = {'match': 'matched_offline', 'missing': 'mismatch_offline', 'mixed': 'mismatch_offline',
                'empty': 'no_targets_offline', 'refused_refresh': 'refused_refresh',
                'metadata': 'refused_replay', 'bad_raw': 'refused_replay',
                'overlap': 'skipped_overlap', 'no_fields': 'mismatch_offline'}[kind]
    report = diagnostics(route, result)
    assert report.status == expected
    assert compare.call_count == (0 if kind in ('empty', 'refused_refresh', 'overlap') else 1)
    assert raw.passes == (0 if kind in ('empty', 'refused_refresh', 'metadata', 'overlap') else 1)
    if kind == 'mixed':
        assert alerts == [((MAR, ('current_value',)),)]
        assert any(r.status == 'missing_incremental' for r in report.diagnostics)
    else:
        assert alerts == []
    if kind == 'match':
        assert report.candidate[-1] is prior.rows[MAR]
    if kind in ('empty', 'refused_refresh', 'overlap'):
        assert prior.reads == []
    preserved(snapshot, daily, prior, events)
    print(f'route={route}; case={kind}; status={expected}; alerts={len(alerts)}; comparison={compare.call_count}; raw_passes={raw.passes}; prior=preserved')


@pytest.mark.parametrize('route', ['ordinary', 'replacement'])
def test_local_sink_failure_isolated_and_lock_held_without_recursive_alert(tmp_path, route):
    daily, prior, events = inputs()
    prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)
    snapshot = prior.rows.copy(), daily.rows, events
    baseline = run(route, tmp_path, daily, prior, events)
    received = []

    def sink(payload):
        received.append(payload)
        for contender in ('ordinary', 'replacement'):
            skipped = run(contender, tmp_path, object(), prior, object(),
                          on_mismatch=lambda _: pytest.fail('중첩 알림'))
            assert diagnostics(contender, skipped).status == 'skipped_overlap'
        raise RuntimeError('local_receiver_failed')

    with patch.object(api, 'replay_synthetic_month_comparison', wraps=replay.replay_synthetic_month_comparison) as compare:
        result = run(route, tmp_path, daily, prior, events, on_mismatch=sink)
    assert result == baseline and len(received) == compare.call_count == 1
    assert run(route, tmp_path, daily, prior, events) == baseline
    preserved(snapshot, daily, prior, events)
    print(f'route={route}; receiver_failure=isolated; sink_calls=comparison=1; contenders_alerts=0; lock_recovered=True')


@pytest.mark.parametrize(('route', 'stage'), [
    ('ordinary', 'partial'), ('ordinary', 'replay'), ('replacement', 'partial'),
    ('replacement', 'replay'), ('replacement', 'verification'),
])
def test_existing_exception_identity_without_alert(tmp_path, route, stage):
    daily, prior, events = inputs()
    prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)
    alerts = []
    failure = RuntimeError(stage)
    def fail(*args):
        raise failure
    if stage == 'verification':
        with pytest.raises(RuntimeError) as caught:
            run(route, tmp_path, daily, prior, events, verify=fail, on_mismatch=alerts.append)
    else:
        target = '_refresh_selected_month_comparison' if stage == 'partial' else 'replay_synthetic_month_comparison'
        with patch.object(api, target, side_effect=failure), pytest.raises(RuntimeError) as caught:
            run(route, tmp_path, daily, prior, events, on_mismatch=alerts.append)
    assert caught.value is failure and alerts == []
    assert replay._FULL_REPLAY_CAPTURE.get() is None
    assert diagnostics(route, run(route, tmp_path, daily, prior, events)).status == 'mismatch_offline'
    print(f'route={route}; exception={stage}; identity=preserved; alerts=0; lock_recovered=True')


@pytest.mark.parametrize('route', ['ordinary', 'replacement'])
@pytest.mark.parametrize('options', [{'zero_dec': True}, {'omit': date(2026, 12, 15)}])
def test_normal_zero_and_observation_gap_have_no_alert(tmp_path, route, options):
    daily, prior, events = inputs(**options)
    snapshot = prior.rows.copy(), daily.rows, events
    alerts = []
    result = run(route, tmp_path, daily, prior, events, on_mismatch=alerts.append)
    report = diagnostics(route, result)
    assert report.status == 'matched_offline' and alerts == []
    assert report.candidate[-1] is prior.rows[MAR] and report.candidate[1].change_rate is None
    preserved(snapshot, daily, prior, events)
    print(f'route={route}; normal={report.candidate[1].status}; alerts=0; candidate_and_prior=preserved')


@pytest.mark.parametrize('route', ['ordinary', 'replacement'])
def test_receiver_base_exception_propagates_and_releases_lock(tmp_path, route):
    daily, prior, events = inputs()
    prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)
    failure = KeyboardInterrupt('local_synthetic_interrupt')
    def sink(payload):
        raise failure
    with pytest.raises(KeyboardInterrupt) as caught:
        run(route, tmp_path, daily, prior, events, on_mismatch=sink)
    assert caught.value is failure and replay._FULL_REPLAY_CAPTURE.get() is None
    assert diagnostics(route, run(route, tmp_path, daily, prior, events)).status == 'mismatch_offline'
    print(f'route={route}; receiver_BaseException=propagated; lock_recovered=True')

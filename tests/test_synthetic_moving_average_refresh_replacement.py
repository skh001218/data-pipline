"""독립 원본 오라클과 동일 실행 tuple 결속으로 전체 교체 제안을 제한한다."""
from dataclasses import replace
from datetime import date
from fractions import Fraction
from unittest.mock import patch

import pytest

from generalization.source_v2 import daily_aggregate_candidate as daily_module
from generalization.source_v2 import local_moving_average_comparison as full
from generalization.source_v2 import local_moving_average_refresh as api
from generalization.source_v2.object_rank import MartDefinitionIdentity
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_incremental_moving_average import _NEW, _independent_full, _plan, _project
from test_synthetic_moving_average_refresh_overlap import _inputs, _OTHER_PERIOD, _SCOPE, _MART


def _attempt(scratch, config, prior, events, verify, **overrides):
    kwargs = dict(period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
    kwargs.update(overrides)
    plan = kwargs.pop('plan', _plan(_NEW))
    return api.refresh_verified_synthetic_seven_day_average_with_replacement_once(
        config, 'daily_event_totals', plan, prior, events, scratch=scratch,
        mart_id=_MART, verify_full=verify, **kwargs,
    )


def _alter(prior, days):
    prior.rows[days[0]] = replace(prior.rows[days[0]], averages=(Fraction(99), Fraction(999)))


def test_independent_full_same_execution_identity_counts_and_lock(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    _alter(prior, days)
    del prior.rows[days[-1]]
    snapshot = prior.rows.copy()
    calculated, definitions, calls, captures = [], [], [], []
    real = full.summarize_synthetic_seven_day_average

    def replay(daily, **kwargs):
        row = real(daily, **kwargs)
        calculated.append(row)
        definitions.append(daily.definition_identity)
        assert run_synthetic_refresh_once(tmp_path, _MART, lambda: pytest.fail('unlocked')) == 'skipped_overlap'
        return row

    def verify(definition, period, scope, rows):
        calls.append(rows)
        assert type(definition) is MartDefinitionIdentity and definition is definitions[0]
        assert period is _OTHER_PERIOD and scope is _SCOPE
        assert tuple(r for _, r in rows) == tuple(calculated)
        assert all(r is calculated[i] for i, (_, r) in enumerate(rows))
        assert {d: _project(r) for d, r in rows} == _independent_full(events, days)
        assert dict(rows)[date(2026, 1, 31)].averages is None
        assert run_synthetic_refresh_once(tmp_path, _MART, lambda: pytest.fail('unlocked')) == 'skipped_overlap'
        return api.SyntheticSevenDayReplacementEvidence(definition, period, scope, rows)

    real_capture = full._FullReplay

    def capture(*args):
        replay = real_capture(*args)
        captures.append(replay)
        return replay

    real_result = api.SyntheticSevenDayReplacementResult

    def assemble(*args, **kwargs):
        assert run_synthetic_refresh_once(tmp_path, _MART, lambda: pytest.fail('unlocked')) == 'skipped_overlap'
        return real_result(*args, **kwargs)

    with patch.object(full, 'summarize_synthetic_seven_day_average', side_effect=replay), patch.object(
        api, 'compare_synthetic_seven_day_average', wraps=api.compare_synthetic_seven_day_average,
    ) as compare, patch.object(api, 'SyntheticSevenDayReplacementResult', side_effect=assemble), patch.object(
        full, '_FullReplay', side_effect=capture,
    ), patch.object(daily_module, '_expected_rows', wraps=daily_module._expected_rows) as raw:
        result = _attempt(tmp_path, config, prior, events, verify)
    assert compare.call_count == len(calls) == 1 and len(calculated) == len(days)
    assert raw.call_count == 2  # 증분용 daily 한 번, 실제 전체 대조용 daily 한 번이다.
    assert len(captures) == 1 and result.replacement_candidate is calls[0] is captures[0].rows
    assert result.diagnostics.status == 'mismatch_offline' and result.diagnostics.candidate is None
    assert tuple(r.status for r in result.diagnostics.differences) == ('mismatch_offline', 'missing_incremental')
    assert prior.rows == snapshot and all(prior.rows[d] is r for d, r in snapshot.items())
    print('replacement=10 full rows; comparison=1; oracle=1; raw_rebuilds=2; same_tuple=True; daily_identity=True; missing_distinct=True; None_allowed=True; locked_through_assembly=True; prior_preserved=True')


@pytest.mark.parametrize('bad', ['definition', 'period', 'scope', 'clone', 'none', 'wrong_type', 'no_verifier'])
def test_unbound_or_absent_evidence_excludes_replacement(tmp_path, bad):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    _alter(prior, days)
    calls = []

    def verify(definition, period, scope, rows):
        calls.append(rows)
        assert {d: _project(r) for d, r in rows} == _independent_full(events, days)
        evidence = api.SyntheticSevenDayReplacementEvidence(definition, period, scope, rows)
        if bad == 'definition':
            return replace(evidence, definition_identity=replace(definition, contract_version=999))
        if bad == 'period':
            return replace(evidence, period=_SCOPE)
        if bad == 'scope':
            return replace(evidence, observation_scope=_OTHER_PERIOD)
        if bad == 'clone':
            clone = tuple(list(rows))
            assert clone == rows and clone is not rows
            return replace(evidence, full_rows=clone)
        return None if bad == 'none' else rows

    result = _attempt(tmp_path, config, prior, events, None if bad == 'no_verifier' else verify)
    assert len(calls) == (0 if bad == 'no_verifier' else 1) and result.replacement_candidate is None
    assert result.diagnostics.status == 'mismatch_offline'
    print(f'evidence={bad}; replacement=None; oracle={len(calls)}')


@pytest.mark.parametrize('kind', ['match', 'missing', 'refused', 'scope', 'overlap', 'delta_refused'])
def test_no_real_mismatch_never_calls_oracle(tmp_path, kind):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    if kind == 'missing':
        del prior.rows[days[-1]]
    kwargs = {'plan': _plan(None), 'period': None} if kind == 'refused' else {}
    if kind == 'scope':
        kwargs['full_scope'] = None
    with patch.object(api, 'compare_synthetic_seven_day_average', wraps=api.compare_synthetic_seven_day_average) as compare, patch.object(
        api, 'compare_synthetic_refresh_days', wraps=api.compare_synthetic_refresh_days,
    ) as delta, patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as daily:
        if kind == 'delta_refused':
            delta.side_effect = lambda *a, **k: None
        def attempt():
            return _attempt(tmp_path, config, prior, events, lambda *a: pytest.fail('oracle called'), **kwargs)
        if kind == 'scope':
            with pytest.raises(ValueError, match='^moving_average_observation_unconfirmed$'):
                attempt()
            result = None
        elif kind == 'overlap':
            held = []
            assert run_synthetic_refresh_once(tmp_path, _MART, lambda: held.append(attempt())) == 'ran_offline'
            result = held[0]
        else:
            result = attempt()
        assert compare.call_count == (1 if kind in ('match', 'missing') else 0)
        if kind in ('scope', 'refused', 'overlap'):
            assert prior.reads == daily.call_count == delta.call_count == 0
    if result is not None:
        assert result.replacement_candidate is None
        expected = {'match': 'matched_offline', 'missing': 'mismatch_offline', 'refused': 'refused_plan',
                    'delta_refused': 'refused_plan', 'overlap': 'skipped_overlap'}[kind]
        assert result.diagnostics.status == expected
        if kind == 'match':
            assert dict(result.diagnostics.candidate)[days[0]] is prior.rows[days[0]]
    print(f'gate={kind}; comparison={compare.call_count}; oracle=0; replacement=None')


def test_exceptions_preserved_capture_reset_and_legacy_contracts(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    _alter(prior, days)
    snapshot = prior.rows.copy()
    failure = RuntimeError('independent_oracle_failure')
    def fail(*args):
        raise failure
    with pytest.raises(RuntimeError) as caught:
        _attempt(tmp_path, config, prior, events, fail)
    assert caught.value is failure
    assert full._FULL_REPLAY_CAPTURE.get() is None
    with patch.object(api, 'compare_synthetic_seven_day_average', side_effect=failure) as compare:
        with pytest.raises(RuntimeError) as caught:
            _attempt(tmp_path, config, prior, events, fail)
        assert caught.value is failure and compare.call_count == 1
    assert full._FULL_REPLAY_CAPTURE.get() is None
    def recovered_oracle(definition, period, scope, rows):
        assert {d: _project(r) for d, r in rows} == _independent_full(events, days)
        return api.SyntheticSevenDayReplacementEvidence(definition, period, scope, rows)
    result = _attempt(tmp_path, config, prior, events, recovered_oracle)
    assert result.replacement_candidate is not None
    args = (config, 'daily_event_totals', _plan(_NEW), prior, events)
    kwargs = dict(period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
    assert api.refresh_verified_synthetic_seven_day_average(*args, **kwargs) is None
    assert api.refresh_verified_synthetic_seven_day_average_once(*args, scratch=tmp_path, mart_id=_MART, **kwargs) == ('ran_offline', None)
    assert api.refresh_verified_synthetic_seven_day_average_with_differences_once(*args, scratch=tmp_path, mart_id=_MART, **kwargs) == result.diagnostics
    assert prior.rows == snapshot and all(prior.rows[d] is r for d, r in snapshot.items())
    print('exception_identity=True; lock_recovered=True; capture_reset=True; legacy_contracts=True; prior_preserved=True')


@pytest.mark.parametrize('overrides,reason', [
    ({'period': None}, 'moving_average_period_unconfirmed'),
    ({'incremental_scope': None}, 'moving_average_observation_unconfirmed'),
    ({'full_scope': _OTHER_PERIOD}, 'moving_average_observation_mismatch'),
    ({'period': _SCOPE}, 'moving_average_window_outside_observation'),
])
def test_replacement_scope_rejection_is_before_all_work(tmp_path, overrides, reason):
    config, prior, events, _ = _inputs(_OTHER_PERIOD)
    with patch.object(api, 'prepare_daily_aggregate') as daily, patch.object(
        api, 'compare_synthetic_seven_day_average',
    ) as compare:
        with pytest.raises(ValueError, match=f'^{reason}$'):
            _attempt(tmp_path, config, prior, events, lambda *a: pytest.fail('oracle called'), **overrides)
        assert prior.reads == daily.call_count == compare.call_count == 0
    print(f'replacement_scope_error={reason}; reads=0; comparison=0; oracle=0')


def test_replacement_keeps_lock_guards_and_prior_after_invalid_row(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    with pytest.raises(ValueError, match='^invalid_synthetic_mart_id$'):
        api.refresh_verified_synthetic_seven_day_average_with_replacement_once(
            config, 'daily_event_totals', _plan(_NEW), prior, events,
            scratch=tmp_path, mart_id='../invalid', period=_OTHER_PERIOD,
            incremental_scope=_SCOPE, full_scope=_SCOPE, verify_full=None,
        )
    public = tmp_path / 'public'
    public.mkdir(mode=0o755)
    public.chmod(0o755)
    with pytest.raises(ValueError, match='^synthetic_lock_root_not_private$'):
        _attempt(public, config, prior, events, None)
    assert prior.reads == 0
    prior.rows[days[0]] = replace(prior.rows[days[0]], averages=(1, 7))
    snapshot = prior.rows.copy()
    with pytest.raises(ValueError, match='^invalid_incremental_moving_average_row$'):
        _attempt(tmp_path, config, prior, events, lambda *a: pytest.fail('oracle called'))
    assert prior.rows == snapshot and all(prior.rows[d] is r for d, r in snapshot.items())
    print('replacement_lock_guards=True; invalid_row_propagated=True; prior_preserved=True')



def test_previous_evidence_and_result_cannot_authorize_another_run(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    _alter(prior, days)
    evidence = []
    def oracle(definition, period, scope, rows):
        assert {d: _project(r) for d, r in rows} == _independent_full(events, days)
        evidence.append(api.SyntheticSevenDayReplacementEvidence(definition, period, scope, rows))
        return evidence[-1]
    first = _attempt(tmp_path, config, prior, events, oracle)
    previous_rows = first.replacement_candidate
    previous_diagnostics = first.diagnostics
    assert previous_rows is evidence[0].full_rows
    stale = _attempt(tmp_path, config, prior, events, lambda *a: evidence[0])
    assert stale.replacement_candidate is None
    # 대조 스파이가 보고서만 반환해도 이전 실행의 full tuple을 재사용하지 않는다.
    with patch.object(api, 'compare_synthetic_seven_day_average', return_value=previous_diagnostics.differences) as compare:
        uncaptured = _attempt(tmp_path, config, prior, events, lambda *a: pytest.fail('stale capture'))
        assert compare.call_count == 1 and uncaptured.replacement_candidate is None
    refused = _attempt(tmp_path, config, prior, events, oracle, plan=_plan(None))
    assert refused.diagnostics.status == 'refused_plan' and refused.replacement_candidate is None
    assert first.replacement_candidate is previous_rows and first.diagnostics is previous_diagnostics
    assert {d: _project(r) for d, r in previous_rows} == _independent_full(events, days)
    assert len(evidence) == 1 and full._FULL_REPLAY_CAPTURE.get() is None
    print('stale_evidence_rejected=True; uncaptured_spy_rejected=True; previous_result_identity=True; context_reset=True')

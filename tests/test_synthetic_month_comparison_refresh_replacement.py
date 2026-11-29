"""실제 연도 경계 갱신과 독립 raw 오라클로 전체 교체의 결속을 검증한다."""
from dataclasses import FrozenInstanceError, replace
from datetime import date
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import daily_aggregate_candidate as source
from generalization.source_v2 import local_month_comparison as local
from generalization.source_v2 import local_month_comparison_refresh as api
from generalization.source_v2 import local_month_comparison_replay as full
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.object_rank import MartDefinitionIdentity
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_incremental_month_comparison import (
    NOV, DEC, JAN, FEB, MAR, APR, MONTHS, _oracle, _plan, _project,
)
from test_synthetic_verified_month_comparison_refresh import MART, RawCounter, inputs, attempt as legacy


def attempt(scratch, daily, prior, events, verify, **overrides):
    args = dict(result_from=DEC, result_until=APR, observed_from=NOV, observed_until=APR,
                full_result_from=DEC, full_result_until=APR,
                full_observed_from=NOV, full_observed_until=APR)
    args.update(overrides)
    plan = args.pop('plan', _plan())
    return api.refresh_verified_synthetic_month_comparison_with_replacement_once(
        _load(SYNTHETIC), 'daily_event_totals', plan, daily, prior, events,
        scratch=scratch, mart_id=MART, verify_full=verify, **args)


def oracle(events, calls):
    def verify(definition, period, scope, rows):
        calls.append(rows)
        assert type(definition) is MartDefinitionIdentity
        assert period == UTCObservationRange(DEC, APR)
        assert scope == UTCObservationRange(NOV, APR)
        assert type(rows) is tuple and tuple(r.month_utc for r in rows) == MONTHS
        # 증분/비교 계산기를 호출하지 않는 원본 날짜별 합산 오라클이다.
        assert tuple(_project(r) for r in rows) == tuple(_oracle(events, m) for m in MONTHS)
        assert all(r.publication_allowed is False for r in rows)
        return api.SyntheticMonthComparisonReplacementEvidence(definition, period, scope, rows)
    return verify


def alter(prior):
    prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)


def preserved(snapshot, daily, prior, events):
    old_prior, old_daily, old_events = snapshot
    assert prior.rows == old_prior and all(prior.rows[m] is r for m, r in old_prior.items())
    assert daily.rows is old_daily and events is old_events


@pytest.mark.parametrize('options', [{}, {'zero_dec': True}, {'omit': date(2026, 12, 15)}])
def test_real_year_move_exact_tuple_raw_oracle_and_lock_through_assembly(tmp_path, options):
    daily, prior, events = inputs(**options)
    alter(prior)
    snapshot = prior.rows.copy(), daily.rows, events
    calls, calculated, definitions, captures, held = [], [], [], [], []
    raw = RawCounter()
    real_calc, real_capture = full.compare_synthetic_month_amount, full._FullReplay
    real_result = api.SyntheticMonthComparisonReplacementResult
    verify = oracle(events, calls)

    def contend(stage):
        before = raw.passes, raw.rows, prior.reads.copy()
        with patch.object(local, 'refresh_synthetic_month_comparison') as body:
            assert local.refresh_synthetic_month_comparison_once(
                object(), object(), object(), scratch=tmp_path, mart_id=MART,
            ) == ('skipped_overlap', None)
        body.assert_not_called()
        skipped = attempt(tmp_path, object(), prior, events, lambda *a: pytest.fail('경합 verifier'))
        assert skipped.diagnostics.status == 'skipped_overlap' and skipped.replacement_candidate is None
        assert (raw.passes, raw.rows, prior.reads) == before
        held.append(stage)

    def calculate(daily, **kwargs):
        row = real_calc(daily, **kwargs)
        calculated.append(row)
        definitions.append(daily.definition_identity)
        if len(calculated) == 1:
            contend('comparison')
        return row

    def capture(*args):
        replay = real_capture(*args)
        captures.append(replay)
        return replay

    def verifying(definition, period, scope, rows):
        contend('verification')
        assert definition is definitions[0]
        assert all(r is calculated[i] for i, r in enumerate(rows))
        assert rows is captures[0].rows
        return verify(definition, period, scope, rows)

    def assemble(*args, **kwargs):
        # 경합 결과의 조립은 재귀 검사를 피한다.
        if args[0].status != 'skipped_overlap':
            contend('assembly')
        return real_result(*args, **kwargs)

    with patch.object(full, 'compare_synthetic_month_amount', side_effect=calculate), patch.object(
        full, '_FullReplay', side_effect=capture,
    ), patch.object(api, 'replay_synthetic_month_comparison', wraps=full.replay_synthetic_month_comparison) as compare, patch.object(
        api, '_refresh_selected_month_comparison', wraps=local._refresh_selected_month_comparison,
    ) as partial, patch.object(source, '_expected_rows', side_effect=raw), patch.object(
        api, 'SyntheticMonthComparisonReplacementResult', side_effect=assemble,
    ):
        result = attempt(tmp_path, daily, prior, events, verifying)
    assert compare.call_count == partial.call_count == raw.passes == len(calls) == 1
    assert raw.rows == len(events) and len(calculated) == 4 and prior.reads == [MAR]
    assert held == ['comparison', 'verification', 'assembly']
    assert result.replacement_candidate is calls[0] is captures[0].rows
    assert result.diagnostics.status == 'mismatch_offline' and result.diagnostics.candidate is None
    assert result.diagnostics.diagnostics[-1].differing_fields == ('current_value',)
    with pytest.raises(FrozenInstanceError):
        result.replacement_candidate[0].current_value = 0
    if options:
        assert result.replacement_candidate[1].change_rate is None
    preserved(snapshot, daily, prior, events)
    print(f'year_move=12/31->1/1; options={options}; partial=1; comparison=1; full_months=4; '
          f'raw_passes={raw.passes}; raw_rows={raw.rows}; verifier=1; exact_tuple=True; '
          'lock=comparison/verification/assembly; original/prior=preserved')


@pytest.mark.parametrize('bad', ['definition', 'period', 'scope', 'clone', 'none', 'wrong_type', 'no_verifier'])
def test_unbound_evidence_is_rejected(tmp_path, bad):
    daily, prior, events = inputs()
    alter(prior)
    calls = []
    check = oracle(events, calls)

    def verify(*args):
        evidence = check(*args)
        if bad == 'definition':
            return replace(evidence, definition_identity=replace(evidence.definition_identity, contract_version=999))
        if bad == 'period':
            return replace(evidence, period=UTCObservationRange(JAN, APR))
        if bad == 'scope':
            return replace(evidence, observation_scope=UTCObservationRange(DEC, APR))
        if bad == 'clone':
            clone = tuple(list(evidence.full_rows))
            assert clone == evidence.full_rows and clone is not evidence.full_rows
            return replace(evidence, full_rows=clone)
        return None if bad == 'none' else args[-1]

    result = attempt(tmp_path, daily, prior, events, None if bad == 'no_verifier' else verify)
    assert len(calls) == (0 if bad == 'no_verifier' else 1)
    assert result.replacement_candidate is None and result.diagnostics.status == 'mismatch_offline'
    print(f'evidence={bad}; verifier={len(calls)}; replacement=None')


@pytest.mark.parametrize('kind', ['match', 'missing', 'overlap', 'held', 'invalid', 'empty', 'outside',
                                 'daily_refused', 'missing_prior', 'late_partial', 'metadata', 'definition', 'bad_raw'])
def test_no_candidate_gates_and_zero_unnecessary_work(tmp_path, kind):
    daily, prior, events = inputs()
    kwargs = {}
    if kind == 'held':
        kwargs['plan'] = _plan(None)
    elif kind == 'invalid':
        kwargs['result_from'] = date(2026, 12, 2)
    elif kind == 'empty':
        kwargs['plan'] = replace(_plan(), month_window=())
    elif kind == 'outside':
        kwargs.update(result_from=MAR, result_until=APR)
    elif kind == 'daily_refused':
        daily = replace(daily, status='failed_candidate')
    elif kind == 'missing_prior':
        del prior.rows[MAR]
    elif kind == 'metadata':
        kwargs['full_observed_from'] = DEC
    elif kind == 'definition':
        daily = replace(daily, definition_identity=replace(daily.definition_identity, mart_name='other'))
    elif kind == 'bad_raw':
        events = events + (('bad', '2026-10-01T00:00:00+09:00', 1),)
    snapshot = prior.rows.copy(), daily.rows, events
    raw = RawCounter()
    real_partial = local._refresh_selected_month_comparison

    def partial(*args):
        rows = real_partial(*args)
        if kind == 'late_partial':
            return None
        return tuple(r for r in rows if r.month_utc != JAN) if kind == 'missing' else rows

    with patch.object(api, '_refresh_selected_month_comparison', side_effect=partial) as delta, patch.object(
        api, 'replay_synthetic_month_comparison', wraps=full.replay_synthetic_month_comparison,
    ) as compare, patch.object(source, '_expected_rows', side_effect=raw):
        def run():
            return attempt(tmp_path, daily, prior, events, lambda *a: pytest.fail('불필요 verifier'), **kwargs)
        if kind == 'overlap':
            held = []
            assert run_synthetic_refresh_once(tmp_path, MART, lambda: held.append(run())) == 'ran_offline'
            result = held[0]
        else:
            result = run()
    early = kind in ('overlap', 'held', 'invalid', 'empty', 'outside', 'daily_refused')
    refused_partial = kind in ('missing_prior', 'late_partial')
    assert compare.call_count == (0 if early or refused_partial else 1)
    assert raw.passes == (1 if kind in ('match', 'missing', 'bad_raw') else 0)
    if early:
        assert delta.call_count == 0 and prior.reads == []
    expected = ('matched_offline' if kind == 'match' else 'mismatch_offline' if kind == 'missing'
                else 'skipped_overlap' if kind == 'overlap' else 'no_targets_offline' if kind in ('empty', 'outside')
                else 'refused_replay' if kind in ('metadata', 'definition', 'bad_raw') else 'refused_refresh')
    assert result.diagnostics.status == expected and result.replacement_candidate is None
    if kind == 'match':
        assert result.diagnostics.candidate[-1] is prior.rows[MAR]
    if kind == 'missing':
        assert result.diagnostics.diagnostics[1].status == 'missing_incremental'
    preserved(snapshot, daily, prior, events)
    print(f'gate={kind}; partial={delta.call_count}; comparison={compare.call_count}; '
          f'raw_passes={raw.passes}; verifier=0; status={expected}; replacement=None')


def test_mixed_real_difference_and_missing_requires_full_tuple_verification(tmp_path):
    daily, prior, events = inputs()
    alter(prior)
    real = local._refresh_selected_month_comparison
    calls = []
    def partial(*args):
        return tuple(r for r in real(*args) if r.month_utc != JAN)
    with patch.object(api, '_refresh_selected_month_comparison', side_effect=partial):
        result = attempt(tmp_path, daily, prior, events, oracle(events, calls))
        denied = attempt(tmp_path, daily, prior, events, lambda *a: None)
    assert result.replacement_candidate is calls[0] and len(calls[0]) == 4
    assert tuple(r.status for r in result.diagnostics.diagnostics) == (
        'matched_offline', 'missing_incremental', 'matched_offline', 'mismatch_offline')
    assert denied.replacement_candidate is None and denied.diagnostics == result.diagnostics
    print('mixed=mismatch+missing; whole_tuple_verified=4; verifier=1/run; rejected_without_evidence=True')


def test_stale_unavailable_and_report_without_real_fields_are_not_evidence(tmp_path):
    daily, prior, events = inputs()
    alter(prior)
    evidence = []
    check = oracle(events, [])
    def verify(*args):
        evidence.append(check(*args))
        return evidence[-1]
    first = attempt(tmp_path, daily, prior, events, verify)
    stale = attempt(tmp_path, daily, prior, events, lambda *a: evidence[0])
    assert stale.replacement_candidate is None
    with patch.object(api, 'replay_synthetic_month_comparison', return_value=first.diagnostics.diagnostics) as compare:
        uncaptured = attempt(tmp_path, daily, prior, events, lambda *a: pytest.fail('이전 capture'))
    assert compare.call_count == 1 and uncaptured.replacement_candidate is None
    real = full.replay_synthetic_month_comparison
    def no_fields(*args, **kwargs):
        return tuple(replace(r, differing_fields=()) for r in real(*args, **kwargs))
    with patch.object(api, 'replay_synthetic_month_comparison', side_effect=no_fields):
        refused = attempt(tmp_path, daily, prior, events, lambda *a: pytest.fail('필드 없는 mismatch'))
    assert refused.replacement_candidate is None
    assert first.replacement_candidate is evidence[0].full_rows and len(evidence) == 1
    assert full._FULL_REPLAY_CAPTURE.get() is None
    print('stale/equal_copy/unavailable/report_only=reject; no_fields_verifier=0; previous_result=preserved')


@pytest.mark.parametrize('stage', ['partial', 'comparison', 'verification', 'assembly'])
def test_exception_identity_capture_cleanup_lock_recovery_and_legacy(tmp_path, stage):
    daily, prior, events = inputs()
    alter(prior)
    snapshot = prior.rows.copy(), daily.rows, events
    failure = RuntimeError(stage)
    def fail(*args):
        raise failure
    target = {'partial': '_refresh_selected_month_comparison', 'comparison': 'replay_synthetic_month_comparison',
              'assembly': 'SyntheticMonthComparisonReplacementResult'}.get(stage)
    if target:
        with patch.object(api, target, side_effect=failure), pytest.raises(RuntimeError) as caught:
            attempt(tmp_path, daily, prior, events, oracle(events, []))
    else:
        with pytest.raises(RuntimeError) as caught:
            attempt(tmp_path, daily, prior, events, fail)
    assert caught.value is failure and full._FULL_REPLAY_CAPTURE.get() is None
    result = attempt(tmp_path, daily, prior, events, oracle(events, []))
    assert result.replacement_candidate is not None
    assert legacy(tmp_path, daily, prior, events) == result.diagnostics
    preserved(snapshot, daily, prior, events)
    print(f'exception={stage}; identity=True; capture_reset=True; same_lock_recovered=True; legacy=preserved')


@pytest.mark.parametrize('options', [{'zero_dec': True}, {'omit': date(2026, 12, 15)}])
def test_normal_zero_and_observation_gap_keep_incremental_candidate(tmp_path, options):
    daily, prior, events = inputs(**options)
    result = attempt(tmp_path, daily, prior, events, lambda *a: pytest.fail('정상 None verifier'))
    assert result.diagnostics.status == 'matched_offline' and result.replacement_candidate is None
    rows = result.diagnostics.candidate
    assert rows[-1] is prior.rows[MAR] and rows[1].change_rate is None
    assert tuple(_project(r) for r in rows) == tuple(_oracle(events, m) for m in MONTHS)
    print(f'normal={rows[1].status}; incremental_candidate=True; verifier=0; replacement=None')


@pytest.mark.parametrize('key', ['result_from', 'result_until', 'observed_from', 'observed_until',
                                'full_result_from', 'full_result_until',
                                'full_observed_from', 'full_observed_until'])
def test_unconfirmed_metadata_never_calls_verifier_or_reads_full_raw(tmp_path, key):
    daily, prior, events = inputs()
    alter(prior)
    raw = RawCounter()
    with patch.object(source, '_expected_rows', side_effect=raw):
        result = attempt(tmp_path, daily, prior, events,
                         lambda *a: pytest.fail('메타 없는 verifier'), **{key: None})
    assert result.replacement_candidate is None and raw.passes == raw.rows == 0
    assert result.diagnostics.status == ('refused_replay' if key.startswith('full_') else 'refused_refresh')
    assert full._FULL_REPLAY_CAPTURE.get() is None
    print(f'unconfirmed={key}; raw=0; verifier=0; replacement=None')


def test_independent_oracle_rejects_wrong_full_calculation_and_late_failure(tmp_path):
    daily, prior, events = inputs()
    snapshot = prior.rows.copy(), daily.rows, events
    real = full.compare_synthetic_month_amount
    calls, checked = [], []
    def wrong(daily, **kwargs):
        row = real(daily, **kwargs)
        return replace(row, current_value=-999) if row.month_utc == MAR else row
    def verify(definition, period, scope, rows):
        calls.append(rows)
        # 대조의 mismatch 판정이 있어도 전체 raw 오라클과 다르면 근거를 내지 않는다.
        checked.extend(r.month_utc for r in rows)
        if tuple(_project(r) for r in rows) != tuple(_oracle(events, m) for m in MONTHS):
            return None
        pytest.fail('오염된 전체 계산이 오라클을 통과함')
    with patch.object(full, 'compare_synthetic_month_amount', side_effect=wrong):
        result = attempt(tmp_path, daily, prior, events, verify)
    assert len(calls) == 1 and tuple(checked) == MONTHS and result.replacement_candidate is None
    with patch.object(full, 'compare_synthetic_month_amount', side_effect=[prior.rows[DEC], ValueError('late_full')]):
        refused = attempt(tmp_path, daily, prior, events, lambda *a: pytest.fail('부분 full verifier'))
    assert refused.diagnostics.status == 'refused_replay' and refused.replacement_candidate is None
    assert full._FULL_REPLAY_CAPTURE.get() is None
    preserved(snapshot, daily, prior, events)
    print('full_calculation_wrong=oracle_rejected; checked_months=4; verifier=1; late_full_verifier=0; prior=preserved')


def test_replacement_uses_existing_lock_guards_before_any_input_read(tmp_path):
    daily, prior, events = inputs()
    public = tmp_path / 'public'
    public.mkdir(mode=0o755)
    public.chmod(0o755)
    with patch.object(api, '_select_synthetic_month_comparison') as select, patch.object(
        api, 'replay_synthetic_month_comparison',
    ) as compare:
        with pytest.raises(ValueError, match='^synthetic_lock_root_not_private$'):
            attempt(public, daily, prior, events, lambda *a: pytest.fail('잠금 거부 verifier'))
        with pytest.raises(ValueError, match='^invalid_synthetic_mart_id$'):
            api.refresh_verified_synthetic_month_comparison_with_replacement_once(
                object(), 'unused', object(), object(), object(), object(),
                scratch=tmp_path, mart_id='../invalid', verify_full=None,
            )
        assert select.call_count == compare.call_count == 0 and prior.reads == []
    print('lock_guards=preserved; input/comparison/verifier=0')

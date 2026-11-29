"""전월 갱신·독립 대조·반환의 단일 잠금과 읽기 전용 후보 계약."""
from collections.abc import Mapping
from dataclasses import replace
from datetime import date
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import daily_aggregate_candidate as source
from generalization.source_v2 import local_month_comparison as local
from generalization.source_v2 import local_month_comparison_refresh as api
from generalization.source_v2 import local_month_comparison_replay as replay
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_incremental_month_comparison import (
    NOV, DEC, JAN, FEB, MAR, APR, MONTHS, OLD, NEW,
    _daily, _events, _full, _oracle, _plan, _project,
)

MART = 'synthetic_previous_month'


class Prior(Mapping):
    def __init__(self, rows):
        self.rows, self.reads = rows, []

    def __getitem__(self, key):
        self.reads.append(key)
        return self.rows[key]

    def __iter__(self):
        raise AssertionError('prior 전체 순회 금지')

    def __len__(self):
        raise AssertionError('prior 전체 길이 조회 금지')


def inputs(**event_options):
    events = _events(NEW, **event_options)
    prior = _full(_daily(_events(OLD, **event_options)))
    return _daily(events), Prior(prior), events


def attempt(scratch, daily, prior, events, **overrides):
    args = dict(result_from=DEC, result_until=APR, observed_from=NOV, observed_until=APR,
                full_result_from=DEC, full_result_until=APR,
                full_observed_from=NOV, full_observed_until=APR)
    args.update(overrides)
    plan = args.pop('plan', _plan())
    return api.refresh_verified_synthetic_month_comparison_once(
        _load(SYNTHETIC), 'daily_event_totals', plan, daily, prior, events,
        scratch=scratch, mart_id=MART, **args)


class RawCounter:
    """검증기의 실제 원본 스캔에서 패스 수와 소비한 행 수를 센다."""
    def __init__(self):
        self.passes = self.rows = 0
        self.real = source._expected_rows

    def __call__(self, events):
        self.passes += 1

        def counted():
            for row in events:
                self.rows += 1
                yield row

        return self.real(counted())


@pytest.mark.parametrize('options', [{}, {'zero_dec': True}, {'omit': date(2026, 12, 15)}])
def test_year_boundary_real_partial_and_independent_full(tmp_path, options):
    daily, prior, events = inputs(**options)
    snapshot = prior.rows.copy(), daily.rows, events
    raw = RawCounter()
    with patch.object(source, '_expected_rows', side_effect=raw), \
         patch.object(api, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock, \
         patch.object(api, '_refresh_selected_month_comparison', wraps=local._refresh_selected_month_comparison) as partial, \
         patch.object(api, 'replay_synthetic_month_comparison', wraps=replay.replay_synthetic_month_comparison) as full, \
         patch.object(local, 'compare_synthetic_month_amount', wraps=local.compare_synthetic_month_amount) as calc:
        result = attempt(tmp_path, daily, prior, events)
    assert result.status == 'matched_offline'
    assert tuple(_project(r) for r in result.candidate) == tuple(_oracle(events, m) for m in MONTHS)
    assert result.candidate[-1] is prior.rows[MAR]
    assert tuple(c.kwargs['month_utc'] for c in calc.call_args_list) == (DEC, JAN, FEB)
    assert all(r.status == 'matched_offline' for r in result.diagnostics)
    assert lock.call_count == partial.call_count == full.call_count == raw.passes == 1
    assert raw.rows == len(events) and prior.reads == [MAR]
    metadata = full.call_args.kwargs
    assert metadata['incremental_definition_identity'] is daily.definition_identity
    assert (metadata['incremental_result_from'], metadata['incremental_result_until']) == (DEC, APR)
    assert (metadata['incremental_observed_from'], metadata['incremental_observed_until']) == (NOV, APR)
    assert prior.rows == snapshot[0] and daily.rows is snapshot[1] and events is snapshot[2]
    assert all(prior.rows[m] is r for m, r in snapshot[0].items())
    assert all(not r.publication_allowed for r in result.candidate)
    print(f'year_move=Dec31->Jan01; options={options}; status={result.status}; '
          f'partial_months=3; replay_calls=1; raw_passes={raw.passes}; raw_rows={raw.rows}; independent_oracle=True')


@pytest.mark.parametrize('drift', ['prior', 'independent_full', 'missing_key'])
def test_actual_difference_and_missing_key_keep_month_diagnostics(tmp_path, drift):
    daily, prior, events = inputs()
    if drift == 'prior':
        prior.rows[MAR] = replace(prior.rows[MAR], current_value=-1)
    elif drift == 'independent_full':
        events = events + (('independent_difference', '2027-03-01T12:00:00Z', 11),)
    snapshot = prior.rows.copy()
    real_partial = local._refresh_selected_month_comparison

    def partial(*args, **kwargs):
        rows = real_partial(*args, **kwargs)
        # 기존 부분 API는 완전 tuple만 내므로 반환 경계에서 키 유실을 주입한다.
        return tuple(r for r in rows if r.month_utc != JAN) if drift == 'missing_key' else rows

    with patch.object(api, '_refresh_selected_month_comparison', side_effect=partial), \
         patch.object(api, 'replay_synthetic_month_comparison', wraps=replay.replay_synthetic_month_comparison) as full:
        result = attempt(tmp_path, daily, prior, events)
    assert result.status == 'mismatch_offline' and result.candidate is None
    assert full.call_count == 1
    bad = tuple(r for r in result.diagnostics if r.status != 'matched_offline')
    assert len(bad) == 1
    assert bad[0].month_utc == (JAN if drift == 'missing_key' else MAR)
    assert bad[0].status == ('missing_incremental' if drift == 'missing_key' else 'mismatch_offline')
    assert bool(bad[0].differing_fields) == (drift != 'missing_key')
    assert prior.rows == snapshot and all(prior.rows[m] is r for m, r in snapshot.items())
    print(f'drift={drift}; candidate=None; diagnostics={bad}')


@pytest.mark.parametrize('case', ['held', 'invalid', 'empty', 'outside', 'daily_refused'])
def test_gate_before_prior_partial_replay_or_raw(tmp_path, case):
    daily, prior, events = inputs()
    plan, kwargs = _plan(), {}
    if case == 'held':
        plan = replace(plan, month_window=None, window_hold_reason='unconfirmed')
    elif case == 'invalid':
        kwargs['result_from'] = date(2026, 12, 2)
    elif case == 'empty':
        plan = replace(plan, month_window=())
    elif case == 'outside':
        kwargs.update(result_from=MAR, result_until=APR)
    else:
        daily = replace(daily, status='failed_candidate')
    raw = RawCounter()
    with patch.object(source, '_expected_rows', side_effect=raw), \
         patch.object(api, '_refresh_selected_month_comparison') as partial, \
         patch.object(api, 'replay_synthetic_month_comparison') as full:
        result = attempt(tmp_path, daily, prior, events, plan=plan, **kwargs)
    assert result.status == ('no_targets_offline' if case in ('empty', 'outside') else 'refused_refresh')
    assert result.candidate is None and result.diagnostics == ()
    assert prior.reads == [] and partial.call_count == full.call_count == raw.passes == raw.rows == 0
    print(f'gate={case}; status={result.status}; prior=partial=replay=raw=0')


@pytest.mark.parametrize('case', ['definition', 'period', 'observation', 'missing_prior', 'late_partial'])
def test_refusals_do_not_read_full_source_and_allow_reacquisition(tmp_path, case):
    daily, prior, events = inputs()
    kwargs = {}
    if case == 'definition':
        daily = replace(daily, definition_identity=replace(daily.definition_identity, mart_name='other'))
    elif case == 'period':
        kwargs['full_result_until'] = MAR
    elif case == 'observation':
        kwargs['full_observed_from'] = DEC
    elif case == 'missing_prior':
        del prior.rows[MAR]
    snapshot = prior.rows.copy()
    raw = RawCounter()
    real_calc = local.compare_synthetic_month_amount
    with patch.object(source, '_expected_rows', side_effect=raw), \
         patch.object(api, 'replay_synthetic_month_comparison', wraps=replay.replay_synthetic_month_comparison) as full, \
         patch.object(local, 'compare_synthetic_month_amount',
                      side_effect=[prior.rows[DEC], ValueError('late_refusal')]
                      if case == 'late_partial' else real_calc):
        result = attempt(tmp_path, daily, prior, events, **kwargs)
    partial_failure = case in ('missing_prior', 'late_partial')
    assert result.status == ('refused_refresh' if partial_failure else 'refused_replay')
    assert result.candidate is None and result.diagnostics == ()
    assert full.call_count == (0 if partial_failure else 1) and raw.passes == raw.rows == 0
    assert prior.rows == snapshot and all(prior.rows[m] is r for m, r in snapshot.items())
    good_daily, good_prior, good_events = inputs()
    assert attempt(tmp_path, good_daily, good_prior, good_events).status == 'matched_offline'
    print(f'refused={case}; replay_calls={full.call_count}; raw_passes=0; reacquired=True')


@pytest.mark.parametrize('stage', ['partial', 'replay', 'assembly'])
def test_real_independent_fd_contention_with_standalone_and_new_api(tmp_path, stage):
    daily, prior, events = inputs()
    raw = RawCounter()
    real_partial = local._refresh_selected_month_comparison
    real_replay = replay.replay_synthetic_month_comparison
    result_type = api.SyntheticMonthComparisonRefreshResult
    partial_calculator = local.compare_synthetic_month_amount
    full_calculator = replay.compare_synthetic_month_amount
    counts = dict(lock=0, callback=0, partial=0, replay=0, assembly=0,
                  partial_month=0, full_month=0)
    held = []

    def lock(scratch, mart_id, callback):
        counts['lock'] += 1

        def body():
            counts['callback'] += 1
            callback()

        return run_synthetic_refresh_once(scratch, mart_id, body)

    def contend():
        before = counts.copy(), raw.passes, raw.rows, prior.reads.copy()
        # 단독 래퍼도 별도 open fd로 동일 inode를 획득하려 한다.
        with patch.object(local, 'refresh_synthetic_month_comparison') as standalone:
            assert local.refresh_synthetic_month_comparison_once(
                object(), object(), object(), scratch=tmp_path, mart_id=MART,
            ) == ('skipped_overlap', None)
        standalone.assert_not_called()
        skipped = attempt(tmp_path, object(), prior, events)
        assert skipped.status == 'skipped_overlap' and skipped.candidate is None
        assert counts == before[0] | {'lock': before[0]['lock'] + 2}
        assert (raw.passes, raw.rows, prior.reads) == before[1:]
        held.append(stage)

    def partial(*args, **kwargs):
        counts['partial'] += 1
        return real_partial(*args, **kwargs)

    def full(*args, **kwargs):
        counts['replay'] += 1
        return real_replay(*args, **kwargs)

    def partial_month(*args, **kwargs):
        row = partial_calculator(*args, **kwargs)
        counts['partial_month'] += 1
        # 실제 첫 월 계산 후, 나머지 월 계산과 병합 전에 경합한다.
        if stage == 'partial' and counts['partial_month'] == 1:
            contend()
        return row

    def full_month(*args, **kwargs):
        row = full_calculator(*args, **kwargs)
        counts['full_month'] += 1
        # 실제 독립 전체 첫 월 계산 후, 나머지 대조와 진단 조립 전에 경합한다.
        if stage == 'replay' and counts['full_month'] == 1:
            contend()
        return row

    def assemble(*args, **kwargs):
        result = result_type(*args, **kwargs)
        if result.status == 'matched_offline':
            counts['assembly'] += 1
            if stage == 'assembly':
                contend()
        return result

    with patch.object(api, 'run_synthetic_refresh_once', side_effect=lock), \
         patch.object(local, 'run_synthetic_refresh_once', side_effect=lock), \
         patch.object(api, '_refresh_selected_month_comparison', side_effect=partial), \
         patch.object(api, 'replay_synthetic_month_comparison', side_effect=full), \
         patch.object(api, 'SyntheticMonthComparisonRefreshResult', side_effect=assemble), \
         patch.object(local, 'compare_synthetic_month_amount', side_effect=partial_month), \
         patch.object(replay, 'compare_synthetic_month_amount', side_effect=full_month), \
         patch.object(source, '_expected_rows', side_effect=raw):
        result = attempt(tmp_path, daily, prior, events)
    assert result.status == 'matched_offline' and held == [stage]
    assert counts == dict(lock=3, callback=1, partial=1, replay=1, assembly=1,
                          partial_month=3, full_month=4)
    assert raw.passes == 1 and raw.rows == len(events) and prior.reads == [MAR]
    inode = (tmp_path / f'{MART}.lock').stat().st_ino
    assert attempt(tmp_path, daily, prior, events).status == 'matched_offline'
    assert (tmp_path / f'{MART}.lock').stat().st_ino == inode
    print(f'held_stage={stage}; counts={counts}; contenders_callback=prior=partial=replay=raw=0; '
          f'owner_raw_passes={raw.passes}; owner_raw_rows={raw.rows}; independent_fd=True; reacquired=True')


def test_unexpected_replay_exception_releases_same_lock(tmp_path):
    daily, prior, events = inputs()
    snapshot = prior.rows.copy()
    failure = RuntimeError('independent_full_failed')
    with patch.object(api, 'replay_synthetic_month_comparison', side_effect=failure):
        with pytest.raises(RuntimeError) as caught:
            attempt(tmp_path, daily, prior, events)
    assert caught.value is failure
    assert prior.rows == snapshot and all(prior.rows[m] is r for m, r in snapshot.items())
    assert attempt(tmp_path, daily, prior, events).status == 'matched_offline'
    print('replay_exception_identity=True; prior_preserved=True; same_lock_reacquired=True')

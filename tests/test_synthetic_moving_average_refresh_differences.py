"""실제 날짜별 대조 한 번으로 후보와 차이를 결정하는 잠금 계약을 확인한다."""
from dataclasses import replace
from datetime import date
from fractions import Fraction
from unittest.mock import patch

import pytest

from generalization.source_v2 import local_moving_average_comparison as full
from generalization.source_v2.event_time_join_local import _MAX_FIXTURE_ROWS
from generalization.source_v2 import local_moving_average_refresh as api
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_incremental_moving_average import _NEW, _independent_full, _plan, _project
from test_synthetic_moving_average_refresh_overlap import _inputs, _OTHER_PERIOD, _SCOPE, _MART


def _attempt(scratch, config, prior, events, **overrides):
    kwargs = dict(period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
    kwargs.update(overrides)
    plan = kwargs.pop('plan', _plan(_NEW))
    return api.refresh_verified_synthetic_seven_day_average_with_differences_once(
        config, 'daily_event_totals', plan, prior, events,
        scratch=scratch, mart_id=_MART, **kwargs,
    )


def test_real_differences_missing_and_existing_contracts(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    # 갱신 대상 밖의 두 날짜에 실제 필드 차이와 별도의 행 누락을 만든다.
    altered, missing = days[0], days[-1]
    prior.rows[altered] = replace(prior.rows[altered], averages=(Fraction(9), Fraction(99)),
                                  observed_days=5, missing_days=(date(2026, 1, 29),), partial_period=True)
    del prior.rows[missing]
    snapshot = prior.rows.copy()
    completed = []
    real = full.summarize_synthetic_seven_day_average

    def replay(*args, **kwargs):
        completed.append(kwargs['as_of_utc'])
        return real(*args, **kwargs)

    with patch.object(api, 'compare_synthetic_seven_day_average',
                      wraps=api.compare_synthetic_seven_day_average) as compare, patch.object(
        full, 'summarize_synthetic_seven_day_average', side_effect=replay,
    ):
        result = _attempt(tmp_path, config, prior, events)
        assert result.status == 'mismatch_offline' and result.candidate is None
        actual = tuple((str(r.day_utc), r.status, r.differing_fields) for r in result.differences)
        assert actual == (
            ('2026-01-30', 'mismatch_offline', ('averages', 'observed_days', 'missing_days', 'partial_period')),
            ('2026-02-08', 'missing_incremental', ()),
        )
        assert compare.call_count == 1 and tuple(completed) == days
        print(f'status={result.status}; differences={actual}; compare=1; replay_days={tuple(map(str, completed))}')
        # 기존 단독/잠금 API도 같은 불일치에서 부분 후보를 반환하지 않는다.
        args = (config, 'daily_event_totals', _plan(_NEW), prior, events)
        kwargs = dict(period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
        assert api.refresh_verified_synthetic_seven_day_average(*args, **kwargs) is None
        assert api.refresh_verified_synthetic_seven_day_average_once(
            *args, scratch=tmp_path, mart_id=_MART, **kwargs,
        ) == ('ran_offline', None)
        assert compare.call_count == 3 and completed == list(days) * 3
    assert prior.rows == snapshot and all(prior.rows[d] is r for d, r in snapshot.items())


def test_match_none_identity_and_lock_held_through_assembly(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    snapshot = prior.rows.copy()
    real_result = api.SyntheticSevenDayRefreshResult
    assembled = []

    def assemble(*args, **kwargs):
        # 최종 후보/차이 반환 객체를 조립하는 순간에도 실제 동일 키 재획득이 차단된다.
        assert run_synthetic_refresh_once(tmp_path, _MART, lambda: pytest.fail('잠금 해제됨')) == 'skipped_overlap'
        result = real_result(*args, **kwargs)
        assembled.append(result)
        return result

    with patch.object(api, 'SyntheticSevenDayRefreshResult', side_effect=assemble), patch.object(
        api, 'compare_synthetic_seven_day_average', wraps=api.compare_synthetic_seven_day_average,
    ) as compare:
        result = _attempt(tmp_path, config, prior, events)
        assert compare.call_count == 1
    assert assembled == [result]
    assert result.status == 'matched_offline' and result.differences == ()
    assert result.candidate is not None
    candidate = dict(result.candidate)
    assert candidate[days[0]] is prior.rows[days[0]] and candidate[days[-1]] is prior.rows[days[-1]]
    assert candidate[date(2026, 1, 31)].averages is None
    assert {d: _project(r) for d, r in result.candidate} == _independent_full(events, days)
    assert all(not r.publication_allowed for r in candidate.values())
    assert prior.rows == snapshot and all(prior.rows[d] is r for d, r in snapshot.items())
    print('status=matched_offline; dates=2026-01-30..2026-02-08; compare=1; 2026-01-31=None/matched; identity=True; assembly_locked=True')


def test_overlap_does_not_read_or_calculate_and_reacquires(tmp_path):
    config, prior, events, _ = _inputs(_OTHER_PERIOD)
    with patch.object(api, 'prepare_daily_aggregate') as daily, patch.object(
        api, 'compare_synthetic_refresh_days',
    ) as delta, patch.object(api, 'compare_synthetic_seven_day_average') as compare:
        def owner():
            result = _attempt(tmp_path, config, prior, events, period=None)
            assert result.status == 'skipped_overlap'
            assert result.candidate is None and result.differences == ()
        assert run_synthetic_refresh_once(tmp_path, _MART, owner) == 'ran_offline'
        assert prior.reads == daily.call_count == delta.call_count == compare.call_count == 0
    assert _attempt(tmp_path, config, prior, events).status == 'matched_offline'
    print('status=skipped_overlap; input_reads=0; daily=0; delta=0; compare=0; reacquired=matched_offline')


@pytest.mark.parametrize('overrides,reason', [
    ({'period': None}, 'moving_average_period_unconfirmed'),
    ({'incremental_scope': None}, 'moving_average_observation_unconfirmed'),
    ({'full_scope': None}, 'moving_average_observation_unconfirmed'),
    ({'full_scope': UTCObservationRange(date(2026, 1, 25), _SCOPE.end)}, 'moving_average_observation_mismatch'),
    ({'period': UTCObservationRange(date(2026, 1, 29), _OTHER_PERIOD.end)}, 'moving_average_window_outside_observation'),
    ({'period': UTCObservationRange(date(2026, 1, 30), date.fromordinal(date(2026, 1, 30).toordinal() + _MAX_FIXTURE_ROWS + 1)),
      'incremental_scope': UTCObservationRange(date(2026, 1, 24), date.max),
      'full_scope': UTCObservationRange(date(2026, 1, 24), date.max)}, 'synthetic_fixture_limit'),
])
def test_scope_errors_propagate_before_inputs(tmp_path, overrides, reason):
    config, prior, events, _ = _inputs(_OTHER_PERIOD)
    with patch.object(api, 'prepare_daily_aggregate') as daily, patch.object(
        api, 'compare_synthetic_seven_day_average',
    ) as compare:
        with pytest.raises(ValueError, match=f'^{reason}$'):
            _attempt(tmp_path, config, prior, events, **overrides)
        assert prior.reads == daily.call_count == compare.call_count == 0
    print(f'raised={reason}; input_reads=0; compare=0')


def test_plan_refusal_and_input_exception_identity(tmp_path):
    config, prior, events, _ = _inputs(_OTHER_PERIOD)
    with patch.object(api, 'prepare_daily_aggregate') as daily, patch.object(
        api, 'compare_synthetic_seven_day_average',
    ) as compare:
        result = _attempt(tmp_path, config, prior, events, plan=_plan(None), period=None)
        assert result.status == 'refused_plan' and result.candidate is None and result.differences == ()
        assert prior.reads == daily.call_count == compare.call_count == 0
    # 실제 입력 검증 오류와 대조 중 발생한 예외를 차이 결과로 바꾸지 않는다.
    with pytest.raises(ValueError, match='^moving_average_event_outside_observation$'):
        _attempt(tmp_path, config, prior, (('outside', '2026-02-09T00:00:00Z', 1),))
    failure = ValueError('invalid_incremental_moving_average_row')
    with patch.object(api, 'compare_synthetic_seven_day_average', side_effect=failure) as compare:
        with pytest.raises(ValueError) as caught:
            _attempt(tmp_path, config, prior, events)
        assert caught.value is failure and compare.call_count == 1
    assert _attempt(tmp_path, config, prior, events).status == 'matched_offline'
    print('status=refused_plan; compare=0; input_error=propagated; exception_identity=True; recovered=True')



def test_real_invalid_retained_row_propagates_and_lock_recovers(tmp_path):
    config, prior, events, days = _inputs(_OTHER_PERIOD)
    original = prior.rows[days[0]]
    prior.rows[days[0]] = replace(original, averages=(1, 7))
    snapshot = prior.rows.copy()
    with patch.object(api, 'compare_synthetic_seven_day_average',
                      wraps=api.compare_synthetic_seven_day_average) as compare:
        with pytest.raises(ValueError, match='^invalid_incremental_moving_average_row$'):
            _attempt(tmp_path, config, prior, events)
        assert compare.call_count == 1
    assert prior.rows == snapshot and all(prior.rows[d] is r for d, r in snapshot.items())
    prior.rows[days[0]] = original
    result = _attempt(tmp_path, config, prior, events)
    args = (config, 'daily_event_totals', _plan(_NEW), prior, events)
    kwargs = dict(period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
    assert result.candidate == api.refresh_verified_synthetic_seven_day_average(*args, **kwargs)
    assert ('ran_offline', result.candidate) == api.refresh_verified_synthetic_seven_day_average_once(
        *args, scratch=tmp_path, mart_id=_MART, **kwargs,
    )
    print('real_input_error=invalid_incremental_moving_average_row; compare=1; recovered=True; standalone/locked_equal=True')


def test_new_lock_api_keeps_mart_and_private_directory_guards(tmp_path):
    config, prior, events, _ = _inputs(_OTHER_PERIOD)
    with pytest.raises(ValueError, match='^invalid_synthetic_mart_id$'):
        api.refresh_verified_synthetic_seven_day_average_with_differences_once(
            config, 'daily_event_totals', _plan(_NEW), prior, events,
            scratch=tmp_path, mart_id='../invalid',
            period=_OTHER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE,
        )
    public = tmp_path / 'public'
    public.mkdir(mode=0o755)
    public.chmod(0o755)
    with pytest.raises(ValueError, match='^synthetic_lock_root_not_private$'):
        _attempt(public, config, prior, events)
    assert prior.reads == 0
    print('lock_guards=invalid_synthetic_mart_id,synthetic_lock_root_not_private; input_reads=0; compare=0')

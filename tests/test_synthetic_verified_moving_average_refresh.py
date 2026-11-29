"""Verify caller-owned success, refusal and recovery with real local calculations."""
from datetime import date, datetime
from unittest import TestCase
from unittest.mock import patch

import generalization.source_v2.local_moving_average_refresh as api
from generalization.cli import _load
from generalization.source_v2 import local_day_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.moving_average import summarize_synthetic_seven_day_average
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_incremental_moving_average import _independent_full, _NEW, _OLD, _plan, _project


def test_verified_refresh_preserves_last_success_until_full_match():
    config = _load(SYNTHETIC)
    mart = 'daily_event_totals'
    scope = UTCObservationRange(date(2026, 1, 24), date(2026, 2, 9))
    period = UTCObservationRange(date(2026, 1, 30), date(2026, 2, 6))
    days = tuple(date.fromordinal(n) for n in range(period.start.toordinal(), period.end.toordinal()))
    stable = tuple((str(day), f'{day}T12:00:00Z', 7)
                   for day in (date.fromordinal(n) for n in range(scope.start.toordinal(), scope.end.toordinal()))
                   if day != date(2026, 1, 31))
    before = stable + (('moved', _OLD, 14),)
    after = stable + (('moved', _NEW, 14),)
    daily = prepare_daily_aggregate(config, mart, before)
    prior = {day: summarize_synthetic_seven_day_average(daily, as_of_utc=day) for day in days}
    forward = _plan(_NEW)
    reverse = plan_synthetic_event_refresh_periods(
        (('moved', 'p', 1),), (), changes=(DirectEventChange(
            'moved', 'modified', datetime.fromisoformat(_NEW), datetime.fromisoformat(_OLD),
        ),), confirmed_event_times=(), changed_product_keys=(), key_verified=True,
    )

    with patch.object(local, 'summarize_synthetic_seven_day_average',
                      wraps=summarize_synthetic_seven_day_average) as calc, patch.object(
        api, 'compare_synthetic_seven_day_average', wraps=api.compare_synthetic_seven_day_average,
    ) as compare:
        def attempt(plan, rows, events, *, full_scope: UTCObservationRange | None = scope):
            return api.refresh_verified_synthetic_seven_day_average(
                config, mart, plan, rows, events, period=period, incremental_scope=scope, full_scope=full_scope,
            )

        # The caller adopts only an entirely verified candidate, not an intermediate delta.
        first = attempt(forward, prior, after)
        assert first is not None
        accepted = dict(first)
        assert tuple(accepted) == days
        assert accepted[days[0]] is prior[days[0]] and accepted[days[1]].averages is None
        assert {day: _project(row) for day, row in first} == _independent_full(after, days)
        affected = tuple(call.kwargs['as_of_utc'] for call in calc.call_args_list)
        assert affected == days[1:] and compare.call_count == 1
        print(f'first=matched; affected={tuple(map(str, affected))}; gap={accepted[days[1]].averages}; preserved={days[0]}')

        snapshot = accepted.copy()
        # Omitting a retained row or hiding a change outside the plan must not return any rows.
        missing = {day: row for day, row in accepted.items() if day != days[0]}
        drifted = before + (('unplanned', '2026-01-29T12:00:00Z', 21),)
        assert attempt(reverse, missing, before) is None
        assert attempt(reverse, accepted, drifted) is None
        assert compare.call_count == 3
        calc.reset_mock()
        assert attempt(_plan(None), accepted, before) is None
        with TestCase().assertRaisesRegex(ValueError, '^moving_average_observation_unconfirmed$'):
            attempt(reverse, accepted, before, full_scope=None)
        assert calc.call_count == 0 and compare.call_count == 3
        assert accepted == snapshot and all(accepted[day] is row for day, row in snapshot.items())
        print('rejected=missing_row,unplanned_drift,refused_plan,unconfirmed_scope; no_candidate; prior_unchanged=True')

        final = attempt(reverse, accepted, before)
        assert final is not None and dict(final)[days[0]] is accepted[days[0]]
        assert {day: _project(row) for day, row in final} == _independent_full(before, days)
        assert tuple(call.kwargs['as_of_utc'] for call in calc.call_args_list) == affected and compare.call_count == 4
        print(f'refresh_again=matched; full_days={len(final)}; restored_average={dict(final)[days[1]].averages}')

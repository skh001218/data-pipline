"""Compare incremental windows against a full local replay, including missing evidence."""
from dataclasses import replace
from datetime import date, timedelta
from fractions import Fraction
from unittest import TestCase
from unittest.mock import patch

import generalization.source_v2.local_moving_average_comparison as api
from generalization.cli import _load
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.local_day_comparison import compare_synthetic_refresh_days
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.moving_average import SyntheticSevenDayAverage, summarize_synthetic_seven_day_average
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_incremental_moving_average import _independent_full, _NEW, _OLD, _plan, _project

_PERIOD = UTCObservationRange(date(2026, 1, 30), date(2026, 2, 9))
_SCOPE = UTCObservationRange(date(2026, 1, 24), _PERIOD.end)
_MART = 'daily_event_totals'


def test_full_replay_distinguishes_match_difference_and_missing_row():
    config = _load(SYNTHETIC)
    days = tuple(date.fromordinal(n) for n in range(_PERIOD.start.toordinal(), _PERIOD.end.toordinal()))
    stable = tuple((str(day), f'{day}T12:00:00Z', 7)
                   for day in (_SCOPE.start + timedelta(days=n) for n in range(16))
                   if day != date(2026, 1, 31))
    after = stable + (('moved', _NEW, 14),)
    before_daily = prepare_daily_aggregate(config, _MART, stable + (('moved', _OLD, 14),))
    after_daily = prepare_daily_aggregate(config, _MART, after)
    prior = {day: summarize_synthetic_seven_day_average(before_daily, as_of_utc=day) for day in days}
    delta = compare_synthetic_refresh_days(_plan(_NEW), after_daily, window_dependency='trailing_7_days')
    assert delta is not None
    # The incremental side comes from the real refresh plus caller-retained dates.
    incremental = {**prior, **{row.as_of_utc: row for row in delta}}
    assert {day: _project(row) for day, row in incremental.items()} == _independent_full(after, days)

    def compare(rows: dict[date, SyntheticSevenDayAverage]):
        return api.compare_synthetic_seven_day_average(
            config, _MART, rows, after, period=_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE,
        )

    reports = compare(incremental)
    assert tuple(row.day_utc for row in reports) == days
    assert all(row.status == 'matched_offline' and not row.differing_fields for row in reports)
    gap, missing, altered = date(2026, 1, 31), date(2026, 2, 1), date(2026, 2, 7)
    assert incremental[gap].averages is None and reports[1].status == 'matched_offline'
    supplied = incremental.copy()
    del supplied[missing]
    supplied[altered] = replace(supplied[altered], averages=(Fraction(1), Fraction(7)))
    coverage_changed = date(2026, 2, 2)
    supplied[coverage_changed] = replace(supplied[coverage_changed], missing_days=(missing,))
    snapshot = supplied.copy()
    changed = tuple((str(row.day_utc), row.status, row.differing_fields) for row in compare(supplied)
                    if row.status != 'matched_offline')
    assert changed == (
        ('2026-02-01', 'missing_incremental', ()),
        ('2026-02-02', 'mismatch_offline', ('missing_days',)),
        ('2026-02-07', 'mismatch_offline', ('averages',)),
    )
    assert supplied == snapshot and all(supplied[day] is row for day, row in snapshot.items())
    print(f'full_match={len(reports)}; observed_gap={gap}:None/matched_offline; differences={changed}; unchanged=True')


def test_refuses_unconfirmed_scope_before_input_access():
    # Any incremental lookup before the evidence gate is an error.
    class UnreadRows(dict[date, SyntheticSevenDayAverage]):
        def __getitem__(self, key):
            raise AssertionError(f'unexpected incremental lookup: {key}')

        def get(self, key, default=None):
            return self[key]

    key = _PERIOD.start
    rows = UnreadRows({key: SyntheticSevenDayAverage(_SCOPE.start, key, None, 0, (), True)})
    snapshot = rows.copy()
    changed_scope = UTCObservationRange(date(2026, 1, 25), _SCOPE.end)
    with patch.object(api, 'prepare_daily_aggregate', wraps=prepare_daily_aggregate) as rebuild:
        for period, left, right, reason in (
            (None, _SCOPE, _SCOPE, 'moving_average_period_unconfirmed'),
            (_PERIOD, None, _SCOPE, 'moving_average_observation_unconfirmed'),
            (_PERIOD, _SCOPE, None, 'moving_average_observation_unconfirmed'),
            (_PERIOD, _SCOPE, changed_scope, 'moving_average_observation_mismatch'),
            (_PERIOD, changed_scope, changed_scope, 'moving_average_window_outside_observation'),
        ):
            with patch.object(api, 'summarize_synthetic_seven_day_average') as summarize:
                with TestCase().assertRaisesRegex(ValueError, f'^{reason}$'):
                    api.compare_synthetic_seven_day_average(
                        _load(SYNTHETIC), _MART, rows, (), period=period,
                        incremental_scope=left, full_scope=right,
                    )
                assert summarize.call_count == rebuild.call_count == 0
            assert rows == snapshot and all(dict.__getitem__(rows, day) is row for day, row in snapshot.items())
            print(f'refused={reason}; rebuilds={rebuild.call_count}; unchanged=True')
    with TestCase().assertRaisesRegex(ValueError, '^moving_average_event_outside_observation$'):
        api.compare_synthetic_seven_day_average(
            _load(SYNTHETIC), _MART, rows, (('outside', '2026-02-09T00:00:00Z', 1),),
            period=_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE,
        )
    assert rows == snapshot and all(dict.__getitem__(rows, day) is row for day, row in snapshot.items())
    print('refused=moving_average_event_outside_observation; unchanged=True')

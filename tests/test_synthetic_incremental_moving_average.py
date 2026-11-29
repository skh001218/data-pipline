"""Verify incremental trailing averages against an independent UTC event scan."""
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from unittest.mock import patch

from generalization.cli import _load
from generalization.source_v2 import local_day_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from generalization.source_v2.moving_average import SyntheticSevenDayAverage, summarize_synthetic_seven_day_average
from test_elp_mart_plan_daily_generation import SYNTHETIC

_Events = tuple[tuple[str, str, int], ...]
_Averages = tuple[Fraction, Fraction] | None
_Projection = tuple[date, _Averages, int, tuple[date, ...], bool]
_FIRST = date(2026, 1, 30)
_LAST = date(2026, 2, 8)
_OLD = '2026-01-31T23:59:59Z'
_NEW = '2026-02-01T00:00:00Z'


def _plan(after: str | None):
    return plan_synthetic_event_refresh_periods(
        (('moved', 'p', 1),), (), changes=(DirectEventChange(
            'moved', 'modified', datetime.fromisoformat(_OLD),
            None if after is None else datetime.fromisoformat(after),
        ),), confirmed_event_times=(), changed_product_keys=(), key_verified=True,
    )


def _independent_full(events: _Events, days: tuple[date, ...]) -> dict[date, _Projection]:
    # Read the raw fixture, not daily candidate rows or moving-average helpers.
    buckets: dict[date, list[int]] = {}
    for _, ts, amount in events:
        day = datetime.fromisoformat(ts).astimezone(timezone.utc).date()
        buckets.setdefault(day, []).append(amount)
    result = {}
    for day in days:
        start = day - timedelta(days=6)
        window = tuple(start + timedelta(days=n) for n in range(7))
        missing = tuple(d for d in window if d not in buckets)
        averages = None if missing else (
            Fraction(sum(len(buckets[d]) for d in window), 7),
            Fraction(sum(sum(buckets[d]) for d in window), 7),
        )
        result[day] = (start, averages, 7 - len(missing), missing, bool(missing))
    return result


def _project(row: SyntheticSevenDayAverage) -> _Projection:
    return row.window_start, row.averages, row.observed_days, row.missing_days, row.partial_period


def test_incremental_move_matches_full_period_and_preserves_last_result_on_refusal():
    days = tuple(date.fromordinal(n) for n in range(_FIRST.toordinal(), _LAST.toordinal() + 1))
    # Move the only Jan 31 observation into Feb 1, which already has an event.
    context_start = _FIRST - timedelta(days=6)
    dates = (date.fromordinal(n) for n in range(context_start.toordinal(), _LAST.toordinal() + 1))
    stable = tuple((str(day), f'{day}T12:00:00Z', 0 if day == _FIRST else 7)
                   for day in dates if day != date(2026, 1, 31))
    before = stable + (('moved', _OLD, 14),)
    after = stable + (('moved', _NEW, 14),)
    config = _load(SYNTHETIC)
    original_daily = prepare_daily_aggregate(config, 'daily_event_totals', before)
    updated_daily = prepare_daily_aggregate(config, 'daily_event_totals', after)
    assert original_daily.status == updated_daily.status == 'ready_offline'
    prior = {day: summarize_synthetic_seven_day_average(original_daily, as_of_utc=day) for day in days}
    assert {day: _project(row) for day, row in prior.items()} == _independent_full(before, days)

    with patch.object(local, 'summarize_synthetic_seven_day_average',
                      wraps=summarize_synthetic_seven_day_average) as calculate:
        changed = local.compare_synthetic_refresh_days(
            _plan(_NEW), updated_daily, window_dependency='trailing_7_days',
        )
    assert changed is not None
    affected = tuple(row.as_of_utc for row in changed)
    assert affected == days[1:-1]
    assert tuple(call.kwargs['as_of_utc'] for call in calculate.call_args_list) == affected
    # Only the caller combines returned targets with the existing unaffected rows.
    accepted = {**prior, **{row.as_of_utc: row for row in changed}}
    assert {day: _project(row) for day, row in accepted.items()} == _independent_full(after, days)
    assert {day for day in days if accepted[day] is prior[day]} == {_FIRST, _LAST}
    assert all(not row.publication_allowed for row in accepted.values())
    first = changed[0]
    assert _project(first)[1:] == (None, 6, (date(2026, 1, 31),), True)
    assert changed[-1].averages == (Fraction(8, 7), Fraction(9))

    snapshot = accepted.copy()
    failed_plan = _plan(None)
    assert failed_plan.reasons == ('missing_event_timestamp',)
    with patch.object(local, 'summarize_synthetic_seven_day_average',
                      side_effect=AssertionError('refused plan reached the calculator')) as calculate:
        refused = local.compare_synthetic_refresh_days(
            failed_plan, updated_daily, window_dependency='trailing_7_days',
        )
    assert refused is None and calculate.call_count == 0
    assert accepted == snapshot and all(accepted[day] is row for day, row in snapshot.items())
    assert {day: _project(row) for day, row in prior.items()} == _independent_full(before, days)
    print(f'affected={tuple(map(str, affected))}; full_match={len(accepted)} days; '
          f'unaffected={_FIRST},{_LAST}; gap={first.as_of_utc}:{first.averages}/{first.observed_days}; '
          f'gap_recovered={changed[-1].as_of_utc}:{changed[-1].averages}; '
          f'refused={failed_plan.reasons}; result={refused}; calculator_calls={calculate.call_count}; preserved=True')

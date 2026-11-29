"""Read-only incremental previous-month comparisons against a raw UTC oracle."""
from calendar import monthrange
from collections.abc import Mapping
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_month_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from generalization.source_v2.previous_period_change import compare_synthetic_month_amount
from test_elp_mart_plan_daily_generation import SYNTHETIC

NOV, DEC, JAN, FEB, MAR, APR = (date(2026, 11, 1), date(2026, 12, 1), date(2027, 1, 1),
                               date(2027, 2, 1), date(2027, 3, 1), date(2027, 4, 1))
MONTHS = (DEC, JAN, FEB, MAR)
OLD, NEW = '2026-12-31T23:59:59Z', '2027-01-01T00:00:00Z'


def _plan(after=NEW):
    return plan_synthetic_event_refresh_periods(
        (('moved', 'p', 1),), (), changes=(DirectEventChange(
            'moved', 'modified', datetime.fromisoformat(OLD),
            None if after is None else datetime.fromisoformat(after)),),
        confirmed_event_times=(), changed_product_keys=(), key_verified=True,
        window_dependency='previous_month',
    )


def _events(timestamp, *, omit=None, zero_dec=False):
    days = (NOV + timedelta(days=n) for n in range((APR - NOV).days))
    # Both months retain distinct observations after the timestamp moves.
    stable = tuple((str(d), f'{d}T12:00:00Z',
                    0 if zero_dec and DEC <= d < JAN else 2 if d < JAN else 3)
                   for d in days if d != omit)
    return stable + (('moved', timestamp, 0 if zero_dec else 10),)


def _daily(events):
    result = prepare_daily_aggregate(_load(SYNTHETIC), 'daily_event_totals', events)
    assert result.status == 'ready_offline'
    return result


def _full(daily, months=MONTHS, start=NOV, end=APR):
    return {m: compare_synthetic_month_amount(daily, month_utc=m, observed_from=start,
                                             observed_until=end) for m in months}


def _oracle(events, month):
    buckets = {}
    for _, timestamp, amount in events:
        day = datetime.fromisoformat(timestamp).astimezone(timezone.utc).date()
        buckets[day] = buckets.get(day, 0) + amount
    previous = (month - timedelta(days=1)).replace(day=1)
    totals, missing = [], []
    for first in (previous, month):
        days = tuple(first + timedelta(days=n) for n in range(monthrange(first.year, first.month)[1]))
        gaps = tuple(d for d in days if d not in buckets)
        missing.extend(gaps)
        totals.append(None if gaps else sum(buckets[d] for d in days))
    before, now = totals
    status = ('partial_observation' if missing else
              'previous_value_out_of_scope' if before <= 0 else 'complete')
    rate = Fraction(now - before, before) if status == 'complete' else None
    return status, now, before, rate, bool(missing), tuple(missing)


def _project(row):
    return (row.status, row.current_value, row.previous_value, row.change_rate,
            row.partial_period, row.missing_days)


def _refresh(plan, daily, prior, **kwargs):
    args = dict(result_from=DEC, result_until=APR, observed_from=NOV, observed_until=APR)
    args.update(kwargs)
    return local.refresh_synthetic_month_comparison(plan, daily, prior, **args)


def test_actual_year_boundary_move_matches_full_and_independent_scan():
    before, after = _events(OLD), _events(NEW)
    daily = _daily(after)
    prior = _full(_daily(before))
    snapshot = prior.copy()
    plan = _plan()
    assert tuple(p.start for p in plan.month_window) == (DEC, JAN, FEB)
    # Repeated January evidence must still calculate once.
    plan = replace(plan, month_window=plan.month_window + (plan.month_window[1],))
    with patch.object(local, 'compare_synthetic_refresh_months', wraps=local.compare_synthetic_refresh_months) as compare, \
         patch.object(local, 'compare_synthetic_month_amount', wraps=compare_synthetic_month_amount) as calculate:
        result = _refresh(plan, daily, prior)
    assert result is not None
    assert compare.call_count == 1
    assert tuple(c.kwargs['month_utc'] for c in calculate.call_args_list) == (DEC, JAN, FEB)
    assert result == tuple(_full(daily).values())
    assert tuple(_project(r) for r in result) == tuple(_oracle(after, m) for m in MONTHS)
    assert [(r.previous_value, r.current_value, r.change_rate) for r in result[:3]] == [
        (60, 62, Fraction(1, 30)), (62, 103, Fraction(41, 62)), (103, 84, Fraction(-19, 103))]
    assert result[-1] is prior[MAR]
    assert all(not r.publication_allowed for r in result)
    assert prior == snapshot and all(prior[m] is r for m, r in snapshot.items())
    print('move=2026-12-31->2027-01-01; affected=Dec,Jan,Feb; Jan_calls=1; '
          'values=60/62,62/103,103/84; full/raw_match=True; March_identity=True; prior_preserved=True')


class _BoundedPrior(Mapping):
    def __init__(self, rows, allowed):
        self.rows, self.allowed, self.reads = rows, allowed, []

    def __getitem__(self, key):
        assert key in self.allowed, 'read outside result period'
        self.reads.append(key)
        return self.rows[key]

    def __iter__(self):
        pytest.fail('must not scan prior outside result period')

    def __len__(self):
        pytest.fail('must not inspect full prior')


@pytest.mark.parametrize(('start', 'end', 'targets'), [(JAN, FEB, (JAN,)), (FEB, APR, (FEB,)),
                                                       (MAR, APR, ())])
def test_half_open_filter_before_calculation_and_bounded_prior_reads(start, end, targets):
    daily = _daily(_events(NEW))
    rows = _full(daily)
    allowed = tuple(m for m in MONTHS if start <= m < end and m not in targets)
    prior = _BoundedPrior(rows, allowed)
    with patch.object(local, 'compare_synthetic_month_amount', wraps=compare_synthetic_month_amount) as calculate:
        result = _refresh(_plan(), daily, prior, result_from=start, result_until=end)
    assert tuple(r.month_utc for r in result) == tuple(m for m in MONTHS if start <= m < end)
    assert tuple(c.kwargs['month_utc'] for c in calculate.call_args_list) == targets
    assert prior.reads == list(allowed)
    assert all(r is rows[r.month_utc] for r in result if r.month_utc in allowed)


@pytest.mark.parametrize(('omit', 'zero_dec'), [(date(2026, 12, 15), False), (None, True)])
def test_missing_days_and_zero_denominator_keep_existing_policy(omit, zero_dec):
    events = _events(NEW, omit=omit, zero_dec=zero_dec)
    daily = _daily(events)
    result = _refresh(_plan(), daily, _full(daily))
    assert result == tuple(_full(daily).values())
    assert tuple(_project(r) for r in result) == tuple(_oracle(events, m) for m in MONTHS)
    assert result[1].change_rate is None
    assert result[1].status == ('partial_observation' if omit else 'previous_value_out_of_scope')
    print(f'January={_project(result[1])}; existing_policy_preserved=True')


@pytest.mark.parametrize(('start', 'end'), [(JAN, APR), (NOV, date(2027, 1, 15))])
def test_explicit_observation_scope_keeps_outside_and_partial_diagnostics(start, end):
    daily = _daily(_events(NEW))
    result = _refresh(_plan(), daily, _full(daily), observed_from=start, observed_until=end)
    assert result[:3] == tuple(_full(daily, (DEC, JAN, FEB), start, end).values())
    print(f'observation={start}..{end}; statuses={tuple(r.status for r in result[:3])}')


@pytest.mark.parametrize('bad', ['held', 'missing_evidence', 'missing_observation', 'invalid_observation',
                                  'missing_result', 'invalid_result', 'non_month_boundary',
                                  'missing_prior', 'wrong_prior', 'failed_daily'])
def test_refusal_before_calculation_returns_no_partial_rows_and_preserves_prior(bad):
    daily, plan = _daily(_events(NEW)), _plan()
    prior = _full(daily)
    kwargs = {}
    if bad == 'held':
        plan = replace(plan, month_window=None, window_hold_reason='window_dependency_unconfirmed')
    elif bad == 'missing_evidence':
        plan = _plan(None)
    elif bad == 'missing_observation':
        kwargs['observed_from'] = None
    elif bad == 'invalid_observation':
        kwargs['observed_until'] = NOV
    elif bad == 'missing_result':
        kwargs['result_until'] = None
    elif bad == 'invalid_result':
        kwargs['result_until'] = DEC
    elif bad == 'non_month_boundary':
        kwargs['result_from'] = date(2026, 12, 2)
    elif bad == 'missing_prior':
        del prior[MAR]
    elif bad == 'wrong_prior':
        prior[MAR] = prior[JAN]
    elif bad == 'failed_daily':
        daily = replace(daily, status='failed_candidate')
    snapshot = prior.copy()
    with patch.object(local, 'compare_synthetic_refresh_months', side_effect=AssertionError('calculated refusal')):
        assert _refresh(plan, daily, prior, **kwargs) is None
    assert prior == snapshot and all(prior[m] is r for m, r in snapshot.items())
    print(f'refused={bad}; candidate=None; calculation_calls=0; prior_preserved=True')


def test_calculator_failure_does_not_leak_partial_candidate():
    daily = _daily(_events(NEW))
    prior = _full(daily)
    snapshot = prior.copy()
    with patch.object(local, 'compare_synthetic_month_amount',
                      side_effect=[prior[DEC], ValueError('snapshot_invalid')]):
        assert _refresh(_plan(), daily, prior) is None
    assert prior == snapshot and all(prior[m] is r for m, r in snapshot.items())
    print('late_failure: candidate=None; prior_preserved=True')

"""Execute one recurrence fixture against the generated SQLite SELECT only."""
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
import sqlite3

import pytest

from generalization.cli import _load
from generalization.source_v2 import recurrence
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.recurrence import generate_repurchase, summarize_monthly_repurchase
from test_elp_source_validate import _example


def _epoch(text):
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp())


@pytest.fixture
def recurrence_db():
    """Provide a caller-owned, query-only SQLite memory fixture."""
    # The caller attests complete synthetic history through February 1. Extra rows
    # deliberately cover the excluded endpoint, other actors and nonpayment actions.
    fixture = [
        ('exact', 'order_paid', '2026-01-01T00:00:00'),
        ('exact', 'order_paid', '2026-01-31T00:00:00'),  # Included: +30 days exactly.
        ('late', 'order_paid', '2026-01-01T00:00:00'),
        ('late', 'order_paid', '2026-01-31T00:00:01'),
        ('same', 'order_paid', '2026-01-01T00:00:00'),
        ('same', 'order_paid', '2026-01-01T00:00:00'),  # Excluded: exact start time.
        ('same', 'purchase', '2026-01-02T00:00:00'),
        ('short', 'order_paid', '2026-01-03T00:00:00'),
        ('short', 'order_paid', '2026-01-04T00:00:00'),  # Still excluded from denominator.
        ('short', 'order_paid', '2026-02-02T00:00:00'),  # The closed +30d endpoint is unobserved.
        ('outside', 'order_paid', '2026-02-02T00:00:00'),  # Not a start in the covered slice.
    ]
    with _synthetic_recurrence_db(fixture) as db:
        yield db


@contextmanager
def _synthetic_recurrence_db(events):
    # Bind only original events to a private SQLite memory fixture.
    db = sqlite3.connect(':memory:')
    try:
        db.execute('create temp table synthetic_recurrence_events '
                   '(actor_id text not null, action text not null, event_epoch_s integer not null) strict')
        db.executemany('insert into temp.synthetic_recurrence_events values (?, ?, ?)',
                       [(a, action, _epoch(at)) for a, action, at in events])
        db.execute('pragma query_only = on')
        yield db
    finally:
        db.close()


@pytest.fixture
def recurrence_rows(recurrence_db):
    """Run the original generated SQL for the existing customer-level checks."""
    cfg = _load(_example())
    with pytest.raises(ValueError, match='^observation_end_unconfirmed$'):
        generate_repurchase(cfg, 'repurchase_30d')
    model = generate_repurchase(cfg, 'repurchase_30d', complete_through=date(2026, 2, 1))
    assert model.execution_ready is False and model.dialect == 'sqlite'
    assert model.params == (_epoch('2026-02-02T00:00:00'), 30)
    return recurrence_db.execute(model.sql, model.params).fetchall()


def test_approved_first_payment_recurrence(recurrence_rows):
    rows = recurrence_rows
    assert rows == [
        ('exact', '2026-01', 1, 1, 'repeated'),
        ('late', '2026-01', 1, 0, 'not_repeated'),
        ('same', '2026-01', 1, 0, 'not_repeated'),
        ('short', '2026-01', 0, None, 'observation_insufficient'),
    ]
    # Group the existing customer-level rows, not the number of payment events.
    eligible_by_month: Counter[str] = Counter()
    repeated_by_month: Counter[str] = Counter()
    for _, cohort_month, eligible, repeated, _ in rows:
        eligible_by_month[cohort_month] += eligible
        repeated_by_month[cohort_month] += int(repeated == 1)
    # The short-history customer has a repeat payment but contributes to neither count.
    assert dict(eligible_by_month) == {'2026-01': 3}
    assert dict(repeated_by_month) == {'2026-01': 1}
    # Compare the callable result to the independent monthly fixture oracle.
    assert summarize_monthly_repurchase(rows) == ((
        '2026-01', AggregateRatio(repeated_by_month['2026-01'], eligible_by_month['2026-01'], Fraction(1, 3)),
    ),)
    # Reuse the existing insufficient customer row to exercise a zero denominator.
    short_rows = [row for row in rows if row[0] == 'short']
    assert summarize_monthly_repurchase(short_rows) == (('2026-01', AggregateRatio(0, 0, None)),)
    with pytest.raises(ValueError, match='^duplicate_recurrence_customer$'):
        summarize_monthly_repurchase([rows[0], rows[0]])
    with pytest.raises(ValueError, match='^invalid_recurrence_outcome$'):
        summarize_monthly_repurchase([('short', '2026-01', 0, 1, 'observation_insufficient')])


@pytest.mark.parametrize('zero_eligible', [False, True])
def test_monthly_repurchase_rejects_excess_repeat_count(recurrence_rows, zero_eligible):
    # Mutate only the monthly numerator; keep the SQL customer rows untouched.
    rows = [row for row in recurrence_rows if row[0] == 'short'] if zero_eligible else recurrence_rows
    ((month, normal),) = summarize_monthly_repurchase(rows)
    with pytest.raises(ValueError, match='^proportion_out_of_range$') as exc:
        recurrence._monthly_repurchase_ratio(normal.denominator + 1, normal.denominator)
    print(f'{month}: normal={normal.numerator}/{normal.denominator} ({normal.value}); '
          f'mutated={normal.denominator + 1}/{normal.denominator}: {exc.value}')


def test_insufficient_observation_rejects_denominator_eligibility(recurrence_rows):
    # Flip only the denominator flag in the real SQL row. The resulting 1/4
    # would be a valid proportion, so the customer outcome must be rejected first.
    mutated = [(actor, month, 1 if status == 'observation_insufficient' else eligible, repeated, status)
               for actor, month, eligible, repeated, status in recurrence_rows]
    with pytest.raises(ValueError, match='^invalid_recurrence_outcome$') as exc:
        summarize_monthly_repurchase(mutated)
    print(f'customer mutation: {mutated[-1]!r}: {exc.value}')


def test_local_repurchase_returns_validated_month(recurrence_db):
    result = recurrence.run_local_monthly_repurchase(
        recurrence_db, _load(_example()), 'repurchase_30d', complete_through=date(2026, 2, 1))
    assert result == (('2026-01', AggregateRatio(1, 3, Fraction(1, 3))),)
    # The entry point leaves the caller's connection open and query-only.
    assert recurrence_db.execute('pragma query_only').fetchone() == (1,)
    print(f'local monthly result: {result!r}')


def test_local_repurchase_rejects_mutated_customer_before_return(recurrence_db):
    mutated = []

    def flip_short_eligibility(_cursor, row):
        # Mutate one column at fetch time; execute the original generated SQL.
        if row[0] == 'short':
            assert row == ('short', '2026-01', 0, None, 'observation_insufficient')
            row = (*row[:2], 1, *row[3:])
            mutated.append(row)
        return row

    recurrence_db.row_factory = flip_short_eligibility
    with pytest.raises(ValueError, match='^invalid_recurrence_outcome$') as exc:
        recurrence.run_local_monthly_repurchase(
            recurrence_db, _load(_example()), 'repurchase_30d', complete_through=date(2026, 2, 1))
    assert mutated == [('short', '2026-01', 1, None, 'observation_insufficient')]
    print(f'local customer mutation: {mutated[0]!r}: {exc.value}; no result returned')


def test_local_repurchase_calendar_coverage_is_independent(recurrence_db):
    cfg = _load(_example())
    cut = date(2026, 2, 1)
    # Endpoints are caller-attested UTC coverage, not event extrema or the repeat cut.
    month_start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    month_end = datetime(2026, 2, 1, tzinfo=timezone.utc)
    partial_end = datetime(2026, 1, 31, 23, 59, 59, tzinfo=timezone.utc)
    expected = (('2026-01', AggregateRatio(1, 3, Fraction(1, 3))),)
    assert recurrence.run_local_monthly_repurchase(
        recurrence_db, cfg, 'repurchase_30d', complete_through=cut) == expected
    for bounds, partial in (((month_start, month_end), False),
                            ((month_start, partial_end), True), (None, None)):
        result = recurrence.run_local_monthly_repurchase_with_coverage(
            recurrence_db, cfg, 'repurchase_30d', complete_through=cut,
            confirmed_utc_range=bounds)
        assert tuple((row.month, row.ratio) for row in result) == expected
        assert result[0].partial_period is partial
        print(f'{result[0].month}: {result[0].ratio!r}; partial_period={partial!r}')


def test_local_repurchase_does_not_trust_invalid_coverage(recurrence_db):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    end = datetime(2026, 2, 1, tzinfo=timezone.utc)
    # Invalid clock/range inputs are never promoted to confirmed coverage.
    for bounds in ((start.replace(tzinfo=None), end), (end, start)):
        with pytest.raises(ValueError, match='^invalid_repurchase_coverage$'):
            recurrence.run_local_monthly_repurchase_with_coverage(
                recurrence_db, _load(_example()), 'repurchase_30d',
                complete_through=date(2026, 2, 1), confirmed_utc_range=bounds)


@pytest.mark.parametrize('days, anchored', [
    (7, (('2026-01', 0, 2, Fraction(0, 1)), ('2026-02', 3, 4, Fraction(3, 4)))),
    (30, (('2026-01', 1, 2, Fraction(1, 2)), ('2026-02', 2, 3, Fraction(2, 3)))),
])
def test_local_repurchase_matches_independent_raw_payments_across_months(days, anchored):
    # Repeats cross month boundaries; deliberately do not order the input.
    payments = (
        ('jan-exact', '2026-02-19T12:00:00'),  # Exactly 30 days after first payment.
        ('feb-short', '2026-02-03T00:00:00'),  # A repeat exists, but the window is incomplete.
        ('feb-repeat', '2026-03-03T00:00:00'),
        ('jan-exact', '2026-01-20T12:00:00'),
        ('jan-late', '2026-01-20T12:00:00'),
        ('jan-late', '2026-02-19T12:00:01'),  # One second outside the window.
        ('feb-repeat', '2026-02-01T00:00:00'),
        ('feb-repeat', '2026-02-02T00:00:00'),  # Two repeats still count as one customer.
        ('feb-early', '2026-02-01T10:00:00'),
        ('feb-early', '2026-02-08T10:00:00'),  # Exactly 7 days after first payment.
        ('feb-single', '2026-02-01T00:00:00'),
        ('feb-short', '2026-02-02T00:00:00'),  # Day 30 ends at the exclusive observation cut.
        ('feb-too-short', '2026-02-25T00:00:00'),  # Day 7 ends at the same cut.
        ('feb-too-short', '2026-02-26T00:00:00'),
    )
    complete_through = date(2026, 3, 3)

    # Compute the oracle from raw UTC datetime histories, before executing any SQL.
    history = defaultdict(list)
    for actor, timestamp in payments:
        instant = datetime.fromisoformat(timestamp).replace(tzinfo=timezone.utc)
        if instant.date() <= complete_through:
            history[actor].append(instant)
    eligible: dict[str, set[str]] = defaultdict(set)
    repeated: dict[str, set[str]] = defaultdict(set)
    for actor, instants in history.items():
        first, *later = sorted(instants)
        month = first.strftime('%Y-%m')
        eligible_actors = eligible[month]  # Retain months with no eligible customers.
        if (first + timedelta(days=days)).date() <= complete_through:
            eligible_actors.add(actor)
            if any(timedelta(0) < paid_at - first <= timedelta(days=days) for paid_at in later):
                repeated[month].add(actor)
    expected = tuple(
        (month, len(repeated[month]), len(actors), Fraction(len(repeated[month]), len(actors)) if actors else None)
        for month, actors in sorted(eligible.items())
    )
    # Anchor both independently counted cohorts, including the boundary actors.
    assert expected == anchored
    assert 'feb-early' in repeated['2026-02']
    assert ('jan-exact' in repeated['2026-01']) is (days == 30)
    assert ('feb-short' in eligible['2026-02']) is (days == 7)

    # Run the existing end-to-end SQL and summarizer on those same original payments.
    cfg = _load(_example())
    cfg['marts'][2]['within_days'] = [days]
    model = generate_repurchase(cfg, 'repurchase_30d', complete_through=complete_through)
    assert model.params == (_epoch('2026-03-04T00:00:00'), days)
    assert model.sql == generate_repurchase(
        _load(_example()), 'repurchase_30d', complete_through=complete_through).sql
    with _synthetic_recurrence_db((actor, 'order_paid', timestamp) for actor, timestamp in payments) as db:
        monthly = recurrence.run_local_monthly_repurchase(
            db, cfg, 'repurchase_30d', complete_through=complete_through)
    actual = tuple((month, ratio.numerator, ratio.denominator, ratio.value) for month, ratio in monthly)
    assert actual == expected
    assert all(type(value) is Fraction for _, _, _, value in actual)
    print(f'{days} days: independent expected={expected!r}; actual={actual!r}')


@pytest.mark.parametrize('setting', [{}, {'within_days': 7}, {'within_days': []},
                                     {'within_days': [7, 30]}, {'within_days': [True]},
                                     {'within_days': ['7']}, {'within_days': [7.0]},
                                     {'within_days': [0]}, {'within_days': [-1]},
                                     {'within_days': [1 << 63]}])
def test_local_repurchase_rejects_invalid_window_before_sql(recurrence_db, setting):
    cfg = _load(_example())
    del cfg['marts'][2]['within_days']
    cfg['marts'][2].update(setting)
    # The real caller-owned engine must see no statement for a rejected setting.
    statements = []
    recurrence_db.set_trace_callback(statements.append)
    with pytest.raises(ValueError, match='^(invalid_recurrence_configuration|invalid_repurchase_within_days)$'):
        recurrence.run_local_monthly_repurchase(
            recurrence_db, cfg, 'repurchase_30d', complete_through=date(2026, 2, 1))
    assert statements == []

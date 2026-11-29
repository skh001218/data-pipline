"""Verify repurchase refresh against independent full customer outcomes."""
from datetime import date, datetime, timezone
from fractions import Fraction

import pytest

from generalization.cli import _load
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.recurrence import generate_repurchase
from test_elp_source_validate import _example


_END = date(2026, 7, 31)


def _at(day):
    return int(datetime.fromisoformat(day + 'T00:00:00+00:00').timestamp())


def _history(*days):
    return tuple(_at(day) for day in days)


def _reference(histories):
    # Check each customer independently, including cross-month repeats and eligibility.
    end = _at('2026-08-01')
    outcomes = {}
    totals = {}
    for actor, history in histories.items():
        paid = sorted(set(at for at in history if at < end))
        if not paid:
            continue
        first = paid[0]
        month = datetime.fromtimestamp(first, timezone.utc).strftime('%Y-%m')
        deadline = first + 30 * 86400
        eligible = deadline < end
        repeated = any(first < at <= deadline for at in paid) if eligible else None
        outcomes[actor] = (month, eligible, repeated)
        numer, denom = totals.get(month, (0, 0))
        totals[month] = (numer + int(repeated is True), denom + int(eligible))
    return outcomes, tuple((month, AggregateRatio(n, d, Fraction(n, d) if d else None))
                           for month, (n, d) in sorted(totals.items()))


@pytest.fixture
def refresh_case():
    # The full post-change snapshot includes customers absent from the changed subset.
    before = {'edited': _history('2026-01-20', '2026-02-25'),
              'deleted_first': _history('2026-02-01', '2026-03-03'),
              'gone': _history('2026-04-01'),
              'steady_jan': _history('2026-01-31', '2026-02-01'),
              'steady_feb': _history('2026-02-28', '2026-03-04'),
              'steady_mar': _history('2026-03-01'),
              'unrelated': _history('2026-05-01'),
              'too_recent': _history('2026-07-31')}
    after = {**before, 'edited': _history('2026-02-20', '2026-02-25'),
             'deleted_first': _history('2026-03-03')}
    del after['gone']
    changed_before = {actor: before[actor] for actor in ('edited', 'deleted_first', 'gone')}
    changed_after = {actor: after.get(actor, ()) for actor in changed_before}
    return before, after, changed_before, changed_after


def test_refresh_matches_full_rebuild_and_keeps_unrelated_rows(refresh_case, monkeypatch):
    from generalization.source_v2 import local_repurchase_refresh as refresh

    before, after, changes_before, changes_after = refresh_case
    old_customers, prior = _reference(before)
    new_customers, full = _reference(after)
    official = refresh.run_local_monthly_repurchase
    runs = []
    observed_customers = []

    def observed_runner(connection, config, name, **kwargs):
        # Check actual customer outcomes on each private fixture against the Python oracle.
        runs.append(dict(connection.execute(
            'select actor_id, count(*) from temp.synthetic_recurrence_events group by actor_id'
        )))
        model = generate_repurchase(config, name, **kwargs)
        observed_customers.append({
            actor: (month, bool(eligible), None if repeat is None else bool(repeat))
            for actor, month, eligible, repeat, _ in connection.execute(model.sql, model.params)
        })
        return official(connection, config, name, **kwargs)

    monkeypatch.setattr(refresh, 'run_local_monthly_repurchase', observed_runner)
    receipt = refresh.refresh_synthetic_monthly_repurchase(
        _load(_example()), 'repurchase_30d', prior, changes_before, changes_after, after,
        complete_through=_END, full_history_confirmed=True,
    )
    assert receipt.status == 'matched_offline' and receipt.rows == full
    assert receipt.affected_months == ('2026-01', '2026-02', '2026-03', '2026-04')
    assert runs == [{actor: len(after[actor]) for actor in ('edited', 'deleted_first', 'steady_jan', 'steady_feb', 'steady_mar')},
                    {actor: len(history) for actor, history in after.items()}]
    assert observed_customers == [{actor: new_customers[actor] for actor in runs[0]}, new_customers]
    assert all(dict(receipt.rows)[m] is dict(prior)[m] for m in ('2026-05', '2026-07'))
    print(f'before={prior}; after={receipt.rows}; customers_before={old_customers}; customers_after={new_customers}')


def test_failed_refresh_returns_no_rows_and_keeps_prior(refresh_case, monkeypatch):
    from generalization.source_v2 import local_repurchase_refresh as refresh

    before, after, changes_before, changes_after = refresh_case
    _, prior = _reference(before)
    # Make an unrelated prior row stale to force a real full-snapshot mismatch.
    stale = tuple((m, AggregateRatio(1, 1, Fraction(1))) if m == '2026-05' else (m, ratio) for m, ratio in prior)
    official = refresh.run_local_monthly_repurchase
    runs = []

    def trace(*args, **kwargs):
        runs.append(1)
        return official(*args, **kwargs)

    monkeypatch.setattr(refresh, 'run_local_monthly_repurchase', trace)
    for candidate_prior, updated, confirmed, expected, calls in (
        (prior, after, False, 'repurchase_history_unconfirmed', 0),
        (prior, {**after, 'steady_feb': None}, True, 'repurchase_history_unconfirmed', 0),
        (prior, {**after, 'edited': ()}, True, 'repurchase_changed_history_mismatch', 0),
        (stale, after, True, 'full_recalculation_mismatch', 2),
    ):
        runs.clear()
        published = dict(candidate_prior)
        snapshot = tuple(published.items())
        failure = refresh.refresh_synthetic_monthly_repurchase(
            _load(_example()), 'repurchase_30d', candidate_prior, changes_before, changes_after, updated,
            complete_through=_END, full_history_confirmed=confirmed,
        )
        assert failure.reason == expected and failure.status != 'matched_offline'
        assert failure.rows == () and len(runs) == calls
        if failure.status == 'matched_offline':
            published = dict(failure.rows)
        assert tuple(published.items()) == snapshot
        assert all(published[month] is row for month, row in snapshot)
        print(f'{expected}: runs={len(runs)}, rows={failure.rows}, retained={len(published)}')

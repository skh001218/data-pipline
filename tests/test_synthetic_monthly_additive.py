"""Compare verified rollups against counts and sums computed from raw UTC events."""
from collections import Counter
from dataclasses import replace
from datetime import date

import pytest

from generalization.cli import _load
from generalization.source_v2 import daily_aggregate_candidate
from generalization.source_v2.monthly_additive import (
    summarize_synthetic_monthly_additive,
    summarize_synthetic_monthly_additive_with_coverage,
)
from test_elp_mart_plan_daily_generation import SYNTHETIC


_EVENTS = (
    ('a', '2026-01-31T23:59:58Z', 125),
    ('b', '2026-01-31T23:59:59Z', -25),
    ('c', '2026-02-01T00:00:00Z', 10),
    ('d', '2026-02-03T00:00:00Z', -10),
)


def test_verified_daily_rollup_matches_independent_raw_months():
    # Direct monthly counts and sums; no daily SQL output is used for the oracle.
    counts, amounts = Counter(), Counter()
    for _, timestamp, amount in _EVENTS:
        counts[timestamp[:7]] += 1
        amounts[timestamp[:7]] += amount
    expected = [(month, counts[month], amounts[month]) for month in sorted(counts)]
    result = summarize_synthetic_monthly_additive(_load(SYNTHETIC), 'daily_event_totals', _EVENTS)
    actual = [(row.month.isoformat()[:7], row.event_count, row.amount_minor_sum) for row in result]
    assert actual == expected == [('2026-01', 2, 100), ('2026-02', 2, 0)]
    assert all(not row.publication_allowed for row in result)
    print(f'raw monthly expected={expected}; verified rollup={actual}')


def test_monthly_rollup_rejects_unchecked_daily_rows():
    # Plausible day buckets cannot be passed in place of the original events.
    unchecked = (('2026-01-31', 2, 100), ('2026-02-01', 1, 10), ('2026-02-03', 1, -10))
    with pytest.raises(ValueError, match='^invalid_synthetic_event$') as error:
        summarize_synthetic_monthly_additive(_load(SYNTHETIC), 'daily_event_totals', unchecked)  # type: ignore[arg-type]
    print(f'unchecked daily rows: {error.value}; no monthly result')


def test_monthly_rollup_rejects_daily_oracle_mismatch(monkeypatch):
    original = daily_aggregate_candidate.generate_daily_aggregate

    def wrong_amount(config, name):
        # Change only a fixture result's amount, preserving schema, count and day keys.
        model = original(config, name)
        return replace(model, sql=model.sql.replace('sum("amount_minor")', 'sum("amount_minor") + 1'))

    monkeypatch.setattr(daily_aggregate_candidate, 'generate_daily_aggregate', wrong_amount)
    with pytest.raises(ValueError, match='^independent_aggregate_mismatch$') as error:
        summarize_synthetic_monthly_additive(_load(SYNTHETIC), 'daily_event_totals', _EVENTS)
    print(f'daily oracle mismatch: {error.value}; no monthly result')
    with pytest.raises(ValueError, match='^independent_aggregate_mismatch$') as coverage_error:
        summarize_synthetic_monthly_additive_with_coverage(
            _load(SYNTHETIC), 'daily_event_totals', _EVENTS,
            observed_from=date(2026, 1, 1), observed_until=date(2026, 3, 1),
        )
    print(f'coverage daily oracle mismatch: {coverage_error.value}; no monthly result')


def test_attested_coverage_changes_only_flags_for_the_same_events():
    config = _load(SYNTHETIC)
    legacy = summarize_synthetic_monthly_additive(config, 'daily_event_totals', _EVENTS)
    # Exact calendar endpoints cover both months, even though most dates have no events.
    full = summarize_synthetic_monthly_additive_with_coverage(
        config, 'daily_event_totals', _EVENTS, observed_from=date(2026, 1, 1), observed_until=date(2026, 3, 1),
    )
    partial = summarize_synthetic_monthly_additive_with_coverage(
        config, 'daily_event_totals', _EVENTS, observed_from=date(2026, 1, 31), observed_until=date(2026, 2, 4),
    )
    expected = [(row.month, row.event_count, row.amount_minor_sum) for row in legacy]
    for label, result, flags in [('full', full, [False, False]), ('partial', partial, [True, True])]:
        actual = [(row.month, row.event_count, row.amount_minor_sum) for row in result]
        assert actual == expected and [row.partial_period for row in result] == flags
        assert all(not row.publication_allowed for row in result)
        print(f'{label}: totals={[(m.isoformat(), n, a) for m, n, a in actual]}; partial_period={flags}')


@pytest.mark.parametrize(('start', 'end'), [
    (date(2026, 1, 1), date(2026, 2, 3)),
    (date(2026, 2, 1), date(2026, 3, 1)),
])
def test_out_of_range_events_are_rejected_not_clipped(start, end):
    # Feb 3 midnight equals the exclusive upper bound in the first case.
    with pytest.raises(ValueError, match='^daily_row_outside_observation$') as error:
        summarize_synthetic_monthly_additive_with_coverage(
            _load(SYNTHETIC), 'daily_event_totals', _EVENTS, observed_from=start, observed_until=end,
        )
    print(f'[{start}, {end}): {error.value}; no monthly result')

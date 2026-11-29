"""Prove monthly raw deduplication is not the sum of daily distinct counts."""
from collections import Counter
from datetime import date

import pytest

from generalization.source_v2 import monthly_distinct
from generalization.source_v2.grain_decision import decide_grain
from generalization.source_v2.monthly_distinct import count_synthetic_monthly_distinct


def test_monthly_distinct_recalculates_from_raw_rows():
    jan1, jan2, feb1 = date(2026, 1, 1), date(2026, 1, 2), date(2026, 2, 1)
    # A appears twice in January across two dates, and must count anew in February.
    rows = ((feb1, 'a'), (jan2, 'a'), (jan1, 'a'), (jan2, 'b'))
    refused = decide_grain(kind='count_distinct', source='lower_aggregate', fine_grain='day',
                           target_grain='month', aligned=True, coarsening=True)
    assert (refused.status, refused.reason) == ('refused', 'original_rows_required')
    daily_sum = sum(len({key for day, key in rows if day == wanted}) for wanted in (jan1, jan2))
    actual = count_synthetic_monthly_distinct(rows)
    assert actual == ((jan1, 2), (feb1, 1)) and daily_sum == 3 and actual[0][1] != daily_sum
    print(f'daily distinct coarsening: {refused.status}/{refused.reason}; January daily sum={daily_sum}')
    print(f'raw monthly distinct={[(month.isoformat(), count) for month, count in actual]}')
    # A daily scalar count cannot masquerade as an original distinct key.
    with pytest.raises(ValueError, match='^synthetic_distinct_key_required$') as error:
        count_synthetic_monthly_distinct(((jan1, 1), (jan2, 2)))  # type: ignore[arg-type]
    print(f'daily counts passed as rows: {error.value}; no monthly result')
    # An unbound key is outside this fixture contract, not an implicit ignore/group rule.
    with pytest.raises(ValueError, match='^synthetic_distinct_key_required$'):
        count_synthetic_monthly_distinct(rows + ((jan2, ''),))


def test_monthly_distinct_rejects_a_local_excess_even_if_global_total_fits(monkeypatch):
    jan, feb = date(2026, 1, 1), date(2026, 2, 1)
    rows = ((jan, 'a'), (date(2026, 1, 2), 'a'), (date(2026, 1, 3), 'b'), (feb, 'a'))
    range_args = {'observed_from': jan, 'observed_until': date(2026, 3, 1)}
    normal = count_synthetic_monthly_distinct(rows)
    covered = monthly_distinct.count_synthetic_monthly_distinct_with_coverage(rows, **range_args)
    assert normal == ((jan, 2), (feb, 1))
    assert [(row.month, row.distinct_count, row.partial_period) for row in covered] == [
        (jan, 2, False), (feb, 1, False),
    ]
    raw_counts = Counter(day.replace(day=1) for day, _ in rows)
    print(f'normal: raw rows={list(raw_counts.values())}; distinct={[count for _, count in normal]}')

    # Mutate only February's computed count, before either public function returns it.
    mutated = (normal[0], (feb, raw_counts[feb] + 1))
    assert mutated[1][1] > raw_counts[feb] and sum(count for _, count in mutated) <= len(rows)
    monkeypatch.setattr(monthly_distinct, '_monthly_counts', lambda _keys: mutated)
    print(f'mutated: distinct={[count for _, count in mutated]}; '
          f'total distinct={sum(count for _, count in mutated)}, total raw={len(rows)}')
    with pytest.raises(ValueError, match='^monthly_distinct_exceeds_raw_count$') as plain_error:
        count_synthetic_monthly_distinct(rows)
    with pytest.raises(ValueError, match='^monthly_distinct_exceeds_raw_count$') as coverage_error:
        monthly_distinct.count_synthetic_monthly_distinct_with_coverage(rows, **range_args)
    print(f'plain={plain_error.value}; coverage={coverage_error.value}; no monthly result')


def test_monthly_distinct_rejects_duplicate_month_within_raw_count_limits(monkeypatch):
    jan, feb = date(2026, 1, 1), date(2026, 2, 1)
    jan30, jan31 = date(2026, 1, 30), date(2026, 1, 31)
    rows = ((jan30, 'a'), (jan31, 'a'), (jan31, 'b'), (feb, 'a'))
    bounds = {'observed_from': jan30, 'observed_until': date(2026, 2, 2)}
    plain = count_synthetic_monthly_distinct(rows)
    covered = monthly_distinct.count_synthetic_monthly_distinct_with_coverage(rows, **bounds)
    assert plain == ((jan, 2), (feb, 1))
    coverage = [(row.month.isoformat(), row.distinct_count, row.partial_period) for row in covered]
    assert coverage == [('2026-01-01', 2, True), ('2026-02-01', 1, True)]
    print(f'normal plain={[(m.isoformat(), n) for m, n in plain]}; coverage={coverage}')

    # Insert one duplicate month without changing either existing row or exceeding any bound.
    mutated = (plain[0], (jan, 1), plain[1])
    raw_counts = Counter(day.replace(day=1) for day, _ in rows)
    assert all(0 < count <= raw_counts[month] for month, count in mutated)
    assert sum(count for _, count in mutated) == len(rows)
    monkeypatch.setattr(monthly_distinct, '_monthly_counts', lambda _keys: mutated)
    print(f'duplicate UTC month: {[(m.isoformat(), n) for m, n in mutated]}; '
          f'raw={[(m.isoformat(), n) for m, n in raw_counts.items()]}')
    with pytest.raises(ValueError, match='^duplicate_grain_key$') as plain_error:
        count_synthetic_monthly_distinct(rows)
    with pytest.raises(ValueError, match='^duplicate_grain_key$') as coverage_error:
        monthly_distinct.count_synthetic_monthly_distinct_with_coverage(rows, **bounds)
    print(f'plain={plain_error.value}; coverage={coverage_error.value}; no monthly result')

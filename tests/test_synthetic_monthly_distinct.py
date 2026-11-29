"""Prove monthly raw deduplication is not the sum of daily distinct counts."""
from datetime import date

import pytest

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

"""Return monthly distinct counts directly from synthetic UTC-dated rows."""
from datetime import date

from .grain_decision import decide_grain


def count_synthetic_monthly_distinct(
    rows: tuple[tuple[date, str], ...],
) -> tuple[tuple[date, int], ...]:
    """Group explicitly supplied UTC dates and nonempty synthetic keys by calendar month."""
    decision = decide_grain(kind='count_distinct', source='raw', target_grain='month')
    if (decision.status, decision.action) != ('allowed', 'recalculate_raw'):
        raise ValueError('monthly_distinct_raw_recalculation_refused')

    # Deduplicate within the target month, not separately by day. Never emit raw keys.
    keys_by_month: dict[date, set[str]] = {}
    for utc_day, key in rows:
        if type(utc_day) is not date:
            raise ValueError('synthetic_utc_day_required')
        if type(key) is not str or not key:
            raise ValueError('synthetic_distinct_key_required')
        keys_by_month.setdefault(utc_day.replace(day=1), set()).add(key)
    return tuple((month, len(keys)) for month, keys in sorted(keys_by_month.items()))

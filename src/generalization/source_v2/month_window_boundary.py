"""UTC calendar month key for synthetic raw rows."""
from datetime import date


def utc_month_start(utc_day: date) -> date:
    """Return the month key for a caller-supplied UTC calendar day, not an instant."""
    if type(utc_day) is not date:
        raise ValueError('synthetic_utc_day_required')
    return utc_day.replace(day=1)

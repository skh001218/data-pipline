"""Check one corrected UTC event and the confirmed monthly dependency only."""
from datetime import date, datetime

import pytest

from generalization.source_v2.refresh_impact import Period, plan_synthetic_timestamp_correction


def test_timestamp_correction_marks_old_new_periods_without_filling_aggregate_gap():
    old = datetime.fromisoformat("2024-01-31T23:59:59Z")
    new = datetime.fromisoformat("2024-03-01T00:00:00Z")

    def d(value):
        return date.fromisoformat("2024-" + value)

    def period(start, end):
        return Period(d(start), d(end))

    result = plan_synthetic_timestamp_correction(old, new, window_dependency="previous_month")
    assert (result.before_day, result.after_day) == (d("01-31"), d("03-01"))
    assert result.day_partitions == ("event_date=2024-01-31", "event_date=2024-03-01")
    assert result.day_aggregate == (period("01-31", "02-01"), period("03-01", "03-02"))
    assert result.month_aggregate == (period("01-01", "02-01"), period("03-01", "04-01"))
    # February and April are dependencies only, not inferred aggregate changes.
    assert result.month_window == (period("01-01", "02-01"), period("02-01", "03-01"),
                                   period("03-01", "04-01"), period("04-01", "05-01"))
    assert result.window_hold_reason is None and result.execution_ready is False
    held = plan_synthetic_timestamp_correction(old, new, window_dependency=None)
    assert held.month_aggregate == result.month_aggregate
    assert held.month_window is None and held.window_hold_reason == "window_dependency_unconfirmed"
    with pytest.raises(ValueError, match="^utc_before_and_after_required$"):
        plan_synthetic_timestamp_correction(old.replace(tzinfo=None), new, window_dependency="previous_month")

"""Check independent raw distinct counts and ratio scope for affected UTC months."""
from datetime import date
from fractions import Fraction

import pytest

from generalization.source_v2 import local_daily_ratio, local_monthly_distinct_ratio as local
from test_synthetic_planned_monthly_ratio import _FEB, _JAN, _MAR, _plan


def _rows(*rows):
    return tuple((date.fromisoformat(day), key) for day, key in rows)


def test_counts_each_whole_affected_month_independently(monkeypatch):
    # Non-change days must count; repeated keys on different days/months exercise both grains.
    numerators = {
        _JAN: _rows(("2026-01-05", "a"), ("2026-01-12", "a"), ("2026-01-31", "b")),
        _FEB: _rows(("2026-02-01", "a"), ("2026-02-20", "a")),
        _MAR: _rows(("2026-03-01", "excluded")),
    }
    denominators = {
        _JAN: _rows(("2026-01-04", "a"), ("2026-01-25", "a"), ("2026-01-29", "b"), ("2026-01-31", "c")),
        _FEB: _rows(("2026-02-01", "a"), ("2026-02-02", "a"), ("2026-02-20", "d")),
        _MAR: _rows(("2026-03-01", "excluded")),
    }
    count = local.count_synthetic_monthly_distinct
    calls = []

    def checked(rows):
        result = count(rows)
        calls.append((rows, result))
        return result

    monkeypatch.setattr(local, "count_synthetic_monthly_distinct", checked)
    plan = _plan()
    assert plan.month_window is not None and tuple(p.start for p in plan.month_window) == (_JAN, _FEB, _MAR)
    result = local.refresh_synthetic_monthly_distinct_ratio(plan, numerators, denominators, proportion=True)
    assert result is not None
    assert tuple((r.month_utc, r.numerator, r.denominator, r.value) for r in result) == (
        (_JAN, 2, 3, Fraction(2, 3)), (_FEB, 1, 2, Fraction(1, 2)),
    )
    assert calls == [(numerators[_JAN], ((_JAN, 2),)), (denominators[_JAN], ((_JAN, 3),)),
                     (numerators[_FEB], ((_FEB, 1),)), (denominators[_FEB], ((_FEB, 2),))]
    print(f"whole-month input rows and counts={[(len(rows), out) for rows, out in calls]}; ratios={result}")


def test_missing_month_is_distinct_from_explicit_empty_and_failed_plan(monkeypatch):
    divide = local_daily_ratio.divide_aggregates
    calls = []

    def checked(numerator, denominator, *, proportion):
        calls.append((numerator, denominator))
        return divide(numerator, denominator, proportion=proportion)

    monkeypatch.setattr(local_daily_ratio, "divide_aggregates", checked)
    numerator = {_JAN: _rows(("2026-01-31", "a")), _FEB: _rows(("2026-02-01", "a"))}
    rows = local.refresh_synthetic_monthly_distinct_ratio(_plan(), numerator, {_JAN: ()}, proportion=True)
    assert rows is not None
    assert tuple((r.status, r.numerator, r.denominator, r.value) for r in rows) == (
        ("zero_denominator", 1, 0, None), ("missing_aggregates", 1, None, None),
    )
    assert calls == [(1, 0)]
    print(f"explicit empty versus missing={rows}; division calls={calls}")

    def forbidden(*args, **kwargs):
        pytest.fail("failed plan reached distinct calculation")

    monkeypatch.setattr(local, "count_synthetic_monthly_distinct", forbidden)
    failed = _plan(missing_time=True)
    assert failed.reasons == ("missing_event_timestamp",)
    assert local.refresh_synthetic_monthly_distinct_ratio(failed, numerator, {_JAN: ()}, proportion=True) is None
    assert calls == [(1, 0)]
    print("failed plan: distinct calls=0; ratio calls=0")


def test_misbucketed_source_is_rejected_not_clipped():
    # A wrong-month row makes a purported full-month input invalid.
    with pytest.raises(ValueError, match="^raw_row_outside_ratio_month$"):
        local.refresh_synthetic_monthly_distinct_ratio(
            _plan(), {_JAN: _rows(("2026-02-01", "a"))}, {_JAN: ()}, proportion=True,
        )

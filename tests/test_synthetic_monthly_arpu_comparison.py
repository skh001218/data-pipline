"""Compare actual local ARPU against an independent rebuild and explicit scopes."""
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction

import pytest

from generalization.source_v2.event_refresh_periods import DirectEventChange
from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.local_monthly_arpu_comparison import compare_synthetic_monthly_arpu
from generalization.source_v2.local_monthly_distinct_ratio import refresh_synthetic_monthly_arpu
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_synthetic_sequential_monthly_arpu import _plan


_JAN, _FEB, _MAR, _APR = (date(2026, m, 1) for m in range(1, 5))
_SCOPE = UTCObservationRange(_JAN, _FEB)


def test_matches_independent_full_rebuild_by_utc_month():
    changed = _plan(DirectEventChange("moved", "modified", datetime.fromisoformat("2026-01-31T23:59:59Z"),
                                      datetime.fromisoformat("2026-02-01T00:00:00Z")))
    revenues = {_JAN: ((date(2026, 1, 4), Decimal("0.25")), (date(2026, 1, 31), Decimal("1.00"))),
                _FEB: ((_FEB, Decimal("4.10")), (date(2026, 2, 20), Decimal("0.05")))}
    users = {_JAN: ((date(2026, 1, 4), "a"), (date(2026, 1, 31), "a")),
             _FEB: ((_FEB, "a"), (date(2026, 2, 20), "b"), (date(2026, 2, 21), "b"))}
    rows = refresh_synthetic_monthly_arpu(changed, revenues, users)
    assert rows is not None
    # Rebuild using direct Decimal addition on this small fixture and a distinct key set.
    full = {}
    for month in revenues:
        total = sum((amount for _, amount in revenues[month]), Decimal(0))
        count = len({key for _, key in users[month]})
        full[month] = SyntheticMonthlyRatio(month, "computed", total, count, Fraction(total) / count)
    scopes = {_JAN: _SCOPE, _FEB: UTCObservationRange(_FEB, _MAR)}
    actual = {row.month_utc: row for row in rows}
    reports = compare_synthetic_monthly_arpu((_JAN, _FEB), actual, full, scopes, scopes)
    assert [(r.month_utc, r.status, r.revenue, r.users, r.ratio, r.scope) for r in reports] == [
        (m, "matched_offline", "matched", "matched", "matched", "matched") for m in (_JAN, _FEB)
    ]
    print(f"incremental={rows}; independent full={full}; reports={reports}")


@pytest.mark.parametrize(("field", "changed", "mismatch"), [
    ("numerator", Decimal("2.50"), "revenue"), ("denominator", 2, "users"),
    ("value", Fraction(1, 3), "ratio"),
])
def test_exact_numeric_mismatch_is_reported_per_field(field, changed, mismatch):
    row = SyntheticMonthlyRatio(_JAN, "computed", Decimal("1.25"), 1, Fraction(5, 4))
    report, = compare_synthetic_monthly_arpu((_JAN,), {_JAN: row}, {_JAN: replace(row, **{field: changed})},
                         {_JAN: _SCOPE}, {_JAN: _SCOPE})
    assert report.status == "mismatch_offline"
    assert {name for name in ("revenue", "users", "ratio", "scope") if getattr(report, name) == "mismatch"} == {mismatch}
    print(f"{field} changed: {report}")


def test_explicit_scope_mismatch_is_separate_from_missing_evidence():
    # Zero users are observed; None is the defined zero-denominator ratio, not missing evidence.
    jan, feb, mar = (SyntheticMonthlyRatio(m, "zero_denominator", Decimal(0), 0, None)
                     for m in (_JAN, _FEB, _MAR))
    reports = compare_synthetic_monthly_arpu((_JAN, _FEB, _MAR, _APR), {_JAN: jan, _FEB: feb, _MAR: mar}, {_JAN: jan, _MAR: mar},
                         {_JAN: _SCOPE, _FEB: UTCObservationRange(_FEB, _MAR)},
                         {_JAN: UTCObservationRange(date(2026, 1, 2), _FEB)})
    assert [(r.status, r.revenue, r.users, r.ratio, r.scope) for r in reports] == [
        ("mismatch_offline", "matched", "matched", "matched", "mismatch"),
        ("comparison_unavailable", "missing_full", "missing_full", "missing_full", "missing_full"),
        ("comparison_unavailable", "matched", "matched", "matched", "missing_both"),
        ("comparison_unavailable", "missing_both", "missing_both", "missing_both", "missing_both"),
    ]
    print(f"scope mismatch and unavailable={reports}")
    # Missingness identifies the absent side even for otherwise equal observed values.
    reverse, = compare_synthetic_monthly_arpu((_FEB,), {}, {_FEB: feb}, {},
                                              {_FEB: UTCObservationRange(_FEB, _MAR)})
    assert (reverse.status, reverse.revenue, reverse.users, reverse.ratio, reverse.scope) == (
        "comparison_unavailable", "missing_incremental", "missing_incremental", "missing_incremental",
        "missing_incremental",
    )

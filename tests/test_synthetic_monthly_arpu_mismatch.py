"""Verify local ARPU mismatch summaries independently of replacement approval."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
from fractions import Fraction

from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.local_monthly_arpu_mismatch import report_synthetic_monthly_arpu_mismatches
from generalization.source_v2.local_monthly_arpu_replacement import select_synthetic_monthly_arpu_replacements
from generalization.source_v2.month_window_boundary import UTCObservationRange


def test_report_only_complete_same_scope_numeric_mismatches_without_replacement_proof():
    jan, feb, mar, apr, may, jun, jul = months = tuple(date(2026, m, 1) for m in range(1, 8))
    scopes = {m: UTCObservationRange(m, date(2026, m.month + 1, 1)) for m in months}
    previous = {m: SyntheticMonthlyRatio(m, "computed", Decimal("1.25"), 1, Fraction(5, 4)) for m in months[:-1]}
    full = {m: SyntheticMonthlyRatio(m, "computed", Decimal("4.15"), 2, Fraction(83, 40)) for m in months[:-1]}
    # February changes both operands but preserves the ratio; May is an exact match.
    full[feb] = replace(previous[feb], numerator=Decimal("2.50"), denominator=2)
    full[may] = previous[may]
    # March and April have known numeric differences, but no comparable range.
    full_scopes = {**scopes, mar: UTCObservationRange(date(2026, 3, 2), apr)}
    del full_scopes[apr]
    # June differs on revenue even though the full user count and ratio are missing.
    full[jun] = replace(full[jun], status="missing_aggregates", denominator=None, value=None)
    del full_scopes[jul]
    del scopes[jul]
    before = tuple(previous.items())

    candidates = select_synthetic_monthly_arpu_replacements(months, previous, full, scopes, full_scopes, {})
    result = report_synthetic_monthly_arpu_mismatches(
        tuple(reversed(months)) + (jan,), previous, full, scopes, full_scopes,
    )
    assert candidates == ()
    assert result == ((jan, ("revenue", "users", "ratio")), (feb, ("revenue", "users")))
    assert tuple(previous.items()) == before and all(previous[month] is row for month, row in before)
    print(f"replacement candidates={candidates}; mismatches={result}; retained rows={len(before)}")
    print("unreported UTC months=2026-03 (range differs), 2026-04 (scope missing), 2026-05 (matched), "
          "2026-06 (operands missing), 2026-07 (both absent)")

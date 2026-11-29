"""Exercise lock-protected local ARPU and an independent full-month comparison."""
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal, Inexact, Rounded, localcontext
from fractions import Fraction

from generalization.source_v2.event_refresh_periods import DirectEventChange
from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.local_monthly_arpu_comparison import compare_synthetic_monthly_arpu
from generalization.source_v2.local_monthly_distinct_ratio import refresh_synthetic_monthly_arpu_once
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_synthetic_sequential_monthly_arpu import _plan


_JAN, _FEB, _MAR = (date(2026, month, 1) for month in (1, 2, 3))


def _rebuild(revenues, users):
    """Use exact rational addition and key sets, independent of the refresh helpers."""
    full = {}
    for month, rows in revenues.items():
        total = sum((Fraction(amount) for _, amount in rows), Fraction())
        count = len({key for _, key in users[month]})
        # Convert this finite fixture sum to Decimal without accepting any rounding.
        with localcontext() as exact:
            exact.prec = 28
            exact.traps[Inexact] = exact.traps[Rounded] = True
            revenue = Decimal(total.numerator) / Decimal(total.denominator)
        full[month] = SyntheticMonthlyRatio(month, "computed", revenue, count, total / count)
    return full


def test_locked_monthly_arpu_matches_exact_rebuild_and_rejections_preserve_prior_rows(tmp_path):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    plan = _plan(DirectEventChange(
        "moved", "modified", datetime(2026, 1, 31, 23, 59, 59, tzinfo=timezone.utc),
        datetime(2026, 2, 1, tzinfo=timezone.utc),
    ))
    months = (_JAN, _FEB)
    scopes = {_JAN: UTCObservationRange(_JAN, _FEB), _FEB: UTCObservationRange(_FEB, _MAR)}
    jan4, jan25, feb20 = date(2026, 1, 4), date(2026, 1, 25), date(2026, 2, 20)
    initial_revenue = {
        _JAN: ((jan4, Decimal("4.100")), (jan25, Decimal("-0.005"))),
        _FEB: ((_FEB, Decimal("1.125")), (feb20, Decimal("3.02"))),
    }
    users = {_JAN: ((jan4, "a"), (jan25, "a")), _FEB: ((_FEB, "a"), (feb20, "b"), (feb20, "a"))}

    def locked_refresh(revenues):
        # Exercise the real lock and exact aggregation even under a hostile Decimal context.
        with localcontext() as context:
            context.prec = 2
            context.traps[Inexact] = context.traps[Rounded] = True
            status, rows = refresh_synthetic_monthly_arpu_once(
                plan, revenues, users, scratch=scratch, mart_id="monthly_arpu",
            )
        assert status == "ran_offline" and rows is not None
        assert tuple(row.month_utc for row in rows) == months
        return {row.month_utc: row for row in rows}

    accepted = locked_refresh(initial_revenue)
    full = _rebuild(initial_revenue, users)
    matched = compare_synthetic_monthly_arpu(months, accepted, full, scopes, scopes)
    assert [(r.status, r.revenue, r.users, r.ratio, r.scope) for r in matched] == [
        ("matched_offline", "matched", "matched", "matched", "matched"),
    ] * 2
    prior = tuple(accepted.items())
    print(f"locked=ran_offline; refresh={prior}; independent full={full}; comparison={matched}")

    # The next real call returns a changed row; inject faults only at the comparison boundary.
    next_revenue = {**initial_revenue, _FEB: (*initial_revenue[_FEB], (feb20, Decimal("1.00")))}
    refreshed = locked_refresh(next_revenue)
    assert refreshed[_FEB].numerator == Decimal("5.145") and refreshed[_FEB] != accepted[_FEB]
    next_full = _rebuild(next_revenue, users)
    erroneous = replace(next_full[_FEB], numerator=Decimal("6.145"), value=Fraction(1229, 400))
    for reference, reference_scopes, expected in (
        ({**next_full, _FEB: erroneous}, scopes, ("mismatch_offline", "mismatch", "matched", "mismatch", "matched")),
        (next_full, {_JAN: scopes[_JAN]}, ("comparison_unavailable", "matched", "matched", "matched", "missing_full")),
    ):
        reports = compare_synthetic_monthly_arpu(months, refreshed, reference, scopes, reference_scopes)
        jan, feb = reports
        assert jan.status == "matched_offline"
        assert (feb.status, feb.revenue, feb.users, feb.ratio, feb.scope) == expected
        # Only wholly matched results qualify for acceptance by this synthetic caller.
        if all(report.status == "matched_offline" for report in reports):
            accepted.update(refreshed)
        assert tuple(accepted.items()) == prior
        assert all(accepted[month] is row for month, row in prior)
        print(f"incoming={refreshed[_FEB]}; rejected={feb}; retained={tuple(accepted.items())}; same objects=True")

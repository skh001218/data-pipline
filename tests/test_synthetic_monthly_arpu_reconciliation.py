"""Verify both ARPU outputs reuse exactly one comparison and input snapshot."""
from datetime import date
from decimal import Decimal
from fractions import Fraction

from generalization.source_v2 import local_monthly_arpu_reconciliation as api
from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.local_monthly_arpu_replacement import VerifiedMonthlyARPURecalculation
from generalization.source_v2.month_window_boundary import UTCObservationRange


class _ReadOnce(dict):
    """Fail if a second lookup could replace a value that was already compared."""

    def __init__(self, data):
        super().__init__(data)
        self.reads = []

    def get(self, key, default=None):
        assert key not in self.reads
        self.reads.append(key)
        return super().get(key, default)


def test_reconciliation_reports_both_months_but_selects_only_verified_full_row(monkeypatch):
    jan, feb, mar = (date(2026, month, 1) for month in (1, 2, 3))
    previous = {m: SyntheticMonthlyRatio(m, "computed", Decimal("1.25"), 1, Fraction(5, 4)) for m in (jan, feb)}
    full = {jan: SyntheticMonthlyRatio(jan, "computed", Decimal("4.15"), 2, Fraction(83, 40)),
            feb: SyntheticMonthlyRatio(feb, "computed", Decimal("2.50"), 2, Fraction(5, 4))}
    scopes = {jan: UTCObservationRange(jan, feb), feb: UTCObservationRange(feb, mar)}
    prior = tuple(previous.items())
    inputs = tuple(_ReadOnce(data) for data in (previous, full, scopes, scopes))
    calls = []
    compare = api.compare_synthetic_monthly_arpu

    # Count real comparisons without substituting their decisions.
    def count_compare(*args):
        calls.append(args[0])
        return compare(*args)

    monkeypatch.setattr(api, "compare_synthetic_monthly_arpu", count_compare)
    result = api.reconcile_synthetic_monthly_arpu(
        (feb, jan, feb), *inputs, verified_full={jan: VerifiedMonthlyARPURecalculation(full[jan], scopes[jan])},
    )
    assert calls == [(jan, feb)]
    assert all(mapping.reads == [jan, feb] for mapping in inputs)
    assert result.mismatches == ((jan, ("revenue", "users", "ratio")), (feb, ("revenue", "users")))
    assert len(result.candidates) == 1 and result.candidates[0] is full[jan]
    assert tuple(inputs[0].items()) == prior
    assert all(inputs[0][month] is row for month, row in prior)
    print(f"compare calls={len(calls)}; reads={[mapping.reads for mapping in inputs]}; "
          f"mismatches={result.mismatches}; candidates={result.candidates}; retained={prior}")

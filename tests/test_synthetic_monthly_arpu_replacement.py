"""Verify local replacement selection without applying it to caller-owned results."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
from fractions import Fraction
from importlib import import_module

from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.month_window_boundary import UTCObservationRange


def test_only_complete_same_scope_mismatch_with_bound_full_verification_is_selected():
    api = import_module("generalization.source_v2.local_monthly_arpu_replacement")
    months = tuple(date(2026, m, 1) for m in range(1, 10))
    scopes = {month: UTCObservationRange(month, date(2026, month.month + 1, 1)) for month in months}
    actual = {month: SyntheticMonthlyRatio(month, "computed", Decimal("1.25"), 1, Fraction(5, 4))
              for month in months}
    full = {month: SyntheticMonthlyRatio(month, "computed", Decimal("4.15"), 2, Fraction(83, 40))
            for month in months}
    selected, wrong_scope, missing_data, unverified, equal, wrong_proof_scope, stale_row, wrong_month, unknown_scope = months
    full[equal] = actual[equal]
    # Missing users/ratio coexist with a known revenue difference: a mismatch alone cannot qualify.
    actual[missing_data] = replace(actual[missing_data], denominator=None, value=None, status="missing_aggregates")
    full_scopes = dict(scopes)
    full_scopes[wrong_scope] = UTCObservationRange(date(2026, 2, 2), scopes[wrong_scope].end)
    del full_scopes[unknown_scope]

    # Attest only explicit row/range pairs, including deliberately stale or differently bound proofs.
    verified = {month: api.VerifiedMonthlyARPURecalculation(full[month], scope)
                for month, scope in full_scopes.items() if month != unverified}
    verified[wrong_proof_scope] = api.VerifiedMonthlyARPURecalculation(
        full[wrong_proof_scope], UTCObservationRange(date(2026, 6, 2), scopes[wrong_proof_scope].end),
    )
    verified[stale_row] = api.VerifiedMonthlyARPURecalculation(replace(full[stale_row]), scopes[stale_row])
    verified[wrong_month] = verified[selected]
    verified[unknown_scope] = api.VerifiedMonthlyARPURecalculation(full[unknown_scope], scopes[unknown_scope])

    before = tuple(actual.items())
    candidates = api.select_synthetic_monthly_arpu_replacements(months, actual, full, scopes, full_scopes, verified)
    assert len(candidates) == 1 and candidates[0] is full[selected]
    assert tuple(actual.items()) == before
    assert all(actual[month] is row for month, row in before)
    assert actual[selected].value == Fraction(5, 4)
    print(f"selected={candidates}; retained_at_selected={actual[selected]}; caller_rows_unchanged={len(before)}")
    print(f"held months={tuple(month.isoformat() for month in months[1:])}")

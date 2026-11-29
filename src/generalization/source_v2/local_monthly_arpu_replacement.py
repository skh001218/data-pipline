"""Select local monthly ARPU replacement candidates without mutating either result."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date

from .local_daily_ratio import SyntheticMonthlyRatio
from .local_monthly_arpu_comparison import compare_synthetic_monthly_arpu
from .month_window_boundary import UTCObservationRange, utc_month_start


_Rows = Mapping[date, SyntheticMonthlyRatio | None]
_Scopes = Mapping[date, UTCObservationRange | None]


@dataclass(frozen=True)
class VerifiedMonthlyARPURecalculation:
    """Caller attestation of an independently verified, specific local row and UTC scope."""

    row: SyntheticMonthlyRatio
    scope: UTCObservationRange


def select_synthetic_monthly_arpu_replacements(
    months_utc: tuple[date, ...],
    incremental: _Rows,
    full: _Rows,
    incremental_scopes: _Scopes,
    full_scopes: _Scopes,
    verified_full: Mapping[date, VerifiedMonthlyARPURecalculation],
) -> tuple[SyntheticMonthlyRatio, ...]:
    """Return only eligible full rows; do not replace caller state or persist anything."""
    for month in months_utc:
        if utc_month_start(month) != month:
            raise ValueError("invalid_arpu_month_key")

    # Compare and select from the same full rows and scopes, even for dynamic mappings.
    months = tuple(sorted(set(months_utc)))
    full_rows = {month: full.get(month) for month in months}
    scopes = {month: full_scopes.get(month) for month in months}
    reports = compare_synthetic_monthly_arpu(months, incremental, full_rows, incremental_scopes, scopes)

    candidates: list[SyntheticMonthlyRatio] = []
    for report in reports:
        metrics = report.revenue, report.users, report.ratio
        if report.scope != "matched" or "mismatch" not in metrics:
            continue
        if any(result not in ("matched", "mismatch") for result in metrics):
            continue

        # A verdict supplies no verification. Bind the separate proof to this
        # exact immutable full row (including its validated month) and its scope.
        month = report.month_utc
        row, scope = full_rows[month], scopes[month]
        evidence = verified_full.get(month)
        if row is not None and scope is not None and type(evidence) is VerifiedMonthlyARPURecalculation:
            if evidence.row is row and evidence.scope == scope:
                candidates.append(row)
    return tuple(candidates)

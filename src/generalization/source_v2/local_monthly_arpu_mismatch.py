"""Return local summaries of comparable monthly ARPU differences; never send or apply them."""
from collections.abc import Mapping
from datetime import date
from typing import Literal

from .local_daily_ratio import SyntheticMonthlyRatio
from .local_monthly_arpu_comparison import SyntheticMonthlyARPUComparison, compare_synthetic_monthly_arpu
from .month_window_boundary import UTCObservationRange


_Metric = Literal["revenue", "users", "ratio"]
_Mismatches = tuple[tuple[date, tuple[_Metric, ...]], ...]


def report_synthetic_monthly_arpu_mismatches(
    months_utc: tuple[date, ...],
    incremental: Mapping[date, SyntheticMonthlyRatio | None],
    full: Mapping[date, SyntheticMonthlyRatio | None],
    incremental_scopes: Mapping[date, UTCObservationRange | None],
    full_scopes: Mapping[date, UTCObservationRange | None],
) -> _Mismatches:
    """Return UTC month starts and differing numeric fields, regardless of replacement eligibility."""
    reports = compare_synthetic_monthly_arpu(months_utc, incremental, full, incremental_scopes, full_scopes)
    return _mismatch_fields(reports)


def _mismatch_fields(reports: tuple[SyntheticMonthlyARPUComparison, ...]) -> _Mismatches:
    """Extract the existing report fields without comparing snapshots again."""
    mismatches: list[tuple[date, tuple[_Metric, ...]]] = []
    for report in reports:
        # The aggregate verdict can indicate a mismatch even if another field is missing.
        if report.scope != "matched" or report.status != "mismatch_offline":
            continue
        if any(check not in ("matched", "mismatch") for check in (report.revenue, report.users, report.ratio)):
            continue

        # Expose only numeric field names, not either row or any approval information.
        fields: list[_Metric] = []
        if report.revenue == "mismatch":
            fields.append("revenue")
        if report.users == "mismatch":
            fields.append("users")
        if report.ratio == "mismatch":
            fields.append("ratio")
        if fields:
            mismatches.append((report.month_utc, tuple(fields)))
    return tuple(mismatches)

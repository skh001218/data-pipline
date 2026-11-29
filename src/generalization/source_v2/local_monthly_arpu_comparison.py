"""Compare local synthetic monthly ARPU results without recalculating or publishing."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Literal

from .local_daily_ratio import SyntheticMonthlyRatio
from .month_window_boundary import UTCObservationRange, utc_month_start


_FieldCheck = Literal["matched", "mismatch", "missing_incremental", "missing_full", "missing_both"]
_MonthCheck = Literal["matched_offline", "mismatch_offline", "comparison_unavailable"]
_Scopes = Mapping[date, UTCObservationRange | None]
_Rows = Mapping[date, SyntheticMonthlyRatio | None]


@dataclass(frozen=True)
class SyntheticMonthlyARPUComparison:
    month_utc: date
    status: _MonthCheck
    revenue: _FieldCheck
    users: _FieldCheck
    ratio: _FieldCheck
    scope: _FieldCheck


def compare_synthetic_monthly_arpu(
    months_utc: tuple[date, ...],
    incremental: _Rows,
    full: _Rows,
    incremental_scopes: _Scopes,
    full_scopes: _Scopes,
) -> tuple[SyntheticMonthlyARPUComparison, ...]:
    """Compare explicit UTC month keys, including months missing on both sides.

    Scope is the caller-attested [start, end) used for aggregation, not a claim
    that observations are complete. No values or bounds are inferred.
    """
    for month in months_utc:
        if utc_month_start(month) != month:
            raise ValueError("invalid_arpu_month_key")

    reports: list[SyntheticMonthlyARPUComparison] = []
    # Check each metric and scope independently so proven differences and gaps can coexist.
    for month in sorted(set(months_utc)):
        actual, expected = _metrics(month, incremental.get(month)), _metrics(month, full.get(month))
        revenue = _compare(actual[0], expected[0])
        users = _compare(actual[1], expected[1])
        ratio = _compare(actual[2], expected[2])
        scope = _compare(_scope(incremental_scopes.get(month)), _scope(full_scopes.get(month)))
        checks = revenue, users, ratio, scope
        status: _MonthCheck
        if "mismatch" in checks:
            status = "mismatch_offline"
        elif all(check == "matched" for check in checks):
            status = "matched_offline"
        else:
            status = "comparison_unavailable"
        reports.append(SyntheticMonthlyARPUComparison(month, status, revenue, users, ratio, scope))
    return tuple(reports)


def _metrics(
    month: date, row: SyntheticMonthlyRatio | None,
) -> tuple[int | Decimal | None, int | None, Fraction | Literal["zero_denominator"] | None]:
    """Separate missing values from a ratio known to be undefined because users are zero."""
    if row is None:
        return None, None, None
    if type(row.month_utc) is not date or row.month_utc != month:
        raise ValueError("arpu_row_month_mismatch")
    revenue, users, ratio = row.numerator, row.denominator, row.value
    if revenue is not None and not (type(revenue) is int or (type(revenue) is Decimal and revenue.is_finite())):
        raise ValueError("invalid_arpu_comparison_value")
    if users is not None and type(users) is not int or ratio is not None and type(ratio) is not Fraction:
        raise ValueError("invalid_arpu_comparison_value")
    if ratio is None and row.status == "zero_denominator" and revenue is not None and users == 0:
        return revenue, users, "zero_denominator"
    return revenue, users, ratio


def _scope(value: UTCObservationRange | None) -> UTCObservationRange | None:
    """Accept explicit range evidence only, never a default or inferred interval."""
    if value is not None and type(value) is not UTCObservationRange:
        raise ValueError("invalid_arpu_comparison_scope")
    return value


def _compare(incremental: object, full: object) -> _FieldCheck:
    """Distinguish absent evidence before checking exact equality."""
    if incremental is None:
        return "missing_both" if full is None else "missing_incremental"
    if full is None:
        return "missing_full"
    return "matched" if incremental == full else "mismatch"

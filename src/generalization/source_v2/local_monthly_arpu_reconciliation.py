"""Return local mismatch summaries and replacement candidates from one ARPU comparison."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from .event_refresh_periods import SyntheticEventRefreshPeriods

from .local_daily_ratio import SyntheticMonthlyRatio
from .local_monthly_arpu_comparison import compare_synthetic_monthly_arpu
from .local_monthly_arpu_mismatch import _Mismatches, _mismatch_fields
from .local_monthly_arpu_replacement import (
    VerifiedMonthlyARPURecalculation,
    _replacement_rows,
    _snapshot_full_inputs,
)
from .local_monthly_distinct_ratio import _RawKeys, _RevenueRows, refresh_synthetic_monthly_arpu_once
from .month_window_boundary import UTCObservationRange


@dataclass(frozen=True)
class SyntheticMonthlyARPUReconciliation:
    """Local-only summary and unapplied candidate rows."""

    mismatches: _Mismatches
    candidates: tuple[SyntheticMonthlyRatio, ...]


def reconcile_synthetic_monthly_arpu(
    months_utc: tuple[date, ...],
    incremental: Mapping[date, SyntheticMonthlyRatio | None],
    full: Mapping[date, SyntheticMonthlyRatio | None],
    incremental_scopes: Mapping[date, UTCObservationRange | None],
    full_scopes: Mapping[date, UTCObservationRange | None],
    verified_full: Mapping[date, VerifiedMonthlyARPURecalculation],
) -> SyntheticMonthlyARPUReconciliation:
    """Compare once and derive both outputs without changing caller-owned results."""
    # The comparator reads incremental inputs once; candidate selection also
    # needs the full-side snapshot, so capture it once and pass it to both.
    months, full_rows, scopes = _snapshot_full_inputs(months_utc, full, full_scopes)
    reports = compare_synthetic_monthly_arpu(months, incremental, full_rows, incremental_scopes, scopes)
    return SyntheticMonthlyARPUReconciliation(
        _mismatch_fields(reports), _replacement_rows(reports, full_rows, scopes, verified_full),
    )


def refresh_and_reconcile_synthetic_monthly_arpu(
    plan: SyntheticEventRefreshPeriods,
    revenue_months: Mapping[date, _RevenueRows | None],
    user_months: Mapping[date, _RawKeys | None],
    incremental_scopes: Mapping[date, UTCObservationRange | None],
    full: Mapping[date, SyntheticMonthlyRatio | None],
    full_scopes: Mapping[date, UTCObservationRange | None],
    verified_full: Mapping[date, VerifiedMonthlyARPURecalculation],
    *,
    scratch: Path,
    mart_id: str,
) -> tuple[Literal["ran_offline", "skipped_overlap"], SyntheticMonthlyARPUReconciliation | None]:
    """Run the locked refresh, then report and select locally without applying anything."""
    status, rows = refresh_synthetic_monthly_arpu_once(
        plan, revenue_months, user_months, scratch=scratch, mart_id=mart_id,
    )
    if status == "skipped_overlap" or not rows:
        return status, None

    # The original lock ends with the refresh; compare only returned UTC months.
    incremental = {row.month_utc: row for row in rows}
    return status, reconcile_synthetic_monthly_arpu(
        tuple(incremental), incremental, full, incremental_scopes, full_scopes, verified_full,
    )

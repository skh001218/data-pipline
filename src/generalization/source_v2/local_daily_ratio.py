"""Apply the synthetic ratio calculator only to verified changed UTC periods."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Literal

from .aggregate_ratio import _ratio_fraction, divide_aggregates
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .mart_candidate_gate import FailedMartCandidate
from .output_grain_validation import validate_output_grain


_RatioStatus = Literal["computed", "zero_denominator", "missing_aggregates"]


@dataclass(frozen=True)
class SyntheticDailyRatio:
    day_utc: date
    status: _RatioStatus
    numerator: int | None
    denominator: int | None
    value: Fraction | None


def refresh_synthetic_daily_ratio(
    plan: SyntheticEventRefreshPeriods,
    numerators: Mapping[date, int | None], denominators: Mapping[date, int | None], *,
    proportion: bool,
) -> tuple[SyntheticDailyRatio, ...] | None:
    """Compare independent same-day totals; return None when the plan is not ready."""
    if plan.status != "ready_offline":
        return None

    rows: list[SyntheticDailyRatio] = []
    # Only read the deduplicated days in the plan, preserving real zero totals.
    for period in plan.day_aggregate:
        day = period.start
        numerator, denominator = numerators.get(day), denominators.get(day)
        rows.append(SyntheticDailyRatio(day, *_ratio_values(numerator, denominator, proportion=proportion)))
    result = tuple(rows)
    checked = validate_output_grain(
        ({"day_utc": row.day_utc} for row in result),
        grain_columns=("day_utc",),
        dimension_columns=(),
        on_unique=lambda _keys: result,
    )
    if isinstance(checked, FailedMartCandidate):
        raise ValueError(checked.reason)
    return checked


@dataclass(frozen=True)
class SyntheticMonthlyRatio:
    month_utc: date
    status: _RatioStatus
    numerator: int | Decimal | None
    denominator: int | None
    value: Fraction | None


def refresh_synthetic_monthly_ratio(
    plan: SyntheticEventRefreshPeriods,
    numerators: Mapping[date, int | Decimal | None], denominators: Mapping[date, int | None], *,
    proportion: bool,
) -> tuple[SyntheticMonthlyRatio, ...] | None:
    """Divide whole-month totals keyed by UTC month start; only here allow finite Decimal numerators."""
    if plan.status != "ready_offline":
        return None

    # Use base monthly impact only, not months added by comparison dependencies.
    rows = tuple(
        SyntheticMonthlyRatio(month, *_monthly_ratio_values(
            numerators.get(month), denominators.get(month), proportion=proportion,
        ))
        for month in (period.start for period in plan.month_aggregate)
    )
    # 차원이 없는 월별 비율은 UTC 월 키가 중복되면 결과 전체를 거부한다.
    checked = validate_output_grain(
        ({"month_utc": row.month_utc} for row in rows),
        grain_columns=("month_utc",),
        dimension_columns=(),
        on_unique=lambda _keys: rows,
    )
    if isinstance(checked, FailedMartCandidate):
        raise ValueError(checked.reason)
    return checked


def _ratio_values(
    numerator: int | None, denominator: int | None, *, proportion: bool,
) -> tuple[_RatioStatus, int | None, int | None, Fraction | None]:
    # Preserve the integer path and distinguish missing from observed zero totals.
    if numerator is None or denominator is None:
        return "missing_aggregates", numerator, denominator, None
    ratio = divide_aggregates(numerator, denominator, proportion=proportion)
    status = "zero_denominator" if ratio.denominator == 0 else "computed"
    return status, ratio.numerator, ratio.denominator, ratio.value


def _monthly_ratio_values(
    numerator: int | Decimal | None, denominator: int | None, *, proportion: bool,
) -> tuple[_RatioStatus, int | Decimal | None, int | None, Fraction | None]:
    # Invalid supplied values are not missing evidence, even if the other side is absent.
    if denominator is not None and type(denominator) is not int:
        raise ValueError("invalid_ratio_aggregates")
    if numerator is None or type(numerator) is int:
        return _ratio_values(numerator, denominator, proportion=proportion)
    if type(numerator) is not Decimal or not numerator.is_finite():
        raise ValueError("invalid_ratio_aggregates")
    if denominator is None:
        return "missing_aggregates", numerator, None, None
    if type(proportion) is not bool:
        raise ValueError("invalid_ratio_aggregates")
    value = _ratio_fraction(numerator, denominator, proportion=proportion)
    return ("zero_denominator" if denominator == 0 else "computed"), numerator, denominator, value

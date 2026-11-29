"""Divide explicit independent synthetic totals without defining metric semantics."""
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction


@dataclass(frozen=True)
class AggregateRatio:
    numerator: int
    denominator: int
    value: Fraction | None


def divide_aggregates(numerator: int, denominator: int, *, proportion: bool) -> AggregateRatio:
    """Retain the caller's same-grain totals; require an explicit proportion mode."""
    if type(numerator) is not int or type(denominator) is not int or type(proportion) is not bool:
        raise ValueError('invalid_ratio_aggregates')
    return AggregateRatio(numerator, denominator, _ratio_fraction(numerator, denominator, proportion=proportion))


def _ratio_fraction(numerator: int | Decimal, denominator: int, *, proportion: bool) -> Fraction | None:
    """Calculate from validated totals without a float or Decimal rounding step."""
    if denominator == 0:
        return None
    # Convert the original value directly to an exact rational before division.
    value = Fraction(numerator) / denominator
    if proportion and not 0 <= value <= 1:
        raise ValueError('proportion_out_of_range')
    return value

"""Divide explicit independent synthetic totals without defining metric semantics."""
from dataclasses import dataclass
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
    if denominator == 0:
        return AggregateRatio(numerator, denominator, None)
    # Exact rational arithmetic keeps this boundary independent of rounding policy.
    value = Fraction(numerator, denominator)
    if proportion and not 0 <= value <= 1:
        raise ValueError('proportion_out_of_range')
    return AggregateRatio(numerator, denominator, value)

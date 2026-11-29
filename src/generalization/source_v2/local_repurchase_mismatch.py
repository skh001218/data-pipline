"""Summarize comparable monthly repurchase differences without applying them."""
from collections.abc import Mapping
from datetime import date
from typing import Literal

from .aggregate_ratio import AggregateRatio
from .local_repurchase_comparison import (
    SyntheticMonthlyRepurchaseComparison,
    SyntheticRepurchaseDefinition,
    compare_synthetic_monthly_repurchase,
)
from .month_window_boundary import UTCObservationRange

_Metric = Literal['numerator', 'denominator', 'ratio']
_Mismatches = tuple[tuple[str, tuple[_Metric, ...]], ...]
_Rows = Mapping[str, AggregateRatio | None]


def report_synthetic_monthly_repurchase_mismatches(
    months_utc: tuple[str, ...], verified: _Rows, full: _Rows, *,
    verified_definition: SyntheticRepurchaseDefinition | None,
    full_definition: SyntheticRepurchaseDefinition | None,
    verified_scope: UTCObservationRange | None, full_scope: UTCObservationRange | None,
    verified_complete_through: date | None, full_complete_through: date | None,
) -> _Mismatches:
    """Return UTC months and differing fields, independent of replacement eligibility."""
    reports = compare_synthetic_monthly_repurchase(
        months_utc, verified, full,
        verified_definition=verified_definition, full_definition=full_definition,
        verified_scope=verified_scope, full_scope=full_scope,
        verified_complete_through=verified_complete_through, full_complete_through=full_complete_through,
    )
    return _mismatch_fields(reports)


def _mismatch_fields(reports: tuple[SyntheticMonthlyRepurchaseComparison, ...]) -> _Mismatches:
    """Project differences from an existing comparison without rereading rows."""
    mismatches: list[tuple[str, tuple[_Metric, ...]]] = []
    for report in reports:
        # Project only comparable numeric differences, never rows or replacement evidence.
        checks = report.numerator, report.denominator, report.ratio
        if report.status != 'mismatch_offline' or any(check not in ('matched', 'mismatch') for check in checks):
            continue
        fields: list[_Metric] = []
        if report.numerator == 'mismatch':
            fields.append('numerator')
        if report.denominator == 'mismatch':
            fields.append('denominator')
        if report.ratio == 'mismatch':
            fields.append('ratio')
        if fields:
            mismatches.append((report.month_utc, tuple(fields)))
    return tuple(mismatches)

"""Read-only comparison of monthly synthetic repurchase results."""
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Literal

from .aggregate_ratio import AggregateRatio
from .month_window_boundary import UTCObservationRange
from .object_rank import MartDefinitionIdentity
from .recurrence import generate_repurchase_preview
from .validator import assess_safety

_FieldCheck = Literal['matched', 'mismatch', 'missing_incremental', 'missing_full', 'missing_both']
_MonthCheck = Literal['matched_offline', 'mismatch_offline', 'comparison_unavailable']
_Rows = Mapping[str, AggregateRatio | None]


@dataclass(frozen=True)
class SyntheticRepurchaseDefinition:
    """Reuse the validated config identity and record the bound recurrence duration."""
    identity: MartDefinitionIdentity
    window_days: int


def describe_synthetic_repurchase_definition(config, name: str) -> SyntheticRepurchaseDefinition:
    """Build evidence from the declaration actually used to calculate a result."""
    preview = generate_repurchase_preview(config, name)
    digest = assess_safety(config).get('validated_config_sha256')
    if not isinstance(digest, str):
        raise ValueError('repurchase_definition_unconfirmed')
    return SyntheticRepurchaseDefinition(
        MartDefinitionIdentity(config['source_id'], name, config['contract_version'], digest),
        preview.window_days,
    )


@dataclass(frozen=True)
class SyntheticMonthlyRepurchaseComparison:
    month_utc: str
    status: _MonthCheck
    numerator: _FieldCheck
    denominator: _FieldCheck
    ratio: _FieldCheck


def compare_synthetic_monthly_repurchase(
    months_utc: tuple[str, ...], verified: _Rows, full: _Rows, *,
    verified_definition: SyntheticRepurchaseDefinition | None,
    full_definition: SyntheticRepurchaseDefinition | None,
    verified_scope: UTCObservationRange | None, full_scope: UTCObservationRange | None,
    verified_complete_through: date | None, full_complete_through: date | None,
) -> tuple[SyntheticMonthlyRepurchaseComparison, ...]:
    """Compare requested first-payment months without applying any results.

    The caller must attach evidence from each result's original calculation.
    The UTC [start, end) coverage and the eligibility cutoff are separate;
    neither can be inferred from available monthly rows or the other bound.
    """
    # Refuse incomparable definitions and windows before touching either row mapping.
    if not _confirmed_definition(verified_definition) or not _confirmed_definition(full_definition):
        raise ValueError('repurchase_definition_unconfirmed')
    if verified_definition != full_definition:
        raise ValueError('repurchase_definition_mismatch')
    if (type(verified_scope) is not UTCObservationRange or type(full_scope) is not UTCObservationRange
            or type(verified_complete_through) is not date or type(full_complete_through) is not date
            or date.max in (verified_complete_through, full_complete_through)):
        raise ValueError('repurchase_observation_unconfirmed')
    if verified_scope != full_scope or verified_complete_through != full_complete_through:
        raise ValueError('repurchase_observation_mismatch')
    for month in months_utc:
        if type(month) is not str or re.fullmatch(r'(?!0000)[0-9]{4}-(0[1-9]|1[0-2])', month) is None:
            raise ValueError('invalid_repurchase_month_key')

    reports: list[SyntheticMonthlyRepurchaseComparison] = []
    for month in sorted(set(months_utc)):
        actual, expected = verified.get(month), full.get(month)
        _require_ratio(actual)
        _require_ratio(expected)
        status: _MonthCheck
        if actual is None or expected is None:
            # Absence is not an observed zero denominator, even if both sides are absent.
            missing: _FieldCheck = ('missing_both' if actual is None and expected is None
                                    else 'missing_incremental' if actual is None else 'missing_full')
            numerator = denominator = ratio = missing
            status = 'comparison_unavailable'
        else:
            numerator = _same(actual.numerator, expected.numerator)
            denominator = _same(actual.denominator, expected.denominator)
            ratio = _same(actual.value, expected.value)
            status = 'mismatch_offline' if 'mismatch' in (numerator, denominator, ratio) else 'matched_offline'
        reports.append(SyntheticMonthlyRepurchaseComparison(month, status, numerator, denominator, ratio))
    return tuple(reports)


def _confirmed_definition(value: SyntheticRepurchaseDefinition | None) -> bool:
    """Require explicit definition identity fields and a positive declared duration."""
    if type(value) is not SyntheticRepurchaseDefinition or type(value.identity) is not MartDefinitionIdentity:
        return False
    identity = value.identity
    return (type(identity.source_id) is str and bool(identity.source_id)
            and type(identity.mart_name) is str and bool(identity.mart_name)
            and type(identity.contract_version) is int and identity.contract_version > 0
            and type(identity.definition_config_sha256) is str
            and re.fullmatch(r'[0-9a-f]{64}', identity.definition_config_sha256) is not None
            and type(value.window_days) is int and value.window_days > 0)


def _require_ratio(row: AggregateRatio | None) -> None:
    """Refuse malformed counts or non-exact ratios instead of treating them as missing."""
    if row is None:
        return
    if (type(row) is not AggregateRatio or type(row.numerator) is not int or type(row.denominator) is not int
            or not 0 <= row.numerator <= row.denominator
            or (row.value is not None if row.denominator == 0 else type(row.value) is not Fraction)):
        raise ValueError('invalid_repurchase_comparison_value')


def _same(actual: object, expected: object) -> Literal['matched', 'mismatch']:
    """Compare already validated fields exactly, including undefined ratios for 0/0."""
    return 'matched' if actual == expected else 'mismatch'

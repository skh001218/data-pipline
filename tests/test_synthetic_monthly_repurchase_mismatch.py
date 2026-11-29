"""Exercise comparable monthly repurchase summaries without replacement proof."""
from dataclasses import replace
from datetime import date
from fractions import Fraction
from unittest import TestCase

from generalization.cli import _load
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.local_repurchase_comparison import describe_synthetic_repurchase_definition
from generalization.source_v2.local_repurchase_mismatch import report_synthetic_monthly_repurchase_mismatches
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_elp_source_validate import _example
from test_synthetic_monthly_repurchase_replacement import _ReadOnce

_NAME = 'repurchase_30d'
_SCOPE = UTCObservationRange(date(2026, 1, 1), date(2026, 9, 1))
_END = date(2026, 8, 31)


def test_monthly_summary_returns_only_comparable_differences():
    quarter = AggregateRatio(1, 4, Fraction(1, 4))
    half = AggregateRatio(1, 2, Fraction(1, 2))
    zero_denominator = AggregateRatio(0, 0, None)
    # These synthetic monthly totals isolate different fields and distinguish zero from absence.
    before = {'2026-01': half, '2026-02': half, '2026-03': half,
              '2026-04': half, '2026-05': zero_denominator, '2026-06': half}
    rebuilt = {'2026-01': AggregateRatio(2, 4, Fraction(1, 2)),
               '2026-02': AggregateRatio(2, 2, Fraction(1)), '2026-03': quarter,
               '2026-04': half, '2026-05': zero_denominator, '2026-07': half}
    prior, full = _ReadOnce(before.copy()), _ReadOnce(rebuilt.copy())
    months = tuple(f'2026-{month:02d}' for month in range(1, 9))
    definition = describe_synthetic_repurchase_definition(_load(_example()), _NAME)
    summary = report_synthetic_monthly_repurchase_mismatches(
        (*reversed(months), '2026-01'), prior, full,
        verified_definition=definition, full_definition=definition,
        verified_scope=_SCOPE, full_scope=_SCOPE,
        verified_complete_through=_END, full_complete_through=_END,
    )
    assert summary == (
        ('2026-01', ('numerator', 'denominator')),
        ('2026-02', ('numerator', 'ratio')),
        ('2026-03', ('denominator', 'ratio')),
    )
    assert prior.reads == full.reads == list(months)
    assert prior.rows == before and all(prior.rows[m] is row for m, row in before.items())
    assert full.rows == rebuilt and all(full.rows[m] is row for m, row in rebuilt.items())
    omitted = tuple(m for m in months if m not in dict(summary))
    assert omitted == months[3:]
    print(f'mismatches={summary}; omitted={omitted}; inputs_unchanged=True')


def test_monthly_summary_propagates_definition_and_observation_refusals_before_reads():
    definition = describe_synthetic_repurchase_definition(_load(_example()), _NAME)
    original = AggregateRatio(1, 2, Fraction(1, 2))
    prior, full = _ReadOnce({'2026-01': original}), _ReadOnce({'2026-01': original})
    # Identical values cannot compensate for missing or different comparison evidence.
    for label, right_definition, scope, cutoff, reason in (
        ('definition missing', None, _SCOPE, _END, 'repurchase_definition_unconfirmed'),
        ('definition different', replace(definition, identity=replace(definition.identity, mart_name='other')),
         _SCOPE, _END, 'repurchase_definition_mismatch'),
        ('duration missing', replace(definition, window_days=0), _SCOPE, _END, 'repurchase_definition_unconfirmed'),
        ('duration different', replace(definition, window_days=31), _SCOPE, _END, 'repurchase_definition_mismatch'),
        ('scope missing', definition, None, _END, 'repurchase_observation_unconfirmed'),
        ('scope different', definition, UTCObservationRange(date(2026, 1, 2), _SCOPE.end), _END,
         'repurchase_observation_mismatch'),
        ('cutoff missing', definition, _SCOPE, None, 'repurchase_observation_unconfirmed'),
        ('cutoff different', definition, _SCOPE, date(2026, 8, 30), 'repurchase_observation_mismatch'),
    ):
        with TestCase().assertRaisesRegex(ValueError, f'^{reason}$'):
            report_synthetic_monthly_repurchase_mismatches(
                ('2026-01',), prior, full,
                verified_definition=definition, full_definition=right_definition,
                verified_scope=_SCOPE, full_scope=scope,
                verified_complete_through=_END, full_complete_through=cutoff,
            )
        assert prior.reads == full.reads == []
        assert prior.rows == full.rows == {'2026-01': original} and prior.rows['2026-01'] is original
        print(f'{label}: {reason}; row_reads={len(prior.reads) + len(full.reads)}')

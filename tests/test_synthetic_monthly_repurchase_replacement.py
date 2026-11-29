"""Verify local candidate selection without applying replacements."""
from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import date
from fractions import Fraction

from unittest import TestCase

from generalization.cli import _load
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.local_repurchase_comparison import describe_synthetic_repurchase_definition
from generalization.source_v2.local_repurchase_replacement import (
    VerifiedMonthlyRepurchaseRecalculation, select_synthetic_monthly_repurchase_replacements,
)
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_elp_source_validate import _example
from test_synthetic_local_repurchase_refresh import _END, _history, _reference


_SCOPE = UTCObservationRange(date(2026, 1, 1), date(2026, 8, 1))
_SHIFTED = UTCObservationRange(date(2026, 1, 2), _SCOPE.end)
_NAME = 'repurchase_30d'


class _ReadOnce(Mapping[str, AggregateRatio]):
    """Fail on a second lookup of the same source month."""

    def __init__(self, rows: dict[str, AggregateRatio]):
        self.rows = rows
        self.reads: list[str] = []

    def __getitem__(self, key: str) -> AggregateRatio:
        assert key not in self.reads
        self.reads.append(key)
        return self.rows[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self.rows)

    def __len__(self) -> int:
        return len(self.rows)


def test_select_only_independently_verified_exact_full_row():
    identity = describe_synthetic_repurchase_definition(_load(_example()), _NAME)
    months = tuple(f'2026-{month:02d}' for month in range(1, 8))
    # Rebuild full rows independently from payments, with exact 0/1 -> 1/1 differences.
    prior = dict(_reference({m: _history(f'{m}-01') for m in months[:6]})[1])
    full = _ReadOnce(dict(_reference({
        m: _history(f'{m}-01', f'{m}-02') if m != '2026-06' else _history(f'{m}-01')
        for m in months if m != '2026-05'
    })[1]))
    original = tuple(prior.items())
    full_original = tuple(full.rows.items())

    def proof(month, **changes):
        verified = VerifiedMonthlyRepurchaseRecalculation(month, identity, _SCOPE, _END, full.rows[month])
        return replace(verified, **changes)

    evidence = {
        '2026-01': proof('2026-01'),
        # February has no proof. March's equal-valued row is not the attested object.
        '2026-03': proof('2026-03', row=replace(full.rows['2026-03'])),
        '2026-04': proof('2026-04', month_utc='2026-03'),
        '2026-06': proof('2026-06'),
        '2026-07': proof('2026-07'),
    }

    def select(requested, verified_full, current_full):
        return select_synthetic_monthly_repurchase_replacements(
            requested, prior, current_full, verified_full,
            verified_definition=identity, full_definition=identity,
            verified_scope=_SCOPE, full_scope=_SCOPE,
            verified_complete_through=_END, full_complete_through=_END,
        )

    result = select((*reversed(months), '2026-01'), evidence, full)
    assert result == (('2026-01', AggregateRatio(1, 1, Fraction(1))),)
    assert result[0][1] is full.rows['2026-01'] and full.reads == list(months)
    # A different definition, range, or cutoff excludes even a row with a proven difference.
    for mismatched in (
        proof('2026-01', definition=replace(identity, window_days=31)),
        proof('2026-01', scope=_SHIFTED),
        proof('2026-01', complete_through=date(2026, 7, 30)),
    ):
        assert select(('2026-01',), {'2026-01': mismatched}, full.rows.copy()) == ()
    assert tuple(prior.items()) == original and all(prior[m] is row for m, row in original)
    assert tuple(full.rows.items()) == full_original and all(full.rows[m] is row for m, row in full_original)
    print(f'candidate={result}; excluded=no_proof,equal_copy,wrong_month,missing_full,equal,missing_prior,wrong_definition,wrong_scope,wrong_cutoff; prior_unchanged=True')


def test_definition_and_scope_refusal_does_not_read_rows_or_evidence():
    identity = describe_synthetic_repurchase_definition(_load(_example()), _NAME)
    rows = _ReadOnce({'2026-01': AggregateRatio(0, 1, Fraction(0))})

    class UnreadableProof(Mapping[str, VerifiedMonthlyRepurchaseRecalculation]):
        """Selection must not query proof when the comparison itself is refused."""

        def __getitem__(self, key: str) -> VerifiedMonthlyRepurchaseRecalculation:
            raise AssertionError('proof lookup on refusal')

        def __iter__(self) -> Iterator[str]:
            raise AssertionError('proof iteration on refusal')

        def __len__(self) -> int:
            raise AssertionError('proof length on refusal')

    for definition, scope, cutoff, reason in (
        (None, _SCOPE, _END, 'repurchase_definition_unconfirmed'),
        (replace(identity, window_days=31), _SCOPE, _END, 'repurchase_definition_mismatch'),
        (identity, None, _END, 'repurchase_observation_unconfirmed'),
        (identity, _SHIFTED, _END, 'repurchase_observation_mismatch'),
        (identity, _SCOPE, date(2026, 7, 30), 'repurchase_observation_mismatch'),
    ):
        with TestCase().assertRaisesRegex(ValueError, f'^{reason}$'):
            select_synthetic_monthly_repurchase_replacements(
                ('2026-01',), rows, rows, UnreadableProof(),
                verified_definition=identity, full_definition=definition,
                verified_scope=_SCOPE, full_scope=scope,
                verified_complete_through=_END, full_complete_through=cutoff,
            )
        assert not rows.reads
        print(f'refused={reason}; reads=0')

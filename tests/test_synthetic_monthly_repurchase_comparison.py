"""Compare verified local rows with independently rebuilt synthetic cohorts."""
from dataclasses import replace
from unittest.mock import patch
from datetime import date
from fractions import Fraction

import pytest

from generalization.cli import _load
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.local_repurchase_comparison import (
    compare_synthetic_monthly_repurchase,
    describe_synthetic_repurchase_definition,
)
from generalization.source_v2.local_repurchase_refresh import refresh_synthetic_monthly_repurchase
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_elp_source_validate import _example
from test_synthetic_local_repurchase_refresh import _END, _history, _reference


_NAME = 'repurchase_30d'
_SCOPE = UTCObservationRange(date(2026, 1, 1), date(2026, 8, 1))


def test_monthly_comparison_distinguishes_exact_values_zero_and_missing_rows():
    config = _load(_example())
    history = {'repeat': _history('2026-01-30', '2026-02-02'),
               'single': _history('2026-01-31'), 'other': _history('2026-02-09'),
               'recent': _history('2026-07-31')}
    receipt = refresh_synthetic_monthly_repurchase(
        config, _NAME, (), dict.fromkeys(history, ()), history, history,
        complete_through=_END, full_history_confirmed=True,
    )
    assert receipt.status == 'matched_offline'
    prior = dict(receipt.rows)
    _, raw_full = _reference(history)
    full = dict(raw_full)
    # Attest evidence independently on each side; hold prior rows unchanged throughout.
    left = describe_synthetic_repurchase_definition(config, _NAME)
    right = describe_synthetic_repurchase_definition(_load(_example()), _NAME)

    def compare(months, expected):
        return compare_synthetic_monthly_repurchase(
            months, prior, expected, verified_definition=left, full_definition=right,
            verified_scope=_SCOPE, full_scope=_SCOPE, verified_complete_through=_END, full_complete_through=_END,
        )

    same = compare(tuple(full), full)
    assert prior == full
    assert [(r.month_utc, r.status, r.numerator, r.denominator, r.ratio) for r in same] == [
        (m, 'matched_offline', 'matched', 'matched', 'matched') for m in sorted(full)
    ]
    # A new source snapshot changes January's exact ratio even though one operand agrees.
    _, altered = _reference({**history, 'extra': _history('2026-01-30'), 'new': _history('2026-03-01')})
    shifted = {m: v for m, v in altered if m != '2026-02'}
    report = compare(('2026-07', '2026-01', '2026-04', '2026-03', '2026-02', '2026-01'), shifted)
    assert [(r.month_utc, r.status, r.numerator, r.denominator, r.ratio) for r in report] == [
        ('2026-01', 'mismatch_offline', 'matched', 'mismatch', 'mismatch'),
        ('2026-02', 'comparison_unavailable', 'missing_full', 'missing_full', 'missing_full'),
        ('2026-03', 'comparison_unavailable', 'missing_incremental', 'missing_incremental', 'missing_incremental'),
        ('2026-04', 'comparison_unavailable', 'missing_both', 'missing_both', 'missing_both'),
        ('2026-07', 'matched_offline', 'matched', 'matched', 'matched'),
    ]
    assert prior['2026-01'] == AggregateRatio(1, 2, Fraction(1, 2))
    assert shifted['2026-01'] == AggregateRatio(1, 3, Fraction(1, 3))
    assert prior['2026-07'] == AggregateRatio(0, 0, None)
    assert prior == full and all(prior[month] is row for month, row in receipt.rows)
    print(f'full={full}; shifted_january={shifted["2026-01"]}; comparison={report}')


def test_missing_or_different_evidence_refuses_before_reading_any_rows():
    config = _load(_example())
    identity = describe_synthetic_repurchase_definition(config, _NAME)
    other_config = _load(_example())
    next(mart for mart in other_config['marts'] if mart['name'] == _NAME)['within_days'] = [31]
    other = describe_synthetic_repurchase_definition(other_config, _NAME)
    assert (identity.window_days, other.window_days) == (30, 31) and identity.identity != other.identity

    class GuardedRows(dict[str, AggregateRatio]):
        """Track attempted value reads on the actual caller-owned mapping."""

    old = GuardedRows({'2026-01': AggregateRatio(1, 1, Fraction(1))})
    old_row = old['2026-01']
    malformed = replace(identity, identity=replace(identity.identity, definition_config_sha256=''))
    shifted = UTCObservationRange(date(2026, 1, 2), _SCOPE.end)
    for full_definition, full_scope, full_cutoff, reason in (
        (None, _SCOPE, _END, 'repurchase_definition_unconfirmed'),
        (malformed, _SCOPE, _END, 'repurchase_definition_unconfirmed'),
        (other, _SCOPE, _END, 'repurchase_definition_mismatch'),
        (identity, None, _END, 'repurchase_observation_unconfirmed'),
        (identity, _SCOPE, None, 'repurchase_observation_unconfirmed'),
        (identity, shifted, _END, 'repurchase_observation_mismatch'),
        (identity, _SCOPE, date(2026, 7, 30), 'repurchase_observation_mismatch'),
    ):
        with patch.object(GuardedRows, 'get', side_effect=AssertionError('read before evidence gate')) as lookup:
            with pytest.raises(ValueError, match=f'^{reason}$') as refusal:
                compare_synthetic_monthly_repurchase(
                    ('2026-01',), old, GuardedRows(old),
                    verified_definition=identity, full_definition=full_definition,
                    verified_scope=_SCOPE, full_scope=full_scope,
                    verified_complete_through=_END, full_complete_through=full_cutoff,
                )
            assert lookup.call_count == 0
        assert old == {'2026-01': AggregateRatio(1, 1, Fraction(1))} and old['2026-01'] is old_row
        print(f'refused={refusal.value}; row_reads=0; prior_unchanged=True')

"""Exercise real locked refresh and one comparison over only affected cohorts."""
from collections.abc import Iterator, Mapping
from datetime import date
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

import generalization.source_v2.local_repurchase_reconciliation as api
from generalization.cli import _load
from generalization.source_v2.local_repurchase_comparison import describe_synthetic_repurchase_definition
from generalization.source_v2.local_repurchase_replacement import VerifiedMonthlyRepurchaseRecalculation
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_elp_source_validate import _example
from test_synthetic_local_repurchase_refresh import _END, _history, _reference
from test_synthetic_monthly_repurchase_replacement import _ReadOnce

_NAME = 'repurchase_30d'
_SCOPE = UTCObservationRange(date(2026, 1, 1), date(2026, 8, 1))
_MART = 'monthly_repurchase'


class _ProofReads(Mapping[str, VerifiedMonthlyRepurchaseRecalculation]):
    """Record proof lookups and forbid scanning the reference proof collection."""

    def __init__(self, rows: dict[str, VerifiedMonthlyRepurchaseRecalculation]):
        self._rows = rows
        self.reads: list[str] = []

    def __getitem__(self, key: str) -> VerifiedMonthlyRepurchaseRecalculation:
        self.reads.append(key)
        return self._rows[key]

    def __iter__(self) -> Iterator[str]:
        raise AssertionError('unexpected proof iteration')

    def __len__(self) -> int:
        raise AssertionError('unexpected proof length check')


def test_success_reconciles_only_affected_months_after_lock_release(tmp_path: Path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    config = _load(_example())
    identity = describe_synthetic_repurchase_definition(config, _NAME)
    old = {'deleted': _history('2026-01-10'), 'feb': _history('2026-02-01'),
           'mar': _history('2026-03-01'), 'stable': _history('2026-04-01')}
    new = {'feb': _history('2026-02-01', '2026-02-02'),
           'mar': _history('2026-03-01', '2026-03-02'), 'stable': old['stable']}
    prior = _reference(old)[1]
    independent = dict(prior)
    full = _ReadOnce(independent.copy())
    proof = _ProofReads({'2026-02': VerifiedMonthlyRepurchaseRecalculation(
        '2026-02', identity, _SCOPE, _END, independent['2026-02'],
    )})
    compare = api.compare_synthetic_monthly_repurchase

    def observe(*args, **kwargs):
        # Reacquiring the same lock during comparison proves the original lock has ended.
        assert run_synthetic_refresh_once(scratch, _MART, lambda: None) == 'ran_offline'
        reports = compare(*args, **kwargs)
        assert reports[0].month_utc == '2026-01' and reports[0].denominator == 'missing_incremental'
        return reports

    with patch.object(api, 'compare_synthetic_monthly_repurchase', side_effect=observe) as compare_call:
        lock, receipt, result = api.refresh_and_reconcile_synthetic_monthly_repurchase(
            config, _NAME, prior, {k: old[k] for k in ('deleted', 'feb', 'mar')},
            {'deleted': (), 'feb': new['feb'], 'mar': new['mar']}, new, full, proof,
            scratch=scratch, mart_id=_MART, complete_through=_END, full_history_confirmed=True,
            verified_scope=_SCOPE, full_definition=identity, full_scope=_SCOPE, full_complete_through=_END,
        )
    assert lock == 'ran_offline' and receipt is not None and receipt.status == 'matched_offline'
    assert receipt.rows == _reference(new)[1]
    assert receipt.affected_months == ('2026-01', '2026-02', '2026-03')
    assert compare_call.call_count == 1 and compare_call.call_args.args[0] == receipt.affected_months
    assert result is not None
    assert result.mismatches == (('2026-02', ('numerator', 'ratio')), ('2026-03', ('numerator', 'ratio')))
    assert result.candidates == (('2026-02', independent['2026-02']),)
    assert result.candidates[0][1] is independent['2026-02']
    assert full.reads == list(receipt.affected_months) and proof.reads == ['2026-02', '2026-03']
    assert prior == _reference(old)[1] and all(independent[m] is row for m, row in prior)
    print(f'comparisons={compare_call.call_count}; affected={receipt.affected_months}; '
          f'removed_january=missing_incremental; result={result}; full_reads={full.reads}; proof_reads={proof.reads}')


def test_skips_references_until_verified_nonempty_refresh(tmp_path: Path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    config = _load(_example())
    payments = {'actor': _history('2026-02-01')}
    prior = _reference(payments)[1]
    full = _ReadOnce(dict(prior))
    proof = _ProofReads({})

    def attempt(before, after, *, confirmed=True):
        # Missing comparison evidence is deliberate: skipped refreshes must not validate it.
        return api.refresh_and_reconcile_synthetic_monthly_repurchase(
            config, _NAME, prior, before, after, payments, full, proof,
            scratch=scratch, mart_id=_MART, complete_through=_END, full_history_confirmed=confirmed,
            verified_scope=_SCOPE, full_definition=None, full_scope=_SCOPE, full_complete_through=_END,
        )

    with patch.object(api, 'compare_synthetic_monthly_repurchase', wraps=api.compare_synthetic_monthly_repurchase) as compare:
        def contend():
            assert attempt({}, {}) == ('skipped_overlap', None, None)
        assert run_synthetic_refresh_once(scratch, _MART, contend) == 'ran_offline'
        lock, refused, result = attempt({}, {}, confirmed=False)
        assert lock == 'ran_offline' and refused is not None and result is None
        assert (refused.status, refused.reason) == ('failed_offline', 'repurchase_history_unconfirmed')
        lock, empty, result = attempt({}, {})
        assert lock == 'ran_offline' and empty is not None and result is None
        assert empty.status == 'matched_offline' and empty.affected_months == () and empty.rows == prior
        assert compare.call_count == 0 and full.reads == proof.reads == []
        print(f'overlap=skipped_overlap; refused={refused.reason}; affected_empty={empty.affected_months}; '
              f'comparisons={compare.call_count}; full_reads={full.reads}; proof_reads={proof.reads}')
        with TestCase().assertRaisesRegex(ValueError, '^repurchase_definition_unconfirmed$'):
            attempt({'actor': ()}, payments)
        assert compare.call_count == 1 and full.reads == proof.reads == []
        print(f'comparison_refused=repurchase_definition_unconfirmed; full_reads={full.reads}; proof_reads={proof.reads}')

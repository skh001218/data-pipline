"""Exercise caller-owned repurchase rows across three locked refresh calls."""
from collections.abc import Mapping
from typing import Literal

from generalization.cli import _load
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.local_repurchase_refresh import (
    LocalRepurchaseRefreshReceipt,
    refresh_synthetic_monthly_repurchase_once,
)
from test_elp_source_validate import _example
from test_synthetic_local_repurchase_refresh import _END, _history, _reference


_Rows = tuple[tuple[str, AggregateRatio], ...]
_Histories = Mapping[str, tuple[int, ...] | None]


def test_locked_monthly_repurchase_keeps_last_success_until_verified_refresh(tmp_path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    mart_id = 'monthly_repurchase'
    config = _load(_example())

    def attempt(
        prior: _Rows, before: _Histories, after: _Histories, snapshot: _Histories,
    ) -> tuple[Literal['ran_offline'], LocalRepurchaseRefreshReceipt, _Rows]:
        # Return the caller's next state explicitly; only a verified candidate replaces it.
        lock_status, receipt = refresh_synthetic_monthly_repurchase_once(
            config, 'repurchase_30d', prior, before, after, snapshot,
            scratch=scratch, mart_id=mart_id, complete_through=_END, full_history_confirmed=True,
        )
        assert lock_status == 'ran_offline' and receipt is not None
        accepted = receipt.rows if receipt.status == 'matched_offline' else prior
        return lock_status, receipt, accepted

    initial = {
        'moved': _history('2026-01-29', '2026-02-10'),
        'steady': _history('2026-01-31', '2026-02-02'),
        'unrelated': _history('2026-03-05'),
    }
    first_status, first, accepted = attempt((), dict.fromkeys(initial, ()), initial, initial)
    assert first.status == 'matched_offline' and accepted is first.rows
    assert accepted == _reference(initial)[1]
    retained = dict(accepted)
    lockfile = scratch / f'{mart_id}.lock'
    inode = lockfile.stat().st_ino

    changed_before = {'moved': initial['moved']}
    changed_after = {'moved': _history('2026-02-01', '2026-02-10')}
    final_snapshot = {**initial, **changed_after}
    # The middle snapshot lacks a required unchanged customer's payment history.
    refused_status, refused, accepted = attempt(
        accepted, changed_before, changed_after, {**final_snapshot, 'steady': None},
    )
    assert (refused.status, refused.reason, refused.rows) == ('failed_offline', 'repurchase_history_unconfirmed', ())
    assert accepted is first.rows
    assert all(retained[month] is row for month, row in accepted)
    assert accepted == _reference(initial)[1]

    last_status, last, accepted = attempt(accepted, changed_before, changed_after, final_snapshot)
    # Rebuild all cohorts from the same final raw payments using the independent Python oracle.
    _, full = _reference(final_snapshot)
    assert last.status == 'matched_offline' and last.affected_months == ('2026-01', '2026-02')
    assert dict(last.rows)['2026-03'] is retained['2026-03']
    assert accepted is last.rows and last.rows == full
    assert lockfile.stat().st_ino == inode
    print(f'first={(first_status, first)}; refused={(refused_status, refused)}; '
          f'kept_prior=True; last={(last_status, last)}; independent_full={full}')

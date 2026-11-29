"""Exercise nonblocking repurchase refresh contention on a real local lock."""
from collections.abc import Mapping
from datetime import date, datetime
from fractions import Fraction
from multiprocessing import get_context
from os import getpid
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_repurchase_refresh as api
from generalization.source_v2.aggregate_ratio import AggregateRatio
from test_elp_source_validate import _example


_MART = 'monthly_repurchase'
_END = date(2026, 3, 31)


class _TrackedHistory(Mapping):
    """Count actual lookups and detect any input inspection before locking."""

    def __init__(self, payments, on_read=None):
        self.payments = payments
        self.on_read = on_read
        self.reads = 0
        self.touches = 0

    def __getitem__(self, key):
        self.reads += 1
        self.touches += 1
        if self.on_read is not None:
            self.on_read()
        return self.payments[key]

    def __iter__(self):
        self.touches += 1
        return iter(self.payments)

    def __len__(self):
        self.touches += 1
        return len(self.payments)


def _at(day):
    return int(datetime.fromisoformat(day + 'T00:00:00+00:00').timestamp())


def _attempt(scratch, on_read=None):
    # Add a qualifying cross-month repeat for a January customer.
    first, repeated = _at('2026-01-25'), _at('2026-02-01')
    before = _TrackedHistory({'customer': (first,)})
    after = _TrackedHistory({'customer': (first, repeated)}, on_read)
    snapshot = _TrackedHistory({'customer': (first, repeated)})
    inputs = (before, after, snapshot)
    with patch.object(api, 'run_local_monthly_repurchase', wraps=api.run_local_monthly_repurchase) as calculate:
        result = api.refresh_synthetic_monthly_repurchase_once(
            _load(_example()), 'repurchase_30d', (('2026-01', AggregateRatio(0, 1, Fraction(0))),),
            *inputs, scratch=scratch, mart_id=_MART, complete_through=_END, full_history_confirmed=True,
        )
    return getpid(), tuple(m.reads for m in inputs), sum(m.touches for m in inputs), calculate.call_count, result


def _contender(channel, scratch):
    # Receive distinct commands for contention and the later explicit invocation.
    with channel:
        for _ in range(2):
            assert channel.poll(8) and channel.recv() == 'run'
            channel.send(_attempt(scratch))


def test_repurchase_overlap_skips_all_history_and_recalculation(tmp_path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    lockfile = scratch / f'{_MART}.lock'
    ctx = get_context('spawn')
    parent, child = ctx.Pipe()
    contender = ctx.Process(target=_contender, args=(child, scratch))
    contender.start()
    child.close()
    during = []
    inode = None

    def while_owner_reads():
        # The owner is inside the real refresh until the other process reports.
        nonlocal inode
        inode = lockfile.stat().st_ino
        parent.send('run')
        assert parent.poll(8), 'no result during the held lock'
        skipped = parent.recv()
        assert skipped == (contender.pid, (0, 0, 0), 0, 0, ('skipped_overlap', None))
        during.append(skipped)

    with parent:
        try:
            owner = _attempt(scratch, while_owner_reads)
            assert len(during) == 1 and owner[0] != during[0][0]
            receipt = api.LocalRepurchaseRefreshReceipt(
                'matched_offline', affected_months=('2026-01',),
                rows=(('2026-01', AggregateRatio(1, 1, Fraction(1))),),
            )
            assert owner[1] == (1, 1, 1) and owner[3:] == (2, ('ran_offline', receipt))
            parent.send('run')
            assert parent.poll(8), 'no result after release'
            after_release = parent.recv()
            assert after_release == (contender.pid, *owner[1:])
            assert lockfile.stat().st_ino == inode
            contender.join(8)
            assert contender.exitcode == 0
            print(f'owner={owner}; overlap={during[0]}; after_release={after_release}; same_inode={inode}')
        finally:
            # Reap only the child started by this test, including on assertion failure.
            if contender.is_alive():
                contender.terminate()
                contender.join(8)
            if not contender.is_alive():
                contender.close()


def test_repurchase_lock_preserves_failure_receipt_and_exceptions(tmp_path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    args = (_load(_example()), 'repurchase_30d', (), {}, {}, {})
    assert api.refresh_synthetic_monthly_repurchase_once(*args, scratch=scratch, mart_id=_MART) == (
        'ran_offline', api.refresh_synthetic_monthly_repurchase(*args),
    )

    def fail_read():
        raise RuntimeError('synthetic_payment_read_failed')

    # Unexpected input exceptions still propagate, and the scope can be used again.
    with pytest.raises(RuntimeError, match='^synthetic_payment_read_failed$'):
        _attempt(scratch, fail_read)
    assert _attempt(scratch)[4][1].status == 'matched_offline'

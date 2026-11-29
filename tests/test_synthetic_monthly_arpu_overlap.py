"""Exercise monthly ARPU overlap under the real local file lock."""
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from multiprocessing import get_context
from os import getpid

import pytest

from generalization.source_v2 import local_monthly_distinct_ratio as arpu
from generalization.source_v2.event_refresh_periods import DirectEventChange
from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from test_synthetic_sequential_monthly_arpu import _plan


_MONTH = date(2026, 2, 1)
_MART = "monthly_arpu"


class _ReadLog(dict):
    """Count month lookups and optionally synchronize from inside the real refresh."""

    def __init__(self, rows, on_read=None):
        super().__init__({_MONTH: rows})
        self.reads = []
        self.on_read = on_read

    def get(self, key, default=None):
        self.reads.append(key)
        if self.on_read is not None:
            self.on_read()
        return super().get(key, default)


def _inputs(on_revenue_read=None):
    plan = _plan(DirectEventChange("event", "added", None, datetime(2026, 2, 1, tzinfo=timezone.utc)))
    revenue = _ReadLog(((_MONTH, Decimal("4.10")), (date(2026, 2, 20), Decimal("0.05"))), on_revenue_read)
    users = _ReadLog(((_MONTH, "a"), (date(2026, 2, 2), "a"), (date(2026, 2, 20), "b")))
    return plan, revenue, users


def _attempt(scratch, on_revenue_read=None):
    plan, revenue, users = _inputs(on_revenue_read)
    result = arpu.refresh_synthetic_monthly_arpu_once(plan, revenue, users, scratch=scratch, mart_id=_MART)
    return getpid(), revenue.reads, users.reads, result


def _contend(channel, scratch):
    # Same fresh process attempts before and after the parent exits its lock.
    with channel:
        for _ in range(2):
            assert channel.poll(5) and channel.recv() == "run"
            channel.send(_attempt(scratch))


def test_other_process_skips_without_reads_and_reacquires_after_release(tmp_path):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    contender = ctx.Process(target=_contend, args=(child, scratch))
    contender.start()
    child.close()
    with parent:
        try:
            inside = []
            lock_file = scratch / f"{_MART}.lock"

            # Hold the actual ARPU refresh in its revenue lookup until the contender replies.
            def during_refresh():
                inode = lock_file.stat().st_ino
                parent.send("run")
                assert parent.poll(5), "contender did not report while owner held lock"
                skipped = parent.recv()
                assert skipped == (contender.pid, [], [], ("skipped_overlap", None))
                inside.append((inode, skipped))

            owner = _attempt(scratch, during_refresh)
            expected = ("ran_offline", (SyntheticMonthlyRatio(_MONTH, "computed", Decimal("4.15"), 2, Fraction(83, 40)),))
            assert owner == (getpid(), [_MONTH], [_MONTH], expected)
            inode, skipped = inside[0]
            assert owner[0] != skipped[0]
            parent.send("run")
            assert parent.poll(5), "contender did not report after release"
            reacquired = parent.recv()
            assert reacquired == (contender.pid, [_MONTH], [_MONTH], expected)
            assert lock_file.stat().st_ino == inode
            contender.join(5)
            assert contender.exitcode == 0
            print(f"owner={owner}; overlap={skipped}; after release={reacquired}; same lock inode={inode}")
        finally:
            # Reap the test-owned child on assertion failure as well as success.
            if contender.is_alive():
                contender.terminate()
                contender.join(5)
            if not contender.is_alive():
                contender.close()


def test_failed_plan_and_invalid_revenue_keep_original_contract(tmp_path):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    plan, revenue, users = _inputs()
    assert arpu.refresh_synthetic_monthly_arpu_once(
        replace(plan, status="failed"), revenue, users, scratch=scratch, mart_id=_MART,
    ) == ("ran_offline", None)
    assert revenue.reads == users.reads == []

    # Exceptions propagate; the same directory and mart remain usable afterwards.
    with pytest.raises(ValueError, match="synthetic_finite_revenue_required"):
        arpu.refresh_synthetic_monthly_arpu_once(
            plan, _ReadLog(((_MONTH, Decimal("NaN")),)), users, scratch=scratch, mart_id=_MART,
        )
    assert _attempt(scratch)[3][0] == "ran_offline"

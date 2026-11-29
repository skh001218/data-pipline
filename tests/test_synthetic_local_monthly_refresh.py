"""Verify additive monthly refresh against a full local rebuild of raw events."""
from dataclasses import replace
from datetime import datetime
import multiprocessing
import os

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_monthly_refresh as local
from generalization.source_v2.event_refresh_periods import DirectEventChange
from test_synthetic_monthly_additive import _MONTHLY


_NAME = "daily_event_totals"
_BEFORE = ("moved", "2026-01-31T23:59:59Z", 7)
_AFTER = ("moved", "2026-02-01T00:00:00Z", 7)
_JAN = ("jan", "2026-01-05T00:00:00Z", -2)
_FEB = ("feb", "2026-02-28T00:00:00Z", 11)
_DELETED = ("gone", "2026-03-15T00:00:00Z", 5)
_KEEP = ("keep", "2026-04-15T00:00:00Z", 13)
_UPDATED = (_AFTER, _JAN, _FEB, _KEEP)
_MOVE = DirectEventChange("moved", "modified", datetime.fromisoformat(_BEFORE[1]), datetime.fromisoformat(_AFTER[1]))
_DELETE = DirectEventChange("gone", "deleted", datetime.fromisoformat(_DELETED[1]), None)


def _refresh(config, prior, *, changes=(_MOVE, _DELETE), changed_keys=(), key_verified=True, name=_NAME, **lock_options):
    return local.refresh_synthetic_monthly_additive(
        config, name, _UPDATED, prior, events=tuple((row[0], "p", 1) for row in _UPDATED),
        versions=(("p", 1, None),), changes=changes, confirmed_event_times=(),
        changed_product_keys=changed_keys, key_verified=key_verified, **lock_options,
    )


def _values(rows):
    # Keep the exact month key, count and amount visible in test evidence.
    return tuple((row.month.isoformat(), row.event_count, row.amount_minor_sum) for row in rows)


def test_moves_and_deletes_with_full_month_inputs_and_full_comparison(monkeypatch):
    config = _load(_MONTHLY)
    summarize = local.summarize_synthetic_monthly_additive
    prior = summarize(config, _NAME, (_BEFORE, _JAN, _FEB, _DELETED, _KEEP))
    full = summarize(config, _NAME, _UPDATED)
    observed = []

    def capture(config, name, events):
        observed.append(tuple(row[0] for row in events))
        return summarize(config, name, events)

    monkeypatch.setattr(local, "summarize_synthetic_monthly_additive", capture)
    receipt = _refresh(config, prior)
    assert observed == [("moved", "jan", "feb"), ("moved", "jan", "feb", "keep")]
    assert receipt.status == "matched_offline" and receipt.publication_allowed is False
    assert tuple(month.isoformat() for month in receipt.affected_months) == (
        "2026-01-01", "2026-02-01", "2026-03-01",
    )
    assert _values(receipt.rows) == (("2026-01-01", 1, -2), ("2026-02-01", 2, 18), ("2026-04-01", 1, 13))
    assert receipt.rows == full and receipt.rows[-1] is prior[-1]
    print(f"month inputs={observed}; incremental=full={_values(receipt.rows)}; empty March removed")

    stale = (*prior[:-1], replace(prior[-1], amount_minor_sum=99))
    mismatch = _refresh(config, stale)
    assert (mismatch.status, mismatch.reasons, mismatch.rows) == (
        "mismatch_offline", ("full_recalculation_mismatch",), (),
    )
    print(f"mismatch: {mismatch.reasons}; rows={mismatch.rows}")


@pytest.mark.parametrize(("kwargs", "reason"), [
    ({"changes": (_MOVE, replace(_DELETE, before=None))}, "missing_event_timestamp"),
    ({"changed_keys": ("p",), "key_verified": False}, "path[0]:missing_key_proof"),
])
def test_plan_failure_skips_both_monthly_aggregates(monkeypatch, kwargs, reason):
    def forbidden(*args):
        pytest.fail("failed period plan reached aggregation")

    monkeypatch.setattr(local, "summarize_synthetic_monthly_additive", forbidden)
    receipt = _refresh(_load(_MONTHLY), (), **kwargs)
    assert (receipt.status, receipt.reasons, receipt.affected_months, receipt.rows) == (
        "failed_offline", (reason,), (), (),
    )
    print(f"plan failure: {reason}; aggregate calls=0; rows={receipt.rows}")



def _contend_monthly(channel, scratch, prior):
    # Count calls to the real monthly aggregate in a distinct spawned interpreter.
    summarize = local.summarize_synthetic_monthly_additive
    calls = []

    def counted(*args):
        calls.append(1)
        return summarize(*args)

    local.summarize_synthetic_monthly_additive = counted
    with channel:
        for _ in range(2):
            assert channel.poll(10) and channel.recv() == "run"
            calls.clear()
            result = _refresh(_load(_MONTHLY), prior, scratch=scratch)
            channel.send((os.getpid(), result.status, result.reasons, len(calls), _values(result.rows)))


def test_monthly_overlap_skips_before_aggregate_and_reacquires(tmp_path, monkeypatch):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    config = _load(_MONTHLY)
    summarize = local.summarize_synthetic_monthly_additive
    prior = summarize(config, _NAME, (_BEFORE, _JAN, _FEB, _DELETED, _KEEP))
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    contender = ctx.Process(target=_contend_monthly, args=(child, scratch, prior))
    contender.start()
    child.close()
    calls = []

    def run_contender():
        parent.send("run")
        assert parent.poll(10)
        pid, *result = parent.recv()
        assert pid == contender.pid and pid != os.getpid()
        print(f"contender pid={pid}: {result}")
        return result

    def observed(*args):
        calls.append(1)
        # Hold the first refresh inside its real aggregate while the contender attempts entry.
        if len(calls) == 1:
            assert run_contender() == ["skipped_overlap", ("same_mart_busy",), 0, ()]
        return summarize(*args)

    monkeypatch.setattr(local, "summarize_synthetic_monthly_additive", observed)
    try:
        first = _refresh(config, prior, scratch=scratch)
        assert first.status == "matched_offline" and len(calls) == 2
        print(f"owner pid={os.getpid()}: {first.status}; aggregate calls={len(calls)}; rows={_values(first.rows)}")
        (lock,) = scratch.iterdir()
        inode = lock.stat().st_ino
        assert run_contender() == ["matched_offline", (), 2, _values(first.rows)]
        assert lock.stat().st_ino == inode
        contender.join(10)
        assert contender.exitcode == 0
    finally:
        parent.close()
        if contender.is_alive():
            contender.terminate()
            contender.join(5)


def test_lock_name_uses_existing_declaration_without_treating_it_as_a_path(tmp_path):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    config = _load(_MONTHLY)
    name = "월별-합계"
    config["marts"][0]["name"] = name
    prior = local.summarize_synthetic_monthly_additive(config, name, (_BEFORE, _JAN, _FEB, _DELETED, _KEEP))
    rejected = _refresh(config, prior, name="undeclared", scratch=scratch)
    assert (rejected.status, rejected.reasons, rejected.rows) == (
        "failed_offline", ("aggregate_configuration_refused",), (),
    )
    assert not tuple(scratch.iterdir())
    accepted = _refresh(config, prior, name=name, scratch=scratch)
    assert accepted.status == "matched_offline"
    (lock,) = scratch.iterdir()
    assert name not in lock.name


def test_monthly_failure_preserves_caller_rows_for_next_refresh(tmp_path):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    config = _load(_MONTHLY)
    summarize = local.summarize_synthetic_monthly_additive
    initial = summarize(config, _NAME, (_BEFORE, _JAN, _FEB, _DELETED, _KEEP))

    def attempt(snapshot, prior_rows, changes):
        # Use the same private lock scope and explicit change evidence on each call.
        return local.refresh_synthetic_monthly_additive(
            config, _NAME, snapshot, prior_rows, scratch=scratch,
            events=tuple((row[0], "p", 1) for row in snapshot), versions=(),
            changes=changes, confirmed_event_times=(), changed_product_keys=(), key_verified=True,
        )

    first = attempt(_UPDATED, initial, (_MOVE, _DELETE))
    expected_first = (("2026-01-01", 1, -2), ("2026-02-01", 2, 18), ("2026-04-01", 1, 13))
    assert (first.status, first.reasons, _values(first.rows)) == ("matched_offline", (), expected_first)
    last_good = first.rows
    print(f"first: {first.status}; rows={_values(first.rows)}")

    # Change an undeclared April amount while planning a valid February-to-May move.
    relocated = (_AFTER[0], "2026-05-01T00:00:00Z", _AFTER[2])
    move_again = DirectEventChange(
        relocated[0], "modified", datetime.fromisoformat(_AFTER[1]), datetime.fromisoformat(relocated[1]),
    )
    failed = attempt((relocated, _JAN, _FEB, (_KEEP[0], _KEEP[1], 99)), last_good, (move_again,))
    assert (failed.status, failed.reasons, failed.rows) == (
        "mismatch_offline", ("full_recalculation_mismatch",), (),
    )
    assert last_good is first.rows and _values(last_good) == expected_first
    print(f"failed: {failed.status}; reasons={failed.reasons}; rows={failed.rows}; kept={_values(last_good)}")

    # Pass the caller's original accepted tuple, not the empty failure receipt.
    snapshot = (relocated, _JAN, _FEB, _KEEP)
    recovered = attempt(snapshot, last_good, (move_again,))
    assert (recovered.status, recovered.reasons) == ("matched_offline", ())
    assert recovered.rows == summarize(config, _NAME, snapshot)
    assert _values(recovered.rows) == (
        ("2026-01-01", 1, -2), ("2026-02-01", 1, 11), ("2026-04-01", 1, 13), ("2026-05-01", 1, 7),
    )
    assert recovered.rows[0] is last_good[0] and recovered.rows[2] is last_good[2]
    print(f"next: {recovered.status}; rows=full={_values(recovered.rows)}")

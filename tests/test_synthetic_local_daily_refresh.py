"""Verify the real daily splice, its independent rebuild, and the plan gate."""
from datetime import datetime
import multiprocessing
import os

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_daily_refresh as local
from generalization.source_v2.event_refresh_periods import DirectEventChange
from test_elp_mart_plan_daily_generation import SYNTHETIC


_DELETED = ("gone", "2026-01-31T23:59:59Z", 12)
_OLD = ("moved", "2026-02-01T23:59:59Z", 7)
_NEW = ("moved", "2026-02-02T00:00:00Z", 7)
_UNTOUCHED = ("keep", "2026-02-05T00:00:00Z", 4)
_UPDATED = (_NEW, _UNTOUCHED)
_EVENTS = (("moved", "p", 10), ("keep", "q", 12))
_CHANGES = (
    DirectEventChange("gone", "deleted", datetime.fromisoformat(_DELETED[1]), None),
    DirectEventChange("moved", "modified", datetime.fromisoformat(_OLD[1]), datetime.fromisoformat(_NEW[1])),
)


def _refresh(config, prior, *, changes=_CHANGES, versions=(("p", 20, None),), key_verified=True, **lock_options):
    return local.refresh_synthetic_daily(
        config, _UPDATED, prior, events=_EVENTS, versions=versions, changes=changes,
        confirmed_event_times=(), changed_product_keys=("p",), key_verified=key_verified, **lock_options,
    )


def test_refresh_drops_emptied_days_and_preserves_unrelated_rows(monkeypatch):
    config = _load(SYNTHETIC)
    prepare = local.prepare_daily_aggregate
    prior = prepare(config, "daily_event_totals", (_DELETED, _OLD, _UNTOUCHED)).rows
    calls = []

    def observed(config, name, raw):
        calls.append(raw)
        return prepare(config, name, raw)

    # Observe the actual aggregate inputs: only the comparison receives the full snapshot.
    monkeypatch.setattr(local, "prepare_daily_aggregate", observed)
    result = _refresh(config, prior)
    assert calls == [(_NEW,), _UPDATED]
    assert result.status == "matched_offline" and result.publication_allowed is False
    assert result.affected_days == ("2026-01-31", "2026-02-01", "2026-02-02")
    assert result.rows == (("2026-02-02", 1, 7), ("2026-02-05", 1, 4))
    assert result.rows[-1] == prior[-1]
    assert result.rows == prepare(config, "daily_event_totals", _UPDATED).rows
    print(f"affected={result.affected_days}; incremental=full={result.rows}; untouched={prior[-1]}")

    stale = (*prior[:-1], ("2026-02-05", 1, 99))
    mismatch = _refresh(config, stale)
    assert (mismatch.status, mismatch.reasons, mismatch.rows) == (
        "mismatch_offline", ("full_recalculation_mismatch",), (),
    )
    assert stale[-1] == ("2026-02-05", 1, 99)
    print(f"stale untouched row: {mismatch.reasons}; rows={mismatch.rows}")


@pytest.mark.parametrize(("options", "reason"), [
    ({"changes": (DirectEventChange("gone", "deleted", None, None), _CHANGES[1])}, "missing_event_timestamp"),
    ({"versions": ()}, "event_without_current_version"),
    ({"versions": (("p", 20, None), ("p", 30, None))}, "event_with_multiple_current_versions"),
    ({"key_verified": False}, "path[0]:missing_key_proof"),
])
def test_failed_plan_never_calls_aggregate(monkeypatch, options, reason):
    def forbidden(*args):
        pytest.fail("failed plan reached daily aggregate")

    monkeypatch.setattr(local, "prepare_daily_aggregate", forbidden)
    result = _refresh(_load(SYNTHETIC), (), **options)
    assert (result.status, result.reasons, result.affected_days, result.rows) == (
        "failed_offline", (reason,), (), (),
    )
    print(f"plan failure: {reason}; aggregate calls=0; rows={result.rows}")



def _contender(channel, scratch, prior):
    # Count real aggregate entries in a fresh interpreter, not in a forked mock.
    prepare = local.prepare_daily_aggregate
    calls = []

    def counted(*args):
        calls.append(1)
        return prepare(*args)

    local.prepare_daily_aggregate = counted
    with channel:
        for _ in range(2):
            assert channel.poll(10) and channel.recv() == "run"
            calls.clear()
            result = _refresh(_load(SYNTHETIC), prior, scratch=scratch)
            channel.send((os.getpid(), result.status, len(calls), result.rows))


def test_daily_refresh_skips_other_process_then_reacquires(tmp_path, monkeypatch):
    config = _load(SYNTHETIC)
    prepare = local.prepare_daily_aggregate
    prior = prepare(config, "daily_event_totals", (_DELETED, _OLD, _UNTOUCHED)).rows
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, tmp_path, prior))
    process.start()
    child.close()
    calls = []

    def observed(*args):
        calls.append(1)
        if len(calls) == 1:
            # This callback runs inside the first refresh's held lock.
            parent.send("run")
            assert parent.poll(10)
            pid, status, count, rows = parent.recv()
            assert pid != os.getpid()
            assert (status, count, rows) == ("skipped_overlap", 0, ())
            print(f"contender pid={pid}: {status}; aggregate calls={count}; rows={rows}")
        return prepare(*args)

    monkeypatch.setattr(local, "prepare_daily_aggregate", observed)
    try:
        first = _refresh(config, prior, scratch=tmp_path)
        assert first.status == "matched_offline" and len(calls) == 2
        print(f"owner pid={os.getpid()}: {first.status}; aggregate calls={len(calls)}")
        lock = tmp_path / "daily_event_totals.lock"
        initial = lock.stat()
        parent.send("run")
        assert parent.poll(10)
        pid, status, count, rows = parent.recv()
        assert pid == process.pid
        assert (status, count, rows) == ("matched_offline", 2, first.rows)
        assert lock.stat().st_ino == initial.st_ino
        print(f"after release pid={pid}: {status}; aggregate calls={count}; same lock inode")
        process.join(10)
        assert process.exitcode == 0
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(5)


def test_nonprivate_lock_root_fails_closed(tmp_path, monkeypatch):
    def forbidden(*args):
        pytest.fail("invalid lock scope reached aggregation")

    scope = tmp_path / "nonprivate"
    scope.mkdir()
    scope.chmod(0o755)
    monkeypatch.setattr(local, "prepare_daily_aggregate", forbidden)
    receipt = _refresh(_load(SYNTHETIC), (), scratch=scope)
    assert (receipt.status, receipt.reasons, receipt.rows) == (
        "failed_offline", ("synthetic_refresh_lock_unavailable",), (),
    )
    assert not tuple(scope.iterdir())

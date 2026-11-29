"""Exercise the composed refresh and reconciliation with real synthetic inputs."""
from collections.abc import Mapping
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from multiprocessing import get_context
from os import getpid

import pytest

from generalization.source_v2 import local_monthly_arpu_reconciliation as api
from generalization.source_v2.event_refresh_periods import DirectEventChange
from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.local_monthly_arpu_replacement import VerifiedMonthlyARPURecalculation
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_sequential_monthly_arpu import _plan


_JAN, _FEB, _MAR = (date(2026, m, 1) for m in (1, 2, 3))
_MART = "monthly_arpu"


class _Reads(Mapping):
    """Log month lookups and prohibit scans of unrelated reference data."""

    def __init__(self, values):
        self.values_by_month = values
        self.reads = []

    def __getitem__(self, key):
        self.reads.append(key)
        assert key != _MAR
        return self.values_by_month[key]

    def __iter__(self):
        raise AssertionError("unexpected scan")

    def __len__(self):
        return len(self.values_by_month)


def _changed_plan():
    # Exercise a plan that actually selects two months across a UTC boundary.
    return _plan(DirectEventChange("moved", "modified", datetime(2026, 1, 31, tzinfo=timezone.utc),
                                   datetime(2026, 2, 1, tzinfo=timezone.utc)))


def _hold_lock(channel, scratch):
    # Hold the existing lock until the parent completes the composed skipped call.
    def hold():
        channel.send(getpid())
        assert channel.poll(5) and channel.recv() == "release"

    with channel:
        assert run_synthetic_refresh_once(scratch, _MART, hold) == "ran_offline"


def test_no_result_or_overlap_reads_no_reference_and_preserves_refresh_exception(tmp_path, monkeypatch):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    calls = []
    reconcile = api.reconcile_synthetic_monthly_arpu

    def trace(*args):
        calls.append(args[0])
        return reconcile(*args)

    monkeypatch.setattr(api, "reconcile_synthetic_monthly_arpu", trace)
    inputs = tuple(_Reads({}) for _ in range(6))
    plan = _changed_plan()

    def invoke(selected_plan):
        return api.refresh_and_reconcile_synthetic_monthly_arpu(
            selected_plan, *inputs, scratch=scratch, mart_id=_MART,
        )

    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    owner = ctx.Process(target=_hold_lock, args=(child, scratch))
    owner.start()
    child.close()
    with parent:
        try:
            assert parent.poll(5)
            pid = parent.recv()
            assert pid == owner.pid and pid != getpid()
            skipped = invoke(plan)
            assert skipped == ("skipped_overlap", None)
            assert calls == [] and all(not data.reads for data in inputs)
            print(f"overlap owner={pid}, caller={getpid()}, result={skipped}, calls={len(calls)}, "
                  f"reads={[len(data.reads) for data in inputs]}")
            parent.send("release")
            owner.join(5)
            assert owner.exitcode == 0
        finally:
            if owner.is_alive():
                owner.terminate()
                owner.join(5)
            if not owner.is_alive():
                owner.close()

    refused = invoke(replace(plan, status="failed"))
    empty = invoke(replace(plan, month_aggregate=()))
    assert refused == empty == ("ran_offline", None)
    assert calls == [] and all(not data.reads for data in inputs)
    inputs[0].values_by_month[_JAN] = ((_JAN, Decimal("NaN")),)
    with pytest.raises(ValueError, match="^synthetic_finite_revenue_required$") as exc:
        invoke(plan)
    assert calls == [] and all(not data.reads for data in inputs[2:])
    print(f"refused={refused}; empty={empty}; error={exc.value}; calls={len(calls)}; "
          f"reference reads={[len(data.reads) for data in inputs[2:]]}")


def test_success_reconciles_only_refreshed_months_after_lock_release(tmp_path, monkeypatch):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    plan = _changed_plan()
    revenues = {_JAN: ((_JAN, Decimal("1.25")),), _FEB: ((_FEB, Decimal("1.25")),)}
    users = {_JAN: ((_JAN, "a"),), _FEB: ((_FEB, "a"),)}
    prior = {m: SyntheticMonthlyRatio(m, "computed", Decimal("7.50"), 1, Fraction(15, 2))
             for m in (_JAN, _FEB, _MAR)}
    before = tuple(prior.items())
    full = {m: SyntheticMonthlyRatio(m, "computed", Decimal("4.15"), 2, Fraction(83, 40))
            for m in (_JAN, _FEB)}
    scopes = {_JAN: UTCObservationRange(_JAN, _FEB), _FEB: UTCObservationRange(_FEB, _MAR)}
    inputs = tuple(_Reads(data) for data in (
        revenues, users, scopes, {**prior, **full}, scopes,
        {_JAN: VerifiedMonthlyARPURecalculation(full[_JAN], scopes[_JAN])},
    ))
    calls = []
    reconcile = api.reconcile_synthetic_monthly_arpu

    def trace(*args):
        # Prove the original lock is no longer held at the comparison boundary.
        assert run_synthetic_refresh_once(scratch, _MART, lambda: None) == "ran_offline"
        calls.append(args[0])
        return reconcile(*args)

    monkeypatch.setattr(api, "reconcile_synthetic_monthly_arpu", trace)
    status, result = api.refresh_and_reconcile_synthetic_monthly_arpu(plan, *inputs, scratch=scratch, mart_id=_MART)
    assert status == "ran_offline" and result is not None
    assert calls == [(_JAN, _FEB)]
    assert all(data.reads == [_JAN, _FEB] for data in inputs)
    assert result.mismatches == tuple((m, ("revenue", "users", "ratio")) for m in (_JAN, _FEB))
    assert len(result.candidates) == 1 and result.candidates[0] is full[_JAN]
    assert tuple(prior.items()) == before and all(prior[month] is row for month, row in before)
    print(f"normal calls={len(calls)}; months={calls[0]}; result={result}; retained={before}; same objects=True")

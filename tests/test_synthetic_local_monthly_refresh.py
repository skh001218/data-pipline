"""Verify additive monthly refresh against a full local rebuild of raw events."""
from dataclasses import replace
from datetime import datetime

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


def _refresh(config, prior, *, changes=(_MOVE, _DELETE), changed_keys=(), key_verified=True):
    return local.refresh_synthetic_monthly_additive(
        config, _NAME, _UPDATED, prior, events=tuple((row[0], "p", 1) for row in _UPDATED),
        versions=(("p", 1, None),), changes=changes, confirmed_event_times=(),
        changed_product_keys=changed_keys, key_verified=key_verified,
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

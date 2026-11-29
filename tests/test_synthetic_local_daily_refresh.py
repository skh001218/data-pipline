"""Verify the real daily splice, its independent rebuild, and the plan gate."""
from datetime import datetime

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


def _refresh(config, prior, *, changes=_CHANGES, versions=(("p", 20, None),), key_verified=True):
    return local.refresh_synthetic_daily(
        config, _UPDATED, prior, events=_EVENTS, versions=versions, changes=changes,
        confirmed_event_times=(), changed_product_keys=("p",), key_verified=key_verified,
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

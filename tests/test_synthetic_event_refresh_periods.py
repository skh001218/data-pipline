"""Verify UTC aggregate impact without inferring missing event evidence."""
from datetime import datetime

import pytest

from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods


_EVENTS = (("moved", "p", 4), ("new", "other", 5), ("affected", "p", 1), ("ignored", "other", 2))
_VERSIONS = (("p", 10, None),)


def _utc(value):
    return datetime.fromisoformat("2026-" + value + "Z")


_CHANGES = (
    DirectEventChange("moved", "modified", _utc("01-31T23:59:59"), _utc("02-01T00:00:00")),
    DirectEventChange("gone", "deleted", _utc("03-12T12:00:00"), None),
    DirectEventChange("new", "added", None, _utc("02-01T12:30:00")),
)
_CONFIRMED = (("affected", _utc("01-09T08:00:00")),)


def _plan(changes=_CHANGES, confirmed=_CONFIRMED, versions=_VERSIONS, *, key_verified=True):
    return plan_synthetic_event_refresh_periods(
        _EVENTS, versions, changes=changes, confirmed_event_times=confirmed,
        changed_product_keys=("p",), key_verified=key_verified,
    )


def test_confirmed_periods_include_both_images_and_deduplicate():
    # Modified and added share a UTC day; deleted has no current row.
    result = _plan()
    daily, monthly = (tuple((p.start.isoformat(), p.end_exclusive.isoformat()) for p in periods)
                      for periods in (result.day_aggregate, result.month_aggregate))
    assert (result.status, result.reasons, result.execution_ready) == ("ready_offline", (), False)
    assert daily == (("2026-01-09", "2026-01-10"), ("2026-01-31", "2026-02-01"),
                     ("2026-02-01", "2026-02-02"), ("2026-03-12", "2026-03-13"))
    assert monthly == (("2026-01-01", "2026-02-01"), ("2026-02-01", "2026-03-01"),
                       ("2026-03-01", "2026-04-01"))
    print(f"UTC days={daily}; months={monthly}; execution_ready=False")


@pytest.mark.parametrize(("changes", "confirmed", "versions", "proof", "status", "reason"), [
    ((DirectEventChange("moved", "modified", _CHANGES[0].before, None), *_CHANGES[1:]),
     _CONFIRMED, _VERSIONS, True, "unknown", "missing_event_timestamp"),
    ((_CHANGES[0], DirectEventChange("gone", "deleted", None, None), _CHANGES[2]),
     _CONFIRMED, _VERSIONS, True, "unknown", "missing_event_timestamp"),
    ((_CHANGES[0], _CHANGES[1], DirectEventChange("new", "added", None, None)),
     _CONFIRMED, _VERSIONS, True, "unknown", "missing_event_timestamp"),
    # Exercise an untyped caller that supplies an unsupported change kind.
    ((_CHANGES[0], _CHANGES[1], DirectEventChange("new", "other", None, _CHANGES[2].after)),  # pyright: ignore[reportArgumentType]
     _CONFIRMED, _VERSIONS, True, "reject", "invalid_event_change_kind"),
    (_CHANGES, (), _VERSIONS, True, "unknown", "missing_event_timestamp"),
    (_CHANGES, (("affected", datetime(2026, 1, 9)),), _VERSIONS, True, "reject", "utc_before_and_after_required"),
    (_CHANGES, _CONFIRMED, (), True, "reject", "event_without_current_version"),
    (_CHANGES, _CONFIRMED, (*_VERSIONS, ("p", 11, None)), True, "reject", "event_with_multiple_current_versions"),
    (_CHANGES, _CONFIRMED, _VERSIONS, False, "unknown", "path[0]:missing_key_proof"),
])
def test_missing_or_invalid_evidence_returns_neither_grain(changes, confirmed, versions, proof, status, reason):
    result = _plan(changes, confirmed, versions, key_verified=proof)
    assert (result.status, result.reasons, result.day_aggregate, result.month_aggregate) == (status, (reason,), (), ())
    assert result.execution_ready is False
    print(f"{status}: {reason}; days={result.day_aggregate}; months={result.month_aggregate}")

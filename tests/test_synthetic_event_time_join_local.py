"""Exercise the fixed local query and the all-or-nothing evidence gate together."""
import pytest

from generalization.source_v2 import event_time_join_local as local


_EVENTS = (("lower", "p", 10), ("boundary", "p", 20))
_OLD = ("p", 10, 20)
_NEW = ("p", 20, 30)


def test_local_join_returns_only_the_checked_half_open_rows(monkeypatch):
    check = local.plan_synthetic_event_time_join
    calls = []

    def record(ids, observations, **options):
        calls.append((ids, observations, options))
        return check(ids, observations, **options)

    # The verifier sees input order independently of the SQL result order.
    monkeypatch.setattr(local, "plan_synthetic_event_time_join", record)
    result = local.run_synthetic_event_time_join(_EVENTS, (_OLD, _NEW), key_verified=True)
    assert calls == [(("lower", "boundary"), (("boundary", True), ("lower", True)),
                      {"as_of": "event_time", "key_verified": True})]
    assert result.plan.status == "safe" and result.plan.execution_ready is False
    rows = [(r.event_id, r.event_ts, r.valid_from, r.valid_to) for r in result.rows]
    assert rows == [("boundary", 20, 20, 30), ("lower", 10, 10, 20)]
    print(f"local success: rows={rows}; execution_ready={result.plan.execution_ready}")


@pytest.mark.parametrize(("versions", "reason"), [
    ((_OLD,), "event_without_scd2_version"),
    ((_OLD, _NEW, ("p", 15, 25)), "event_with_multiple_scd2_versions"),
])
def test_mixed_valid_and_invalid_matches_return_no_rows(versions, reason):
    result = local.run_synthetic_event_time_join(_EVENTS, versions, key_verified=True)
    assert (result.plan.status, result.plan.reasons, result.rows) == ("reject", (reason,), ())
    assert result.plan.execution_ready is False
    print(f"local reject: {reason}; rows={result.rows}")


def test_unique_matches_do_not_supply_independent_key_proof():
    result = local.run_synthetic_event_time_join(_EVENTS, (_OLD, _NEW), key_verified=False)
    assert (result.plan.status, result.rows) == ("unknown", ())
    print(f"local without key proof: {result.plan.reasons}; rows={result.rows}")


@pytest.mark.parametrize(("events", "versions"), [
    (_EVENTS + (_EVENTS[0],), (_OLD, _NEW)),
    (_EVENTS, (("p", 20, 20),)),
    (_EVENTS * 129, (_OLD, _NEW)),
])
def test_invalid_fixture_does_not_open_sqlite(monkeypatch, events, versions):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid fixture attempted to open SQLite")

    monkeypatch.setattr(local.sqlite3, "connect", forbidden)
    with pytest.raises(ValueError, match="invalid_synthetic_event_time_fixture"):
        local.run_synthetic_event_time_join(events, versions, key_verified=True)

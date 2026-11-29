"""Exercise caller-owned result preservation through three locked daily refreshes."""
from datetime import datetime

from generalization.cli import _load
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange
from generalization.source_v2.local_daily_refresh import refresh_synthetic_daily
from test_elp_mart_plan_daily_generation import SYNTHETIC


def test_failed_refresh_preserves_last_success_for_next_verified_refresh(tmp_path):
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    config = _load(SYNTHETIC)
    original = ("moved", "2026-02-01T23:59:59Z", 7)
    moved = ("moved", "2026-02-02T00:00:00Z", 7)
    keep = ("keep", "2026-02-05T00:00:00Z", 4)
    initial = prepare_daily_aggregate(config, "daily_event_totals", (original, keep))
    assert initial.status == "ready_offline"

    def attempt(snapshot, prior_rows, event_id, before, after):
        # Each call gets explicit UTC images and the same private lock scope.
        return refresh_synthetic_daily(
            config, snapshot, prior_rows, scratch=scratch,
            events=(("moved", "p", 10), ("keep", "q", 12)), versions=(),
            changes=(DirectEventChange(event_id, "modified", datetime.fromisoformat(before),
                                      datetime.fromisoformat(after)),),
            confirmed_event_times=(), changed_product_keys=(), key_verified=True,
        )

    first = attempt((moved, keep), initial.rows, "moved", original[1], moved[1])
    first_expected = (("2026-02-02", 1, 7), ("2026-02-05", 1, 4))
    assert (first.status, first.reasons, first.affected_days, first.rows) == (
        "matched_offline", (), ("2026-02-01", "2026-02-02"), first_expected,
    )
    last_good = first.rows
    print(f"first: {first.status}; days={first.affected_days}; rows={first.rows}")

    # An undeclared change on the untouched day must fail the full rebuild comparison.
    bad_snapshot = (original, (keep[0], keep[1], 99))
    failed = attempt(bad_snapshot, last_good, "moved", moved[1], original[1])
    assert (failed.status, failed.reasons, failed.affected_days, failed.rows) == (
        "mismatch_offline", ("full_recalculation_mismatch",), first.affected_days, (),
    )
    assert last_good is first.rows and last_good == first_expected
    print(f"failed: {failed.status}; reasons={failed.reasons}; rows={failed.rows}; retained={last_good}")

    # The caller reuses its accepted rows, not the unsuccessful receipt or a disk checkpoint.
    relocated = (keep[0], "2026-02-02T18:00:00Z", keep[2])
    final_snapshot = (moved, relocated)
    final = attempt(final_snapshot, last_good, "keep", keep[1], relocated[1])
    full = prepare_daily_aggregate(config, "daily_event_totals", final_snapshot)
    assert (final.status, final.reasons, final.affected_days, full.status) == (
        "matched_offline", (), ("2026-02-02", "2026-02-05"), "ready_offline",
    )
    assert final.rows == full.rows == (("2026-02-02", 2, 11),)
    assert all(not receipt.publication_allowed and receipt.published_at is None
               for receipt in (first, failed, final))
    assert {entry.name for entry in scratch.iterdir()} == {"daily_event_totals.lock"}
    print(f"next: {final.status}; days={final.affected_days}; rows=full={final.rows}")

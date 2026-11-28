"""Prove one accepted→rejected→accepted sequence through the existing local refresh."""
from datetime import datetime

from generalization.cli import _load
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.local_daily_refresh import refresh_synthetic_daily
from test_synthetic_daily_aggregate import SYNTHETIC


def test_rejected_correction_preserves_last_success_until_next_verified_refresh(tmp_path):
    config = _load(SYNTHETIC)
    initial_events = (("moved", "2026-01-01T23:59:59Z", 125),
                      ("stays", "2026-01-02T01:00:00Z", 10),
                      ("untouched", "2026-01-03T01:00:00Z", 4))
    initial = prepare_daily_aggregate(config, "daily_event_totals", initial_events)
    assert initial.status == "ready_offline"

    def attempt(events, prior_rows, key, timestamp, second):
        # Explicit synthetic times; no real scheduler or publication clock is involved.
        return refresh_synthetic_daily(
            tmp_path, config, events, prior_rows, event_id=key, corrected_time=timestamp,
            arrived_at=datetime.fromisoformat(f"2026-01-05T01:00:{second:02d}Z"),
            ended_at=datetime.fromisoformat(f"2026-01-05T01:00:{second + 1:02d}Z"),
        )

    first = attempt(initial_events, initial.rows, "moved", "2026-01-02T00:00:00Z", 0)
    first_expected = (("2026-01-02", 2, 135), ("2026-01-03", 1, 4))
    assert (first.status, first.rows) == ("matched_offline", first_expected)
    accepted_events = (("moved", "2026-01-02T00:00:00Z", 125), *initial_events[1:])
    last_good = first.rows

    # Send an inconsistent input snapshot: the untouched day changed outside the declared correction.
    inconsistent = (*accepted_events[:2], ("untouched", "2026-01-03T01:00:00Z", 99))
    refused = attempt(inconsistent, last_good, "moved", "2026-01-01T23:59:59Z", 2)
    assert (refused.status, refused.reason, refused.rows) == (
        "mismatch_offline", "full_recalculation_mismatch", (),
    )
    assert last_good is first.rows and last_good == first_expected

    # Reuse the same accepted input and candidate, then rebuild the final snapshot from scratch.
    final = attempt(accepted_events, last_good, "stays", "2026-01-03T00:00:00Z", 4)
    final_events = (accepted_events[0], ("stays", "2026-01-03T00:00:00Z", 10), accepted_events[2])
    full = prepare_daily_aggregate(config, "daily_event_totals", final_events)
    assert (final.status, full.status) == ("matched_offline", "ready_offline")
    assert final.rows == full.rows == (("2026-01-02", 1, 125), ("2026-01-03", 2, 14))
    assert all(not receipt.publication_allowed and receipt.published_at is None
               for receipt in (first, refused, final))

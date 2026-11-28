"""Run one local correction through the existing refresh components."""
from datetime import datetime

from generalization.cli import _load
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.local_daily_refresh import refresh_synthetic_daily
from test_synthetic_daily_aggregate import SYNTHETIC


def test_local_refresh_records_match_and_mismatch_without_publishing(tmp_path):
    config = _load(SYNTHETIC)
    events = (("moved", "2026-01-01T23:59:59Z", 125),
              ("stays", "2026-01-02T01:00:00Z", 10),
              ("untouched", "2026-01-03T01:00:00Z", 4))
    prior = prepare_daily_aggregate(config, "daily_event_totals", events).rows
    request = dict(event_id="moved", corrected_time="2026-01-02T00:00:00Z",
                   arrived_at=datetime.fromisoformat("2026-01-05T01:00:00Z"),
                   ended_at=datetime.fromisoformat("2026-01-05T01:00:05Z"))

    matched = refresh_synthetic_daily(tmp_path, config, events, prior, **request)
    assert matched.status == "matched_offline" and matched.reason is None
    assert matched.affected_days == ("2026-01-01", "2026-01-02")
    assert matched.rows == (("2026-01-02", 2, 135), ("2026-01-03", 1, 4))
    assert matched.synthetic_arrival_to_end_us == 5_000_000
    assert matched.publication_allowed is False and matched.published_at is None

    # Stale untouched data survives the incremental splice but not the independent full rebuild.
    stale_prior = (*prior[:2], ("2026-01-03", 1, 99))
    rejected = refresh_synthetic_daily(tmp_path, config, events, stale_prior, **request)
    assert (rejected.status, rejected.reason, rejected.rows) == (
        "mismatch_offline", "full_recalculation_mismatch", (),
    )
    assert rejected.synthetic_arrival_to_end_us == matched.synthetic_arrival_to_end_us
    assert rejected.affected_days == matched.affected_days and rejected.published_at is None
    assert prior[-1] == ("2026-01-03", 1, 4) and stale_prior[-1] == ("2026-01-03", 1, 99)

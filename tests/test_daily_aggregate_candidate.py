"""Exercise the existing fixture through generation, SQL execution and the verdict."""
from dataclasses import replace

from generalization.source_v2 import daily_aggregate_candidate as candidate
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_synthetic_daily_aggregate_candidate_accepts_exact_rows_and_refuses_bad_sql_results(monkeypatch):
    config = _load(SYNTHETIC)
    # Reuse the published fixture scenario, with late-day and midnight events.
    fixture = (
        ("a", "2026-01-01T00:00:00Z", 125),
        ("b", "2026-01-01T23:59:59Z", -25),
        ("c", "2026-01-02T00:00:00Z", 10),
    )
    args = (config, "daily_event_totals", fixture)
    ready = candidate.prepare_daily_aggregate(*args)
    assert (ready.status, ready.reason, ready.rows, ready.publication_allowed) == (
        "ready_offline", None, (("2026-01-01", 2, 100), ("2026-01-02", 1, 10)), False,
    )

    # Inject two bad generated SELECTs, still executed by the actual SQLite runner.
    real_model = candidate.generate_daily_aggregate(config, "daily_event_totals")
    sql = real_model.sql.strip()
    for changed, reason in (
        (f"with results as ({sql}) select * from results union all select * from results", "duplicate_grain_key"),
        (sql.replace('sum("amount_minor")', 'sum("amount_minor") + 1'), "independent_aggregate_mismatch"),
    ):
        monkeypatch.setattr(candidate, "generate_daily_aggregate", lambda *_: replace(real_model, sql=changed))
        denied = candidate.prepare_daily_aggregate(*args)
        assert (denied.status, denied.reason, denied.rows, denied.publication_allowed) == (
            "failed_candidate", reason, (), False,
        )

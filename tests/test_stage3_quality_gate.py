"""Alf가 확정한 두 수치 차단을 실제 임시 lake 게시 전에 확인한다."""
from unittest.mock import Mock

import pytest

from ingest import silver, stage3_day_run as runner
from test_stage3_day_run import boundaries, DAY, END
from test_stage2_silver import bronze_row


@pytest.mark.parametrize("valid,bad,blocked", [(0, 0, True), (98, 2, True), (99, 1, False)])
def test_numeric_gate_prevents_any_publication(boundaries, monkeypatch, tmp_path, valid, bad, blocked):
    state, root, output = boundaries, tmp_path / "lake", tmp_path / "output"
    monkeypatch.setattr(runner, "_table_count", lambda *args, **kwargs: valid)
    rows = [bronze_row(i + 1, event_date=DAY, event_time="2019-10-02 01:02:03 UTC",
                      source_file_id=runner.SOURCE_FILE_ID,
                      event_type="view" if i < valid else "other") for i in range(valid + bad)]
    monkeypatch.setattr(silver, "read_bronze_day", lambda backend, **kw: silver.BronzeDay(
        runner.BRONZE_RUN, "fixture-bronze", runner.SOURCE_FILE_ID, DAY, len(rows), rows))
    result = runner.run_day(lake_root=root, output_dir=output / "numeric", run_id="numeric-fixture",
                            processed_date=DAY, range_end_date=END,
                            settings_provider=lambda: state.settings)
    report = result["silver"]["receipt"]["quality_gate"]
    assert report["status"] == ("hold" if blocked else "passed")
    assert report["bronze_rows"] == valid + bad
    assert report["silver_rows"] == valid
    assert report["quarantine_rows"] == bad
    assert "field_missing" in report and "previous_day_change_rate" in report
    if blocked:
        assert result["status"] == "hold"
        assert not state.schemas and not state.published and not state.dbt_calls
        assert all(x["status"] == "not_published" for x in result["silver"]["receipt"]["datasets"].values())
    else:
        assert result["status"] == "published"
        assert report["quarantine_rate"] == pytest.approx(0.01)

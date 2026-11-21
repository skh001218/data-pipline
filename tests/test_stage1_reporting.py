"""소유한 스냅샷 fixture의 보고·익명 집계·빈 gate 미리보기를 검증한다."""
import json

import pytest

from test_profiling import SOURCE, backend, event, local_lock_doubles, publish


def test_snapshot_report_keeps_provenance_and_observations_separate(backend, tmp_path):
    from ingest.stage1_reporting import write_profile_report

    publish(backend, "report-fixture", [
        event("2020-01-01 00:00:00 UTC", "novel", price="-5", user="fixture-private-one"),
        event("2020-01-01 00:00:01 UTC", "purchase", price="0", user="fixture-private-one"),
        event("2020-01-04 00:00:01 UTC", "purchase", price="Infinity", user="fixture-private-one", brand="new"),
        event("2020-02-01 00:00:00 UTC", "cart", price="20", user="fixture-private-two"),
    ])
    target = tmp_path / "caller-report.json"
    options = dict(expected_month="2020-01", workspace_run_id="report-work",
                   memory_limit_bytes=64 * 1024**2, max_spill_bytes=0, output_path=target)
    returned = write_profile_report(backend, SOURCE, **options)
    raw = target.read_text()
    report = json.loads(raw)
    assert report == returned
    assert "fixture-private-" not in raw
    assert report["source_file_id"] == SOURCE
    assert report["snapshot_run_id"] == "report-fixture"
    assert report["workspace_run_id"] == "report-work"
    assert report["expected_month"] == "2020-01"
    assert report["limits"] == {"memory_limit_bytes": 64 * 1024**2, "max_spill_bytes": 0}
    assert report["outside_expected_month"]["rows"] == 1
    assert {row["event_type"] for row in report["event_types"]} == {"novel", "purchase", "cart"}
    assert report["policy"] == dict.fromkeys(
        ("allowed_event_types", "price_extreme", "session_inactive_days_k", "rfm_f_boundaries"), "UNKNOWN"
    )
    assert report["price"]["zero_rows"] == report["price"]["negative_rows"] == 1
    assert report["price"]["nonpositive_rows"] == 2
    assert report["price"]["unparseable_rows"] == 1
    assert report["price"]["numeric"]["minimum"] == -5
    assert report["price"]["numeric"]["maximum"] == 20
    assert report["sessions"]["raw_id_reuse"]["multi_user_ids"] == 1
    assert report["sessions"]["duration_seconds"]["maximum"] == 259201
    assert report["sessions"]["max_inactive_utc_days"]["maximum"] == 2
    assert report["sessions"]["purchases"]["multi_purchase_sessions"]["purchase_rows"]["maximum"] == 2
    assert report["sessions"]["purchases"]["same_session"]["without_view_rows"] == 2
    assert report["product_attributes"]["brand"]["observed_value_changes"]["maximum"] == 2
    with pytest.raises(FileExistsError):
        write_profile_report(backend, SOURCE, **options)
    assert target.read_text() == raw


def test_gate_preview_contains_blank_result_and_provenance_fields():
    from ingest.stage1_reporting import render_gate_preview

    preview = render_gate_preview()
    assert "NOT_EVALUATED" in preview
    assert "| 실측값 |  |" in preview
    assert "| 기준값 |  |" in preview
    assert "| 출처 |  |" in preview
    assert "| 출처 run ID |  |" in preview
    assert "| 관측 종료 UTC |  |" in preview
    assert "PASS" not in preview

"""실제 public lake 게시·읽기와 DW 경계 대역으로 재게시 동등성을 확인한다."""
from unittest.mock import Mock

import pytest

from ingest import stage2_day_run as runner
from test_stage2_day_lake import lake, publish, BRONZE_RUN, DAY, READER, RUN, SOURCE
from ingest import stage2_day_lake


@pytest.mark.parametrize("difference", [None, "ids", "counts", "reasons"])
def test_republication_gate_before_any_dw(lake, monkeypatch, tmp_path, difference):
    """동일본은 prepare에 도달하고 각 필수 비교가 다르면 COPY/dbt 진입도 막는다."""
    backend, rows, _, _ = lake
    original = [dict(row) for row in rows]
    if difference == "ids":
        rows[2]["source_event_id"] = "f" * 64
    elif difference == "counts":
        rows.append(dict(rows[2], source_event_id="e" * 64))
    elif difference == "reasons":
        # 격리 ID·개수는 같고 분류 이유만 다른 원본을 기존 버전으로 고정한다.
        rows[-1]["event_time"] = "not-a-timestamp"
    publish(backend, run_id="prior-version", expected_input_count=len(rows))
    old_manifests = {}
    for dataset in ("silver_events", "quarantine_silver"):
        with backend.reading(READER, dataset, f"event_date={DAY}", verify=True) as (manifest, _):
            old_manifests[dataset] = manifest
    rows[:] = original

    def publish_new(*args, **kwargs):
        return stage2_day_lake.publish_silver_day(
            backend, reader_id=READER, source_file_id=SOURCE, expected_run_id=BRONZE_RUN,
            run_id=RUN, day=DAY, expected_input_count=6,
            equivalence_prior_run=kwargs["equivalence_prior_run"],
        )

    monkeypatch.setattr(runner, "_publish_silver", publish_new)
    monkeypatch.setattr(runner, "EXPECTED_INPUT_COUNT", 6)
    pg = Mock()
    # 실제 PG는 이번 fixture 범위 밖이며, gate를 통과한 정확 지점만 관측한다.
    pg.prepare.side_effect = runner._Hold("fixture_after_gate", RuntimeError())
    receipt = runner._new_receipt(RUN)
    runner._execute(pg, backend.root, RUN, tmp_path, receipt,
                    equivalence_prior_run="prior-version")

    gate = receipt["silver"]["receipt"]["equivalence"]
    assert receipt["status"] == "hold"
    assert receipt["silver"]["status"] == "published"
    assert gate["prior_run"] == "prior-version"
    assert gate["status"] == ("passed" if difference is None else "hold")
    checks = gate["datasets"]
    if difference == "ids":
        assert all(row["row_count_equal"] for row in checks.values())
        assert not checks["silver_events"]["source_event_id_set_equal"]
    elif difference == "counts":
        assert not checks["silver_events"]["row_count_equal"]
    elif difference == "reasons":
        assert all(row["row_count_equal"] and row["source_event_id_set_equal"] for row in checks.values())
        assert not checks["quarantine_silver"]["quarantine_reason_counts_equal"]
    if difference is None:
        pg.prepare.assert_called_once()
    else:
        pg.prepare.assert_not_called()
    pg.publish.assert_not_called()
    pg.cleanup.assert_not_called()
    # 전역 버전 삭제·이전본 채택 없이 두 버전이 모두 남아야 한다.
    for dataset in old_manifests:
        assert set(backend.list_versions(dataset, f"event_date={DAY}")) == {"prior-version", RUN}
        assert old_manifests[dataset].version == "prior-version"

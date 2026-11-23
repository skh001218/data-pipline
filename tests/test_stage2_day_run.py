"""DAY-A의 실패 경계를 DB와 lake 없이 검사한다."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ingest import stage2_day_run as day_run


@pytest.mark.parametrize("scenario", ["collision", "half_silver", "known_failure", "hold", "postcheck", "checkpoint"])
def test_day_failure_keeps_publication_boundaries(monkeypatch, tmp_path, scenario):
    pg = Mock()
    silver = SimpleNamespace(
        input_count=day_run.EXPECTED_INPUT_COUNT, retransmission_count=0,
        silver_count=day_run.EXPECTED_INPUT_COUNT, quarantine_count=0,
        quarantine_reason_counts={}, silver_rows=object(),
    )
    publish_silver = Mock(return_value={"silver": silver, "receipt": {"completed": True}})
    monkeypatch.setattr(day_run, "_publish_silver", publish_silver)
    receipt = day_run._new_receipt("day-a-unit")
    pg.publish.return_value = {"status": "published"}
    if scenario == "collision":
        pg.preflight.side_effect = ValueError()
    elif scenario == "half_silver":
        error = RuntimeError()
        error.receipt = {"silver_events": True, "quarantine_silver": False}
        publish_silver.side_effect = error
    elif scenario == "known_failure":
        pg.publish.return_value = {"status": "unpublished", "phase": "write", "error_type": "UniqueViolation"}
    elif scenario == "hold":
        pg.publish.return_value = {"status": "hold", "phase": "commit", "error_type": "OperationalError"}
    elif scenario == "postcheck":
        pg.verify_published.side_effect = RuntimeError()
    else:
        (tmp_path / "publication-check.json").write_bytes(b"prior evidence")

    day_run._execute(pg, tmp_path / "lake", "day-a-unit", tmp_path, receipt)

    if scenario == "collision":
        publish_silver.assert_not_called()
        pg.prepare.assert_not_called()
    else:
        assert publish_silver.call_args.kwargs["expected_input_count"] == day_run.EXPECTED_INPUT_COUNT
    if scenario == "half_silver":
        assert receipt["silver"]["receipt"] == error.receipt
        pg.prepare.assert_not_called()
    if scenario in {"known_failure", "hold", "postcheck", "checkpoint"}:
        pg.prepare.assert_called_once_with(silver.silver_rows, "day-a-unit", tmp_path)
        assert receipt["silver"]["status"] == "published"
    if scenario == "known_failure":
        assert receipt["status"] == "unpublished"
        pg.cleanup.assert_called_once()
        pg.verify_absence.assert_called_once_with(targets=True)
    else:
        pg.cleanup.assert_not_called()
    if scenario == "hold":
        assert receipt["status"] == "hold"
        pg.verify_absence.assert_not_called()
    if scenario == "postcheck":
        assert receipt["status"] == "published"
        assert receipt["post_commit_error_type"] == "RuntimeError"
    if scenario == "checkpoint":
        assert receipt["status"] == "published"
        assert receipt["post_commit_error_type"] == "FileExistsError"
        assert (tmp_path / "publication-check.json").read_bytes() == b"prior evidence"


def test_ambiguous_create_keeps_attempt_without_cleanup(monkeypatch, tmp_path):
    pg = Mock()
    monkeypatch.setattr(day_run, "_publish_silver", Mock(return_value={
        "silver": SimpleNamespace(
            input_count=day_run.EXPECTED_INPUT_COUNT, retransmission_count=0,
            silver_count=day_run.EXPECTED_INPUT_COUNT, quarantine_count=0,
            quarantine_reason_counts={}, silver_rows=(),
        ),
        "receipt": {},
    }))
    pg.prepare.side_effect = day_run._Hold("commit", RuntimeError())
    receipt = day_run._new_receipt("day-a-unit")
    day_run._execute(pg, tmp_path / "lake", "day-a-unit", tmp_path, receipt)
    assert receipt["status"] == "hold"
    assert receipt["error_type"] == "RuntimeError"
    pg.publish.assert_not_called()
    pg.cleanup.assert_not_called()
    pg.verify_absence.assert_not_called()


def test_dbt_named_summary_rejects_noop_skip_and_wrong_count():
    for suffix in (
        "PASS=84 WARN=0 ERROR=0 SKIP=0 NO-OP=1 TOTAL=85",
        "PASS=84 WARN=0 ERROR=0 SKIP=1 NO-OP=0 TOTAL=85",
        "PASS=84 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=84",
    ):
        counters = day_run._summary("Done. " + suffix)
        assert not day_run._summary_passed(counters, 85)
    assert day_run._summary_passed(
        day_run._summary("Done. PASS=85 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=85"), 85,
    )


@pytest.mark.parametrize("failure", ["commit", "rollback"])
def test_write_response_uncertainty_is_hold(failure):
    from psycopg.pq import PipelineStatus, TransactionStatus

    cursor = Mock()
    connection = Mock(closed=False)
    connection.cursor.return_value.__enter__ = Mock(return_value=cursor)
    connection.cursor.return_value.__exit__ = Mock(return_value=False)
    connection.info = SimpleNamespace(
        transaction_status=TransactionStatus.IDLE, pipeline_status=PipelineStatus.OFF,
    )
    original = ConnectionError("mock: response lost")

    def execute(statement, **kwargs):
        connection.info.transaction_status = TransactionStatus.INTRANS
        if statement == "COMMIT":
            raise original

    cursor.execute.side_effect = execute
    connection.rollback.side_effect = ConnectionError
    with pytest.raises(day_run._Hold) as caught:
        with day_run._write_transaction(connection):
            if failure == "rollback":
                raise original
    assert caught.value.error is original
    assert caught.value.phase == failure
    if failure == "commit":
        connection.rollback.assert_not_called()
    else:
        connection.rollback.assert_called_once()


def test_dbt_result_requires_exact_model_nodes_and_success():
    from ingest.pg_publish import _INSERT_ORDER

    events = [
        {
            "info": {"name": "LogModelResult", "level": "info"},
            "data": {
                "node_info": {"unique_id": f"model.stage2_v1.{table}", "node_status": "success"},
                "status": "SELECT 1",
            },
        }
        for table in _INSERT_ORDER
    ]
    summary = {
        "info": {
            "name": "StatsLine", "level": "info",
            "msg": "Done. PASS=14 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=14",
        },
    }

    def parse(rows):
        stdout = "\n".join(json.dumps(event) for event in [*rows, summary]).encode()
        return day_run._dbt_results(stdout, b"", "run")

    assert parse(events)["passed"]
    assert not parse(events[1:])["passed"]
    events[0]["info"]["level"] = "warn"
    assert not parse(events)["passed"]


# DAY-B의 실제 로컬 게시 경로를 사용하고 PG 접속·잠금·bronze reader만 대역으로 둔다.
from test_stage2_day_lake import lake as integration_lake


def test_day_a_b_publish_boundary_uses_owned_lock_connection(integration_lake, monkeypatch):
    import psycopg
    from ingest import stage2_day_lake
    from test_stage2_day_lake import BRONZE_RUN, DAY, READER, RUN, SOURCE

    backend, _, calls, held = integration_lake
    lock_connection = backend.lock_connection
    active = []
    events = []

    class DedicatedLockConnection:
        def __enter__(self):
            active.append(True)
            return lock_connection

        def __exit__(self, *error):
            active.pop()
            events.append("closed")

    def connect(**settings):
        assert settings["autocommit"] is True
        events.append("connected")
        return DedicatedLockConnection()

    def make_backend(root, *, policy, lock_connection):
        assert active and lock_connection is backend.lock_connection
        assert root == backend.root
        events.append("backend_bound")
        return backend

    monkeypatch.setattr(psycopg, "connect", connect)
    monkeypatch.setattr(stage2_day_lake, "SilverDayBackend", make_backend)
    result = day_run._publish_silver(
        backend.root, settings={}, reader_id=READER, source_file_id=SOURCE,
        expected_run_id=BRONZE_RUN, run_id=RUN, day=DAY, expected_input_count=6,
    )
    assert result["receipt"]["stage"] == "complete"
    assert result["receipt"]["counts"] == {
        "input": 6, "silver": 4, "quarantine": 1, "retransmission": 1,
    }
    assert all(value["verified"] for value in result["receipt"]["datasets"].values())
    assert len(calls) == 1 and not held and not active
    assert events == ["connected", "backend_bound", "closed"]

"""검증된 합성 후보의 원자 게시 코어만 시험한다. dbt 모델과 후보 재계산은 후속 범위다."""

import json
import os

import pytest

from stage2_publish_fixture import PublishFixture, _columns, _replacement, connect_fixture


class InjectedBeforeCommitError(RuntimeError):
    """트랜잭션 내부의 변경을 확인한 직후 발생시키는 시험 오류."""


class InjectedAfterCommitError(RuntimeError):
    """커밋 확인 뒤 발생시키는 후처리 시험 오류."""


def test_publish_fixture_requires_real_origin():
    """출처 계약의 팩트와 마트에 필요한 열과 값을 검사한다."""
    expected_tables = {
        "fct_events",
        "fct_sessions",
        "fct_orders",
        "fct_order_items",
        "mart_daily_kpi",
        "mart_funnel_reach",
        "mart_funnel_ordered",
    }
    rows = _replacement("candidate")
    for table in sorted(expected_tables):
        columns = _columns(table)
        assert ("data_origin", "text") in columns, table
        origin = columns.index(("data_origin", "text"))
        assert rows[table] and all(row[origin] == "real" for row in rows[table]), table


def test_stage2_publish_pg(tmp_path, monkeypatch):
    if os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1":
        pytest.skip("PostgreSQL fixture 실행에는 ELP_STAGE2_RUN_PG_FIXTURE=1이 필요합니다")

    connection = None
    fixture = None
    failure = None
    cleanup = "접속 전"
    phase = "코어 가져오기"
    receipt = {"runs": {}}
    try:
        from ingest import pg_publish

        phase = "fixture 접속 및 인증 확인"
        connection = connect_fixture()
        fixture = PublishFixture(connection)
        phase = "합성 게시본 준비"
        target = fixture.prepare_target()
        initial, expected, first_backup, replay_backup = fixture.expected_rows()

        phase = "첫 게시"
        candidate, previous = fixture.prepare_run("candidate")
        assert fixture.snapshot(target) == initial
        first = fixture.publish(pg_publish.publish_fixture_candidate, candidate, target, previous)
        receipt["runs"]["publish"] = first
        assert first["status"] == "published"
        assert fixture.snapshot(target) == expected
        assert fixture.snapshot(previous) == first_backup

        phase = "같은 D 명시 재게시 및 커밋 후 실패"
        replay_candidate, replay_previous = fixture.prepare_run("candidate")

        def fail_after_commit(_connection):
            raise InjectedAfterCommitError

        with monkeypatch.context() as hooks:
            hooks.setattr(pg_publish, "_after_commit", fail_after_commit)
            replay = fixture.publish(
                pg_publish.publish_fixture_candidate, replay_candidate, target, replay_previous,
            )
        receipt["runs"]["replay"] = replay
        assert replay["status"] == "published"
        assert replay["post_commit_error_type"] == InjectedAfterCommitError.__name__
        assert fixture.snapshot(target) == expected
        assert fixture.snapshot(previous) == first_backup
        assert fixture.snapshot(replay_previous) == replay_backup

        phase = "트랜잭션 내부 변경 확인 및 롤백"
        failing_candidate, failing_previous = fixture.prepare_run("failing")
        injection_reached = False

        def fail_before_commit(active_connection):
            nonlocal injection_reached
            assert active_connection is connection
            assert fixture.read_rows(target)["session_index"] != expected["session_index"]
            assert fixture.read_rows(failing_previous) == replay_backup
            injection_reached = True
            raise InjectedBeforeCommitError

        with monkeypatch.context() as hooks:
            hooks.setattr(pg_publish, "_before_commit", fail_before_commit)
            failed = fixture.publish(
                pg_publish.publish_fixture_candidate, failing_candidate, target, failing_previous,
            )
        receipt["runs"]["rollback"] = failed
        assert failed["status"] == "unpublished"
        assert failed["error_type"] == InjectedBeforeCommitError.__name__
        assert injection_reached
        assert fixture.snapshot(target) == expected
        assert fixture.snapshot(previous) == first_backup
        assert fixture.snapshot(replay_previous) == replay_backup
        assert fixture.relation_names(failing_previous) == set()
    except Exception as error:
        failure = {"phase": phase, "error_type": type(error).__name__}
    finally:
        if fixture is not None:
            receipt["created_schemas"] = fixture.created_schemas
            receipt["attempted_schemas"] = fixture.attempted_schemas
            cleanup = "스키마 보존"
            if fixture.can_cleanup:
                try:
                    fixture.cleanup()
                    cleanup = "정리 및 부재 확인"
                except Exception as error:
                    receipt["cleanup_error_type"] = type(error).__name__
        if connection is not None:
            try:
                connection.close()
            except Exception as error:
                receipt["close_error_type"] = type(error).__name__
        receipt["cleanup"] = cleanup
        receipt["failure"] = failure
        try:
            (tmp_path / "publish-fixture-receipt.json").write_text(
                json.dumps(receipt, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
            )
        except OSError as error:
            receipt["receipt_error_type"] = type(error).__name__

    if failure or any(key.endswith("_error_type") for key in receipt):
        errors = {key: value for key, value in receipt.items() if key.endswith("_error_type")}
        pytest.fail(f"게시 fixture {failure or phase} / {cleanup} / {errors}", pytrace=False)

"""기획서 4.4의 B 상태 전이를 게시 실패와 동일 D 명시 재게시로 검증한다."""

from decimal import Decimal
from hashlib import sha256
import json
import os

import pytest


def _snapshot_sha(snapshot):
    """전체 행 대조에 사용한 스냅샷의 지문을 영수증에 남긴다."""
    return sha256(json.dumps(snapshot, sort_keys=True, default=str).encode()).hexdigest()


def _b_status(connection, schema):
    """호출자의 트랜잭션에서 B의 팩트와 인덱스 상태를 각각 조회한다."""
    from psycopg import sql
    from test_stage2_publish_recompute_pg import _B

    return {
        table: [row[0] for row in connection.execute(
            sql.SQL("SELECT {} FROM {} WHERE session_key = %s").format(
                sql.Identifier(column), sql.Identifier(schema, table),
            ), (_B,),
        ).fetchall()]
        for table, column in (("fct_sessions", "session_status"), ("session_index", "status"))
    }


def _assert_replayed_marts(fixture, target, first_day, day, evidence):
    """두 귀속일의 KPI와 두 퍼널을 합성 입력의 고정값으로 대조한다."""
    from test_stage2_publish_recompute_pg import _CATEGORY, _PURCHASE_B, _REVENUE

    kpi = fixture.rows(
        target, "mart_daily_kpi",
        "session_start_date, session_scope, active_users, sessions, orders, approx_revenue",
    )
    evidence["mart_daily_kpi"] = kpi
    assert sorted(kpi) == [
        (first_day, "all_states", 2, 2, 2, _REVENUE),
        (first_day, "final", 1, 1, 1, _PURCHASE_B),
        (day, "all_states", 1, 1, 1, Decimal("9.75")),
        (day, "final", 0, 0, 0, None),
    ]
    # 순서형은 세션×상품 단위라 A의 다음 날 새 상품 조회까지 첫날 귀속 조회가 3건이다.
    for table, columns, first_counts, day_counts in (
        ("mart_funnel_reach", "view_sessions, cart_sessions, purchase_sessions", (2, 2, 2), (0, 0, 1)),
        ("mart_funnel_ordered", "view_reach, cart_reach, purchase_reach", (3, 2, 2), (0, 0, 0)),
    ):
        rows = fixture.rows(target, table, f"session_start_date, category_key, session_scope, {columns}")
        evidence[table] = rows
        assert sorted(rows) == [
            (first_day, _CATEGORY, "all_states", *first_counts),
            (first_day, _CATEGORY, "final", 1, 1, 1),
            (day, _CATEGORY, "all_states", *day_counts),
            (day, _CATEGORY, "final", 0, 0, 0),
        ]


class InjectedStateBeforeCommitError(RuntimeError):
    """활성 게시 트랜잭션에서 B의 final을 읽은 직후 주입하는 예외."""


def _state_fail_replay(fixture, monkeypatch, receipt):
    """첫날 백업을 보존하면서 같은 D 후보에 대해 실패와 명시 재게시를 각각 한 번 호출한다."""
    from psycopg.pq import TransactionStatus

    from ingest import pg_publish
    from stage2_publish_recompute_fixture import _SOURCE
    from test_stage2_publish_recompute_pg import _A, _B, _C, _assert_day_one, _silver_rows

    connection = fixture.connection
    first_day, day, end, first_rows, day_rows, _, _ = _silver_rows()
    receipt["phase"] = "첫날 게시와 보존용 백업"
    fixture.prepare_empty_target(first_day, end, first_rows)
    target = fixture.target
    _, first_candidate, _, first_previous = fixture.build("first", first_day, end, first_rows)
    fixture.publish_run("first", first_candidate, first_previous)
    _assert_day_one(fixture, target, first_day, status="open")
    before = fixture.snapshot(target)

    # 첫날 후보를 재사용해 대상과 별개의 비어 있지 않은 백업을 만든다.
    prior_previous = fixture._create_schema("first_republish.previous")
    fixture.publish_run("first_republish", first_candidate, prior_previous)
    prior_backup = fixture.snapshot(prior_previous)
    assert fixture.snapshot(target) == prior_backup == before

    receipt["phase"] = "D 후보 및 고정 입력 확인"
    scope, candidate, composite, previous = fixture.build("state_d", day, end, day_rows)
    assert {row["session_key"] for row in day_rows} == {_A, _C}
    assert set(fixture.rows(scope.work_schema, scope.affected_sessions_table)) == {(_A,), (_B,), (_C,)}
    affected_dates = sorted(fixture.rows(scope.work_schema, scope.affected_dates_table))
    assert affected_dates == [(first_day,), (day,)]

    candidate_rows = fixture.snapshot(candidate)
    replace_keys = sorted(fixture.rows(candidate, "replace_keys"))
    for table in ("fct_sessions", "session_index"):
        assert (table, _B) in replace_keys
    staged_rows = sorted(fixture.rows(scope.work_schema, _SOURCE), key=repr)
    assert len(staged_rows) == len(day_rows)
    prospective = fixture.snapshot(composite)
    with connection.transaction():
        target_status = _b_status(connection, target)
        candidate_status = _b_status(connection, candidate)
    open_status = {"fct_sessions": ["open"], "session_index": ["open"]}
    final_status = {"fct_sessions": ["final"], "session_index": ["final"]}
    assert target_status == open_status
    assert candidate_status == final_status
    assert fixture.snapshot(target) == before
    assert fixture.relation_names(previous) == set()
    receipt["prepared"] = {
        "D": day.isoformat(), "session_key": _B,
        "affected_dates": [date.isoformat() for (date,) in affected_dates],
        "work_schema": scope.work_schema,
        "publication_kwargs": {
            "candidate_schema": candidate, "target_schema": target, "previous_schema": previous,
            "created_schemas": dict(fixture.created_schemas),
        },
        "preserved_previous_schema": prior_previous,
        "target_sha256": _snapshot_sha(before),
        "preserved_previous_sha256": _snapshot_sha(prior_backup),
        "preserved_previous_index_rows": len(prior_backup["session_index"]),
        "candidate_sha256": _snapshot_sha({**candidate_rows, "replace_keys": replace_keys}),
        "staged_input_sha256": _snapshot_sha(staged_rows),
        "target_status": target_status, "candidate_status": candidate_status,
    }

    receipt["phase"] = "COMMIT 전 실패와 롤백"
    failed_evidence = receipt["failure_attempt"] = {"before_commit": []}

    def fail_before_commit(active_connection):
        """같은 활성 트랜잭션의 실제 target에서 final을 읽은 뒤 실패를 주입한다."""
        assert active_connection is connection
        assert active_connection.info.transaction_status == TransactionStatus.INTRANS
        observed = _b_status(active_connection, target)
        backed_up = _b_status(active_connection, previous)
        failed_evidence["before_commit"].append({
            "transaction_status": active_connection.info.transaction_status.name,
            "target_status": observed, "previous_status": backed_up,
        })
        assert observed == final_status
        assert backed_up == open_status
        raise InjectedStateBeforeCommitError

    with monkeypatch.context() as hooks:
        hooks.setattr(pg_publish, "_before_commit", fail_before_commit)
        failed_evidence["result"] = fixture.publish(
            pg_publish.publish_fixture_candidate, candidate, target, previous,
        )
    failed_evidence["connection_idle"] = (
        not connection.closed and connection.info.transaction_status == TransactionStatus.IDLE
    )
    assert failed_evidence["result"] == {
        "status": "unpublished", "phase": "before_commit", "error_type": InjectedStateBeforeCommitError.__name__,
    }
    assert failed_evidence["connection_idle"]
    assert len(failed_evidence["before_commit"]) == 1

    after_failure = fixture.snapshot(target)
    with connection.transaction():
        failed_evidence["target_status_after_rollback"] = _b_status(connection, target)
    failed_evidence.update(
        target_14_equal=after_failure == before,
        affected_date_marts_equal=all(
            after_failure[table] == rows for table, rows in before.items() if table.startswith("mart_")
        ),
        preserved_previous_equal=fixture.snapshot(prior_previous) == prior_backup,
        replay_previous_empty=fixture.relation_names(previous) == set(),
        candidate_equal=(
            fixture.snapshot(candidate) == candidate_rows
            and sorted(fixture.rows(candidate, "replace_keys")) == replace_keys
        ),
        input_equal=sorted(fixture.rows(scope.work_schema, _SOURCE), key=repr) == staged_rows,
    )
    assert failed_evidence["target_status_after_rollback"] == open_status
    assert failed_evidence["target_14_equal"] and failed_evidence["affected_date_marts_equal"]
    assert failed_evidence["preserved_previous_equal"] and failed_evidence["replay_previous_empty"]
    assert failed_evidence["candidate_equal"] and failed_evidence["input_equal"]

    receipt["phase"] = "동일 D 명시 재게시"
    replay = receipt["explicit_replay"] = {}
    # 실패 호출에서 비어 있는 상태로 복구된 previous와 고정 후보를 그대로 한 번 전달한다.
    replay["result"] = fixture.publish(pg_publish.publish_fixture_candidate, candidate, target, previous)
    assert replay["result"] == {"status": "published"}
    replay["target_14_equals_prepared_composite"] = fixture.snapshot(target) == prospective
    replay["preserved_previous_equal"] = fixture.snapshot(prior_previous) == prior_backup
    replay["candidate_equal"] = (
        fixture.snapshot(candidate) == candidate_rows
        and sorted(fixture.rows(candidate, "replace_keys")) == replace_keys
    )
    replay["input_equal"] = sorted(fixture.rows(scope.work_schema, _SOURCE), key=repr) == staged_rows
    with connection.transaction():
        replay["target_status"] = _b_status(connection, target)
        replay["replay_previous_status"] = _b_status(connection, previous)
    assert replay["target_14_equals_prepared_composite"] and replay["preserved_previous_equal"]
    assert replay["candidate_equal"] and replay["input_equal"]
    assert replay["target_status"] == final_status and replay["replay_previous_status"] == open_status
    _assert_replayed_marts(fixture, target, first_day, day, replay)
    receipt["phase"] = "관측 완료"


def test_stage2_state_fail_replay_pg(tmp_path, monkeypatch):
    """기존 opt-in이 주입된 경우에만 준비, 원자 게시, 소유 정리와 별도 부재 확인을 한다."""
    if os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1":
        pytest.skip("PostgreSQL fixture에는 부모의 ELP_STAGE2_RUN_PG_FIXTURE=1 주입이 필요합니다")

    from stage2_publish_fixture import _SCHEMA_IDENTITY, connect_fixture
    from stage2_publish_recompute_fixture import RecomputeFixture

    fixture = connection = None
    receipt = {"phase": "접속", "cleanup": "접속 전", "exact_absence_readonly": None}
    try:
        connection = connect_fixture()
        fixture = RecomputeFixture(connection, tmp_path)
        _state_fail_replay(fixture, monkeypatch, receipt)
    except Exception as error:
        trace = error.__traceback__
        while trace.tb_next is not None:
            trace = trace.tb_next
        receipt["failure"] = {
            "phase": receipt["phase"], "error_type": type(error).__name__,
            "file": os.path.basename(trace.tb_frame.f_code.co_filename), "line": trace.tb_lineno,
        }
    finally:
        if fixture is not None:
            receipt.update(
                setup_runs=fixture.runs, created_schemas=fixture.created_schemas,
                attempted_schemas=fixture.attempted_schemas, cleanup="스키마 보존",
            )
            if fixture.can_cleanup:
                try:
                    fixture.cleanup()
                    receipt["cleanup"] = "소유 확인 및 RESTRICT 정리"
                except Exception as error:
                    receipt["cleanup_error_type"] = type(error).__name__
        if connection is not None:
            try:
                connection.close()
            except Exception as error:
                receipt["close_error_type"] = type(error).__name__
        if receipt["cleanup"] == "소유 확인 및 RESTRICT 정리" and fixture.created_schemas:
            try:
                # 정리 트랜잭션과 별개의 읽기 전용 트랜잭션에서 정확한 생성 이름만 확인한다.
                with connect_fixture() as readback:
                    readback.read_only = True
                    with readback.transaction():
                        assert readback.execute("SHOW transaction_read_only").fetchone() == ("on",)
                        remaining = [
                            schema for schema in fixture.created_schemas
                            if readback.execute(_SCHEMA_IDENTITY, (schema,)).fetchone() is not None
                        ]
                        receipt["exact_absence_readonly"] = {
                            "checked_names": list(fixture.created_schemas), "remaining_names": remaining,
                        }
                        assert not remaining
            except Exception as error:
                receipt["readback_error_type"] = type(error).__name__
        try:
            with (tmp_path / "state-fail-replay-receipt.json").open("x", encoding="utf-8") as output:
                json.dump(receipt, output, ensure_ascii=False, indent=2, default=str)
                output.write("\n")
        except OSError as error:
            receipt["receipt_error_type"] = type(error).__name__

    if "failure" in receipt or any(key.endswith("_error_type") for key in receipt):
        pytest.fail(f"P7-F1 fixture 실패 {receipt}", pytrace=False)

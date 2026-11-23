"""다음 D의 등록 증분 게시, 명시 재게시와 롤백을 단일 합성 노드로 확인한다."""

import json
import os
from uuid import uuid4

import pytest


class _BeforeCommitFailure(RuntimeError):
    """활성 트랜잭션의 변경을 관측한 뒤 발생시키는 오류다."""


def _incremental(fixture, monkeypatch, receipt):
    from psycopg.pq import TransactionStatus

    from ingest import pg_incremental_publish
    from ingest.registered_candidate import publish_tested_candidate
    from stage2_publish_recompute_fixture import _SOURCE
    from test_stage2_publish_recompute_pg import _A, _B, _C, _silver_rows
    from test_stage2_state_fail_replay_pg import _assert_replayed_marts

    connection = fixture.connection
    first_day, day, end, first_rows, next_rows, _, _ = _silver_rows()
    receipt["단계"] = "14개 후보 첫 게시"
    fixture.baseline(first_day, end, first_rows)
    baseline = fixture.target_snapshot()
    birth = fixture.registry()

    receipt["단계"] = "합성 검사 실패 시 게시 차단"
    rejected = fixture.build_registered("검사 실패", day, end, next_rows, fail_gate=True)
    unused_previous = fixture.new_name("검사 실패 previous")
    with pytest.raises(ValueError, match="dbt 합성 검사"):
        publish_tested_candidate(
            connection, rejected, previous_schema=unused_previous, created_schemas=fixture.created_schemas,
            expected_owner=connection.info.user, run_id=uuid4().hex, target_aliases=fixture.targets,
        )
    fixture.assert_absent(unused_previous)
    assert fixture.target_snapshot() == baseline and fixture.registry() == birth
    receipt["검사 실패"]["미게시 확인"] = True

    receipt["단계"] = "다음 D 게시"
    tested = fixture.build_registered("다음 D", day, end, next_rows)
    build = receipt["다음 D"]
    assert set(build["영향일"]) == {(first_day,), (day,)}
    source_before = sorted(fixture.rows(build["source"], _SOURCE), key=repr)
    candidate_before = fixture.snapshot(tested.schema)
    keys_before = sorted(fixture.rows(tested.schema, "replace_keys"))
    prospective = fixture.snapshot(tested.composite_schema)

    previous = fixture.new_name("첫 증분 previous")
    first_run_id = uuid4().hex
    result = fixture.publish(tested, previous, first_run_id)
    assert result["status"] == "published" and "post_commit_error_type" not in result
    live = fixture.target_snapshot()
    assert live == prospective and live != baseline
    previous_rows = fixture.snapshot(previous)
    assert previous_rows["session_index"] == baseline["session_index"]
    assert previous_rows["mart_daily_kpi"] == baseline["mart_daily_kpi"]
    assert fixture.registry() == {**birth, previous: first_run_id}

    ops = fixture.targets["ops"]
    index_columns = "session_key, session_start_date, last_event_date, status"
    index = fixture.rows(ops, "session_index", index_columns)
    assert set(index) == {
        (_A, first_day, day, "open"), (_B, first_day, first_day, "final"), (_C, day, day, "open"),
    }
    build["합성 뷰와 대상 14개 일치"] = sorted(live)
    build["게시 인덱스"] = sorted(index)

    receipt["단계"] = "동일 후보 COMMIT 전 변경과 롤백"
    failed_previous = fixture.new_name("롤백 시험 previous")
    before_tid = dict(fixture.rows(ops, "session_index", "session_key, ctid::text"))
    failure_observed = receipt["롤백 확인"] = {}

    def fail_before_commit(active):
        assert active is connection and active.info.transaction_status == TransactionStatus.INTRANS
        changed = dict(fixture.rows(ops, "session_index", "session_key, ctid::text"))
        assert changed[_A] != before_tid[_A]
        assert fixture.snapshot(previous) == previous_rows
        assert fixture.snapshot(failed_previous)["session_index"]
        failure_observed["변경된 인덱스 튜플과 새 이전본 관측"] = True
        raise _BeforeCommitFailure

    with monkeypatch.context() as hooks:
        hooks.setattr(pg_incremental_publish, "_before_commit", fail_before_commit)
        failure = fixture.publish(tested, failed_previous, uuid4().hex)
    assert failure["status"] == "unpublished"
    assert failure["error_type"] == _BeforeCommitFailure.__name__
    assert failure_observed["변경된 인덱스 튜플과 새 이전본 관측"]
    assert fixture.can_cleanup
    fixture.assert_absent(failed_previous)
    assert dict(fixture.rows(ops, "session_index", "session_key, ctid::text")) == before_tid
    assert fixture.target_snapshot() == live
    assert fixture.snapshot(previous) == previous_rows
    assert fixture.registry() == {**birth, previous: first_run_id}
    failure_observed["대상 14개와 기존 이전본 보존"] = True

    receipt["단계"] = "고정 입력과 동일 후보 명시 재게시"
    replay_previous = fixture.new_name("명시 재게시 previous")
    replay_run_id = uuid4().hex
    replay = fixture.publish(tested, replay_previous, replay_run_id)
    assert replay["status"] == "published" and "post_commit_error_type" not in replay
    assert fixture.target_snapshot() == live
    assert fixture.snapshot(previous) == previous_rows
    assert fixture.snapshot(replay_previous)["session_index"] == fixture.snapshot(tested.schema)["session_index"]
    assert fixture.registry() == {**birth, previous: first_run_id, replay_previous: replay_run_id}
    assert fixture.snapshot(tested.schema) == candidate_before
    assert sorted(fixture.rows(tested.schema, "replace_keys")) == keys_before
    assert sorted(fixture.rows(build["source"], _SOURCE), key=repr) == source_before

    # 기존 독립 기대값은 순서형 조회를 세션과 상품의 쌍으로 센다.
    assert fixture.targets["marts"] != fixture.targets["core"]
    _assert_replayed_marts(fixture, fixture.targets["marts"], first_day, day, receipt)
    receipt["명시 재게시 후 대상·후보·입력과 기존 이전본 대조"] = True
    receipt["단계"] = "관측 완료"


def test_stage3_registered_incremental_pg(tmp_path, monkeypatch):
    """부모가 기존 opt-in을 주입한 경우에만 합성 PostgreSQL과 dbt를 실행한다."""
    if os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1":
        pytest.skip("PostgreSQL fixture에는 부모의 ELP_STAGE2_RUN_PG_FIXTURE=1 주입이 필요합니다")

    from ingest import pg_incremental_publish
    from stage2_publish_fixture import connect_fixture
    from stage3_incremental_fixture import IncrementalFixture

    # 공유 커널이 없으면 fixture에 접속하기 전에 멈춘다.
    assert callable(pg_incremental_publish.read_registered_layout)
    assert callable(pg_incremental_publish.publish_registered_candidate)
    fixture = connection = None
    receipt = {"단계": "접속", "정리": "접속 전"}
    try:
        connection = connect_fixture()
        fixture = IncrementalFixture(connection, tmp_path, receipt)
        _incremental(fixture, monkeypatch, receipt)
    except Exception as error:
        trace = error.__traceback__
        while trace.tb_next is not None:
            trace = trace.tb_next
        receipt["실패"] = {
            "종류": type(error).__name__, "파일": os.path.basename(trace.tb_frame.f_code.co_filename),
            "행": trace.tb_lineno,
        }
    finally:
        if fixture is not None:
            receipt.update({
                "직접 생성": dict(fixture.created_schemas), "시도한 이름": dict(fixture.attempted_schemas),
                "정리": "스키마 보존",
            })
            if fixture.can_cleanup:
                try:
                    fixture.cleanup()
                    receipt["정리"] = "RESTRICT 정리 및 별도 읽기 전용 부재 확인"
                except Exception as error:
                    receipt["정리 오류"] = type(error).__name__
        if connection is not None:
            try:
                connection.close()
            except Exception as error:
                receipt["연결 종료 오류"] = type(error).__name__
        with (tmp_path / "stage3-registered-incremental-receipt.json").open("x", encoding="utf-8") as output:
            json.dump(receipt, output, ensure_ascii=False, indent=2, default=str)
            output.write("\n")
    if "실패" in receipt or any(key.endswith("오류") for key in receipt):
        pytest.fail(f"등록 증분 fixture 실패 {receipt}", pytrace=False)

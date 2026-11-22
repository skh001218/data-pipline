"""부모가 주입한 실제 fixture 실행에서만 두 방법을 대조한다."""

import json
import os

import pytest


def test_stage2_scd2_pg(tmp_path):
    """합성 관측에서 구간, 재등장과 지연 입력 결과를 확인한다."""
    if os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1":
        pytest.skip("native fixture에는 부모의 ELP_STAGE2_RUN_PG_FIXTURE=1 주입이 필요합니다")

    from ingest.scd2_lab import run_scd2_lab
    from stage2_scd2_fixture import SCD2Fixture, connect_scd2_fixture, inputs

    connection = fixture = None
    receipt = {"cleanup": "접속 전"}
    try:
        normal, late, events = inputs()
        connection, dbt_env = connect_scd2_fixture(tmp_path)
        fixture = SCD2Fixture(connection, tmp_path, dbt_env)
        fixture.prepare(events)
        report = run_scd2_lab(fixture, normal, late)
        with (tmp_path / "scd2-comparison.json").open("x", encoding="utf-8") as output:
            json.dump(report, output, ensure_ascii=False, indent=2, default=str)
            output.write("\n")

        standard = report["normal"]
        assert standard["equal"] and standard["events_a"] == standard["events_b"]
        for method in ("a", "b"):
            p1 = [row for row in standard[f"versions_{method}"] if row["product_id"] == " p1 "]
            same_values = p1[-3:]
            assert [row["is_deleted"] for row in same_values] == [False, True, False]
            assert len({(r["price"], r["brand"], r["category_id"]) for r in same_values}) == 1
            assert sum(row["valid_to"] is None and not row["is_deleted"] for row in p1) == 1
            p2 = [row for row in standard[f"versions_{method}"] if row["product_id"] == "p2"]
            assert p2[-1]["is_deleted"] and p2[-1]["valid_to"] is None
            assert sum(row["valid_to"] is None and not row["is_deleted"] for row in p2) == 0
            joined = standard[f"events_{method}"]
            assert len(joined) == len(events) == len({row["event_id"] for row in joined})
            assert {row["event_id"]: row["product_state"] for row in joined} == {
                "e1": "active", "e2": "active", "e3": "deleted",
                "e4": "active", "e5": "active", "e6": "deleted",
            }

        delayed = report["late"]
        assert not delayed["equal"] and delayed["a_unchanged"]
        late_time = late["rows"][0]["updated_at"]
        assert all(row["valid_from"] != late_time for row in delayed["versions_a"])
        assert any(row["valid_from"] == late_time for row in delayed["only_b"])
        assert next(r for r in delayed["events_b"] if r["event_id"] == "e1")["valid_from"] == late_time
    except Exception as error:
        receipt["failure_type"] = type(error).__name__
        if isinstance(error, AssertionError):
            trace = error.__traceback__
            while trace.tb_next is not None:
                trace = trace.tb_next
            receipt["assertion_line"] = trace.tb_lineno
    finally:
        if fixture is not None:
            receipt.update(
                stages=fixture.stages, created_schemas=fixture.created_schemas,
                attempted_schemas=fixture.attempted_schemas, cleanup="스키마 보존",
            )
            if fixture.can_cleanup:
                try:
                    fixture.cleanup()
                    receipt["cleanup"] = "정리 및 부재 확인"
                except Exception as error:
                    receipt["cleanup_error_type"] = type(error).__name__
        if connection is not None:
            try:
                connection.close()
            except Exception as error:
                receipt["close_error_type"] = type(error).__name__
        with (tmp_path / "scd2-fixture-receipt.json").open("x", encoding="utf-8") as output:
            json.dump(receipt, output, ensure_ascii=False, indent=2)
            output.write("\n")

    if "failure_type" in receipt or any(key.endswith("_error_type") for key in receipt):
        pytest.fail(f"SCD2 fixture 실패 {receipt}", pytrace=False)

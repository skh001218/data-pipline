"""하나의 합성 날짜 시나리오에서 기존 모델, 범위 후보와 원자 게시를 연결한다."""

from datetime import timedelta
from decimal import Decimal
import json
import os

import pytest


def _silver_rows():
    """원문 식별자와 정밀 금액을 가진 합성 첫날, 다음 날, 격리 대체일을 만든다."""
    from ingest.silver import prepare_silver_rows
    from test_stage2_silver import DAY, bronze_row

    next_day = DAY + timedelta(days=1)
    first = []
    for offset, user, session, product, price in (
        (0, " 003 ", " A ", "0001", "0012.345678901234567890"),
        (3, "004", " B ", "0002", "3.25"),
    ):
        for index, event in enumerate(("view", "cart", "purchase"), start=offset + 1):
            first.append(bronze_row(
                index, event_time=f"{DAY} 01:{index:02d}:03 UTC", event_type=event,
                category_id=" 002 ", category_code=" old.path ", product_id=product,
                user_id=user, user_session=session, price=price,
            ))
    second = [
        bronze_row(
            index, event_date=next_day, event_time=f"{next_day} 02:{index:02d}:03 UTC",
            event_type=event, category_id=" 002 ", category_code="new.path",
            brand=" New ", product_id="0003", user_id=user, user_session=session, price="9.75",
        )
        for index, event, user, session in (
            (7, "view", " 003 ", " A "),
            (8, "purchase", "005", " C "),
        )
    ]
    quarantine = [{**row, "user_id": ""} for row in second]
    later = [bronze_row(
        9, event_date=next_day, event_time=f"{next_day} 03:00:00 UTC",
        event_type="purchase", category_id=" 002 ", category_code=" old.path ",
        user_id=" 003 ", user_session=" L ",
    )]
    results = [
        prepare_silver_rows(rows, day=day, allowed_event_types={"view", "cart", "purchase"})
        for rows, day in ((first, DAY), (second, next_day), (quarantine, next_day), (later, next_day))
    ]
    assert [(r.silver_count, r.quarantine_count) for r in results] == [(6, 0), (2, 0), (0, 2), (1, 0)]
    return DAY, next_day, next_day + timedelta(days=1), *(r.silver_rows for r in results)


_A = " 003 | A "
_B = "004| B "
_C = "005| C "
_LATER = " 003 | L "
_CATEGORY = " 002 "
_PURCHASE_A = Decimal("12.345678901234567890")
_PURCHASE_B = Decimal("3.25")
_REVENUE = Decimal("15.595678901234567890")


def _assert_day_one(fixture, target, day, *, status):
    """세션 및 양 퍼널과 KPI의 날짜별 전체 기여를 고정값으로 대조한다."""
    assert sorted(row for row in fixture.rows(
        target, "fct_sessions", "session_key, user_session, session_status, event_count",
    )) == [(_A, " A ", status, 3), (_B, " B ", status, 3)]
    orders = fixture.rows(target, "fct_orders", "session_key, purchase_price_sum, is_first_order")
    assert set(orders) == {(_A, _PURCHASE_A, True), (_B, _PURCHASE_B, True)}
    items = fixture.rows(target, "fct_order_items", "session_key, product_id, purchase_event_count, purchase_price_sum")
    assert set(items) == {(_A, "0001", 1, _PURCHASE_A), (_B, "0002", 1, _PURCHASE_B)}
    assert set(fixture.rows(target, "session_index", "session_key, session_start_date, last_event_date, status")) == {
        (_A, day, day, status), (_B, day, day, status),
    }
    count = 2 if status == "final" else 0
    assert set(row[1:] for row in fixture.rows(
        target, "mart_daily_kpi",
        "session_start_date, session_scope, active_users, sessions, orders, approx_revenue",
    ) if row[0] == day) == {
        ("all_states", 2, 2, 2, _REVENUE),
        ("final", count, count, count, _REVENUE if count else None),
    }
    for table, counts in (
        ("mart_funnel_reach", "view_sessions, cart_sessions, purchase_sessions"),
        ("mart_funnel_ordered", "view_reach, cart_reach, purchase_reach"),
    ):
        assert set(row[1:] for row in fixture.rows(
            target, table, f"session_start_date, category_key, session_scope, {counts}",
        ) if row[0] == day) == {
            (_CATEGORY, "all_states", 2, 2, 2), (_CATEGORY, "final", count, count, count),
        }


def _assert_first(fixture, target, day, source):
    """첫 게시의 나머지 차원과 이벤트 행도 fixture 원본으로 대조한다."""
    assert fixture.rows(target, "dim_date", "date_key, date") == [(20191001, day)]
    assert set(fixture.rows(target, "dim_time")) == {(key, key // 60, key % 60) for key in range(1440)}
    assert fixture.rows(target, "dim_category", "category_id, category_code, category_code_missing") == [
        (_CATEGORY, " old.path ", False),
    ]
    assert set(fixture.rows(target, "dim_user", "user_id, first_seen_date")) == {(" 003 ", day), ("004", day)}
    for model in ("dim_product", "dim_product_attr_combo"):
        assert set(fixture.rows(target, model, "product_id, brand, category_id")) == {
            ("0001", " Brand ", _CATEGORY), ("0002", " Brand ", _CATEGORY),
        }
    assert set(fixture.rows(
        target, "fct_events",
        "source_event_id, event_date, session_key, event_type, product_id, price_at_event, brand, category_code",
    )) == {
        (row["source_event_id"], day, row["session_key"], row["event_type"], row["product_id"],
         row["price"], row["brand"], row["category_code"])
        for row in source
    }
    _assert_day_one(fixture, target, day, status="open")


def _scenario(fixture):
    """빈 게시본부터 날짜 정정과 후속 주문 플래그의 수렴까지 대조한다."""
    first_day, day, end, first_rows, old_rows, corrected_rows, later_rows = _silver_rows()
    baseline = fixture.prepare_empty_target(first_day, end, first_rows)
    target = fixture.target
    assert not any(fixture.snapshot(target).values())

    _, candidate, composite, previous = fixture.build("first", first_day, end, first_rows)
    assert fixture.snapshot(composite) == fixture.snapshot(baseline)
    fixture.publish_run("first", candidate, previous)
    assert fixture.snapshot(target) == fixture.snapshot(baseline)
    _assert_first(fixture, target, first_day, first_rows)

    _, candidate, composite, previous = fixture.build("old_d", day, end, old_rows)
    prospective = fixture.snapshot(composite)
    fixture.publish_run("old_d", candidate, previous)
    assert fixture.snapshot(target) == prospective
    assert fixture.rows(target, "dim_category", "category_code") == [("new.path",)]
    assert set(fixture.rows(target, "fct_orders", "session_key, purchase_price_sum")) == {
        (_A, _PURCHASE_A), (_B, _PURCHASE_B), (_C, Decimal("9.75")),
    }
    doomed_keys = {
        key for key, product in fixture.rows(target, "dim_product_attr_combo", "attr_combo_sk, product_id")
        if product == "0003"
    }
    assert len(doomed_keys) == 1
    b_tables = ("fct_events", "fct_sessions", "fct_orders", "fct_order_items", "session_index")
    old_b = {table: sorted((row for row in fixture.rows(target, table) if _B in row), key=repr)
             for table in b_tables}
    assert all(old_b.values())

    scope, candidate, composite, previous = fixture.build("corrected_d", day, end, corrected_rows)
    assert set(fixture.rows(scope.work_schema, scope.affected_sessions_table)) == {(_A,), (_C,)}
    assert set(fixture.rows(scope.work_schema, scope.affected_dates_table)) == {(first_day,), (day,)}
    keys = set(fixture.rows(candidate, "replace_keys"))
    assert {
        ("fct_events", day.isoformat()), ("dim_date", day.isoformat()),
        ("dim_product", "0003"), ("dim_user", "005"),
        *(("dim_product_attr_combo", key) for key in doomed_keys),
    } <= keys
    for table in ("fct_orders", "fct_order_items", "fct_sessions", "session_index"):
        assert (table, _C) in keys and (table, _B) not in keys
        assert all(_C not in row for row in fixture.rows(candidate, table))
    assert fixture.rows(candidate, "fct_events") == []
    assert fixture.rows(candidate, "dim_product") == []
    assert fixture.rows(candidate, "dim_product_attr_combo") == []
    assert fixture.rows(candidate, "dim_date") == []

    prospective = fixture.snapshot(composite)
    fixture.publish_run("corrected_d", candidate, previous)
    assert fixture.snapshot(target) == prospective
    assert {row[0] for row in fixture.rows(previous, "fct_events", "source_event_id")} == {
        row["source_event_id"] for row in old_rows
    }
    assert set(fixture.rows(target, "fct_events", "source_event_id")) == {
        (row["source_event_id"],) for row in first_rows
    }
    assert fixture.rows(target, "dim_category", "category_code") == [(" old.path ",)]
    assert set(fixture.rows(target, "dim_product", "product_id")) == {("0001",), ("0002",)}
    assert set(fixture.rows(target, "dim_product_attr_combo", "product_id")) == {("0001",), ("0002",)}
    assert set(fixture.rows(target, "dim_user", "user_id")) == {(" 003 ",), ("004",)}
    assert fixture.rows(target, "dim_date", "date") == [(first_day,)]
    assert {table: sorted((row for row in fixture.rows(target, table) if _B in row), key=repr)
            for table in b_tables} == old_b
    _assert_day_one(fixture, target, first_day, status="final")
    assert {row[1:] for row in fixture.rows(
        target, "mart_daily_kpi", "session_start_date, session_scope, sessions, orders, approx_revenue",
    ) if row[0] == day} == {("final", 0, 0, None), ("all_states", 0, 0, None)}
    for table in ("mart_funnel_reach", "mart_funnel_ordered"):
        assert {(session_date,) for (session_date,) in fixture.rows(target, table, "session_start_date")} == {
            (first_day,),
        }

    _, candidate, composite, previous = fixture.build("explicit_replay", day, end, corrected_rows)
    assert fixture.snapshot(composite) == prospective
    fixture.publish_run("explicit_replay", candidate, previous)
    assert fixture.snapshot(target) == prospective

    _, candidate, _, previous = fixture.build("later_order", day, end, later_rows)
    fixture.publish_run("later_order", candidate, previous)
    orders = "session_key, is_first_order"
    assert (_LATER, False) in fixture.rows(target, "fct_orders", orders)

    # 첫 구매만 격리한다. 다음 날의 다른 세션 주문 키는 이번 교체에 들어가지 않는다.
    first_without_purchase = [
        row for row in first_rows if (row["session_key"], row["event_type"]) != (_A, "purchase")
    ]
    _, candidate, _, previous = fixture.build("corrected_first", first_day, end, first_without_purchase)
    assert ("fct_orders", _LATER) not in fixture.rows(candidate, "replace_keys")
    fixture.publish_run("corrected_first", candidate, previous)
    assert (" 003 ", first_day, later_rows[0]["event_ts_utc"], first_day.replace(day=1)) in fixture.rows(
        target, "dim_user", "user_id, first_seen_date, first_purchase_ts, first_purchase_cohort_month",
    )
    assert (_LATER, False) in fixture.rows(target, "fct_orders", orders)

    # 기획서 4.4의 후속 날짜 순차 재실행에서 해당 주문 키가 교체되어 플래그가 수렴한다.
    _, candidate, _, previous = fixture.build("later_date_replay", day, end, later_rows)
    assert ("fct_orders", _LATER) in fixture.rows(candidate, "replace_keys")
    fixture.publish_run("later_date_replay", candidate, previous)
    assert (_LATER, True) in fixture.rows(target, "fct_orders", orders)


def test_stage2_publish_recompute_pg(tmp_path):
    """부모 주입이 없는 기본 실행에서는 연결과 dbt 실행 전에 건너뛴다."""
    if os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1":
        pytest.skip("PostgreSQL fixture에는 부모의 ELP_STAGE2_RUN_PG_FIXTURE=1 주입이 필요합니다")

    from stage2_publish_fixture import connect_fixture
    from stage2_publish_recompute_fixture import RecomputeFixture

    fixture = connection = None
    receipt = {"cleanup": "접속 전"}
    try:
        connection = connect_fixture()
        fixture = RecomputeFixture(connection, tmp_path)
        _scenario(fixture)
    except Exception as error:
        receipt["failure_type"] = type(error).__name__
        if type(error) is AssertionError:
            trace = error.__traceback__
            while trace.tb_next is not None:
                trace = trace.tb_next
            receipt["assertion_line"] = trace.tb_lineno
    finally:
        if fixture is not None:
            receipt.update(
                runs=fixture.runs, created_schemas=fixture.created_schemas,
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
        try:
            (tmp_path / "recompute-publish-receipt.json").write_text(
                json.dumps(receipt, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
            )
        except OSError as error:
            receipt["receipt_error_type"] = type(error).__name__

    if "failure_type" in receipt or any(key.endswith("_error_type") for key in receipt):
        pytest.fail(f"재계산 게시 fixture 실패 {receipt}", pytrace=False)

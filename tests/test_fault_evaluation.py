"""고정 정답과 의도적으로 잘못된 정제로 평가 기능을 검증한다."""
from copy import deepcopy
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from ingest import fault_evaluation as evaluation
from ingest.silver import prepare_silver_rows_for_mode
from test_stage2_silver import bronze_row, DAY

EXPECTED = {4: "id_retransmission", 42: "storage_shuffle",
            5: "missing_required_value", 9: "event_time_unparseable",
            37: "storage_shuffle", 18: "future_timestamp", 6: None,
            56: "storage_shuffle", 7: "negative_price"}


def fixture_rows():
    """기존 9행 fixture와 seed의 독립 고정 정답을 재사용한다."""
    return [bronze_row(n, product_id=f"{n:04d}") for n in EXPECTED]


def evaluate(rows=None, **changes):
    config = dict(seed=16, selection_permyriad=5000, missing_field="user_session",
                  future_timestamp="2019-10-02 00:00:00 UTC", day=DAY,
                  allowed_event_types={"view"}, max_fixture_rows=9)
    config.update(changes)
    return evaluation.run_fault_fixture_evaluation(
        fixture_rows() if rows is None else rows, **config)


def test_fixed_truth_counts_metrics_and_input_protection():
    rows = fixture_rows()
    before = deepcopy(rows)
    report = evaluate(rows)
    assert rows == before
    assert report["counts"] == dict(original=9, input=10, silver=6, quarantine=3,
                                     retransmission=1)
    assert report["passed"]
    assert report["reproducibility"] == dict(injection=True, cleaning=True)
    assert report["storage_shuffle"]["invariant"]
    assert report["storage_shuffle"]["injected"] == 3
    assert report["normal_false_quarantine"] == dict(numerator=0, denominator=1, value=0)
    assert {r["source_record_no"]: r["fault_type"] for r in report["records"]} == EXPECTED
    assert all(r["matches_expected"] for r in report["records"])
    for metric in report["metrics"].values():
        assert metric["precision"] == dict(numerator=1, denominator=1, value=1)
        assert metric["recall"] == dict(numerator=1, denominator=1, value=1)


def test_false_positive_counts_in_precision_and_normal_quarantine():
    def wrong(rows, **kwargs):
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        normal = next(r for r in result.silver_rows if r["source_record_no"] == 6)
        result.silver_rows.remove(normal)
        result.quarantine_rows.append(dict(normal, reason_code="missing_required_value"))
        return result
    report = evaluate(cleaner=wrong)
    assert not report["passed"]
    assert report["metrics"]["missing_required_value"]["precision"] == dict(
        numerator=1, denominator=2, value=0.5)
    assert report["normal_false_quarantine"]["value"] == 1


def test_negative_price_quarantine_is_wrong():
    def wrong(rows, **kwargs):
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        row = next(r for r in result.silver_rows if r["source_record_no"] == 7)
        result.silver_rows.remove(row)
        result.quarantine_rows.append(dict(row, reason_code="negative_price"))
        return result
    report = evaluate(cleaner=wrong)
    assert not report["passed"]
    assert report["metrics"]["negative_price"]["recall"]["value"] == 0
    assert report["metrics"]["negative_price"]["precision"]["value"] is None


def test_order_sensitive_cleaner_detected_even_with_same_counts():
    def wrong(rows, **kwargs):
        first = "|".join(row["source_event_id"] for row in rows)
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        for row in result.silver_rows:
            row["brand_normalized"] = first
        return result
    report = evaluate(cleaner=wrong)
    assert report["reproducibility"]["cleaning"]
    assert not report["storage_shuffle"]["invariant"]
    assert not report["passed"]


def test_zero_denominators_are_undefined():
    report = evaluate(selection_permyriad=0)
    for metric in report["metrics"].values():
        assert metric["precision"] == dict(numerator=0, denominator=0, value=None)
        assert metric["recall"] == dict(numerator=0, denominator=0, value=None)
    assert evaluate([])["normal_false_quarantine"]["value"] is None


@pytest.mark.parametrize("change", ["missing", "duplicate", "conflict", "unknown", "input_duplicate"])
def test_invalid_truth_or_identity_rejected(monkeypatch, change):
    from ingest import fault_fixture
    original = fault_fixture.inject_fault_rows
    def corrupt(rows, **kwargs):
        result = original(rows, **kwargs)
        if change == "missing":
            result["truth"].pop()
        elif change in ("duplicate", "conflict"):
            item = dict(result["truth"][0])
            if change == "conflict":
                item["fault_type"] = "negative_price"
            result["truth"].append(item)
        elif change == "unknown":
            result["truth"][0]["source_event_id"] = "unknown"
        else:
            result["rows"].append(dict(result["rows"][1]))
        return result
    monkeypatch.setattr(fault_fixture, "inject_fault_rows", corrupt)
    with pytest.raises(ValueError):
        evaluate()


@pytest.mark.parametrize("change", ["unknown", "missing", "duplicate", "real"])
def test_invalid_cleaner_output_rejected(change):
    def wrong(rows, **kwargs):
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        if change == "unknown":
            result.silver_rows[0]["source_event_id"] = "unknown"
        elif change == "missing":
            result.silver_rows.pop()
        elif change == "duplicate":
            result.silver_rows.append(dict(result.silver_rows[0]))
        else:
            result.silver_rows[0]["data_origin"] = "real"
        return result
    with pytest.raises(ValueError):
        evaluate(cleaner=wrong)


def test_bound_and_origin_before_cleaner_and_exception_preserves_input():
    def forbidden(*args, **kwargs):
        pytest.fail("부적합 입력은 정제 전에 중단해야 한다")
    with pytest.raises(ValueError):
        evaluate(max_fixture_rows=8, cleaner=forbidden)
    with pytest.raises(ValueError):
        evaluate([bronze_row(data_origin="replay")], cleaner=forbidden)
    with pytest.raises(ValueError):
        evaluate([bronze_row(), bronze_row()], cleaner=forbidden)
    rows = fixture_rows()
    before = deepcopy(rows)
    def raising(rows, **kwargs):
        rows[0]["price"] = "changed"
        raise RuntimeError("실패 보존")
    with pytest.raises(RuntimeError):
        evaluate(rows, cleaner=raising)
    assert rows == before


def test_canonical_money_time_and_multiplicity():
    row = dict(bronze_row(), price=Decimal("12345678901234567890.0000000001"),
               event_ts_utc=datetime(2019, 10, 1, tzinfo=UTC))
    same = dict(row, event_ts_utc=row["event_ts_utc"].astimezone(
        timezone(timedelta(hours=9))), data_origin="fault_test", batch_id="other")
    assert evaluation._row_multiset([row]) == evaluation._row_multiset([same])
    assert evaluation._row_multiset([row, row]) != evaluation._row_multiset([same])
    assert evaluation._row_multiset([row]) != evaluation._row_multiset([
        dict(row, price=Decimal("12345678901234567890.0000000002"))])


def test_source_only_import_has_no_io_clock_or_start(monkeypatch):
    """의존성이 준비된 source-only import 중 외부 경계를 모두 차단한다."""
    import builtins
    import datetime as dt
    import os
    from pathlib import Path
    import socket
    import subprocess
    import time as clock
    code = compile(Path(evaluation.__file__).read_text(), evaluation.__file__, "exec")
    def blocked(*args, **kwargs):
        pytest.fail("source-only import에서 IO·시계·기동 호출")
    class NoClock(dt.datetime):
        now = classmethod(blocked)
        utcnow = classmethod(blocked)
        today = classmethod(blocked)
    monkeypatch.setattr(builtins, "open", blocked)
    monkeypatch.setattr(os, "open", blocked)
    monkeypatch.setattr(socket, "socket", blocked)
    monkeypatch.setattr(subprocess, "Popen", blocked)
    monkeypatch.setattr(clock, "time", blocked)
    monkeypatch.setattr(dt, "datetime", NoClock)
    namespace = {"__name__": "ingest.fault_evaluation", "__package__": "ingest"}
    exec(code, namespace)
    assert callable(namespace["run_fault_fixture_evaluation"])


def test_repeat_catches_small_money_change_without_rounding():
    calls = 0
    def changing(rows, **kwargs):
        nonlocal calls
        calls += 1
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        result.silver_rows[0]["price"] = Decimal(
            "12345678901234567890.0000000001" if calls == 1
            else "12345678901234567890.0000000002")
        return result
    report = evaluate(cleaner=changing)
    assert not report["reproducibility"]["cleaning"]
    assert not report["passed"]


def test_false_price_flag_included_in_precision():
    def wrong(rows, **kwargs):
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        next(r for r in result.silver_rows if r["source_record_no"] == 6)[
            "quality_flags"].append("price_nonpositive")
        return result
    report = evaluate(cleaner=wrong)
    assert report["metrics"]["negative_price"]["precision"] == dict(
        numerator=1, denominator=2, value=0.5)
    assert not report["passed"]


def test_retransmission_quarantine_fails_expected_acceptance():
    def wrong(rows, **kwargs):
        result = prepare_silver_rows_for_mode(rows, **kwargs)
        row = next(r for r in result.silver_rows if r["source_record_no"] == 4)
        result.silver_rows.remove(row)
        result.quarantine_rows.append(dict(row, reason_code="duplicate"))
        return result
    report = evaluate(cleaner=wrong)
    assert report["counts"]["retransmission"] == 1
    assert report["metrics"]["id_retransmission"]["recall"]["value"] == 0
    assert not report["passed"]

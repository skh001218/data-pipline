"""고정 합성 행의 명시적 fault 모드 정제 연결을 먼저 확인한다."""
import pytest
from ingest import silver
from test_stage2_silver import bronze_row, DAY

def test_explicit_fault_mode_preserves_fault_origin():
    """기존 real API를 완화하지 않고 별도의 명시 모드 공통 분류가 필요하다."""
    row=bronze_row(data_origin='fault_test')
    classify=getattr(silver,'prepare_silver_rows_for_mode',None)
    if classify is None:
        with pytest.raises(ValueError, match='data_origin'):
            silver.prepare_silver_rows([row],day=DAY,allowed_event_types={'view'})
        pytest.fail('명시적 fault_test 공통 분류 경로가 아직 없다')
    result=classify([row],mode='fault_test',day=DAY,allowed_event_types={'view'})
    assert result.silver_count==1 and result.quarantine_count==0
    assert result.silver_rows[0]['data_origin']=='fault_test'
    assert row['data_origin']=='fault_test'


def _row_multiset(rows):
    """정제 플래그 목록을 튜플로 바꿔 전체 행의 값과 중복 개수를 비교한다."""
    from collections import Counter

    return Counter(
        tuple(sorted(
            (key, tuple(value) if key == "quality_flags" else value)
            for key, value in row.items()
        ))
        for row in rows
    )


def test_fixed_fault_fixture_matches_independent_truth_and_silver_results():
    """고정 원본의 결함별 정답, 재현성, 공통 정제 결과를 대조한다."""
    from decimal import Decimal
    from hashlib import sha256
    import json

    from ingest.fault_fixture import inject_fault_rows

    seed = 16
    selection_permyriad = 5_000
    future_timestamp = "2019-10-02 00:00:00 UTC"
    fault_types = (
        "id_retransmission",
        "missing_required_value",
        "event_time_unparseable",
        "future_timestamp",
        "negative_price",
        "storage_shuffle",
    )
    expected_fault_by_record = {
        4: "id_retransmission",
        42: "storage_shuffle",
        5: "missing_required_value",
        9: "event_time_unparseable",
        37: "storage_shuffle",
        18: "future_timestamp",
        6: None,
        56: "storage_shuffle",
        7: "negative_price",
    }
    rows = [
        bronze_row(number, product_id=f"{number:04d}")
        for number in expected_fault_by_record
    ]
    original_rows = [row.copy() for row in rows]
    ids = {row["source_record_no"]: row["source_event_id"] for row in original_rows}

    # 생산 함수와 독립적으로 해시에서 선정 여부와 결함 유형을 계산한다.
    expected_truth = []
    hash_by_id = {}
    for number, expected_fault in expected_fault_by_record.items():
        event_id = ids[number]
        payload = json.dumps([seed, event_id], ensure_ascii=False, separators=(",", ":"))
        digest = int(sha256(payload.encode("utf-8")).hexdigest(), 16)
        hash_by_id[event_id] = digest
        selected = digest % 10_000 < selection_permyriad
        fault_type = fault_types[(digest // 10_000) % 6] if selected else None
        assert fault_type == expected_fault
        expected_truth.append({"source_event_id": event_id, "fault_type": fault_type})

    config = {
        "seed": seed,
        "selection_permyriad": selection_permyriad,
        "missing_field": "user_session",
        "future_timestamp": future_timestamp,
    }
    injected = inject_fault_rows(rows, **config)
    repeated = inject_fault_rows(rows, **config)
    expected_truth_multiset = _row_multiset(expected_truth)
    assert _row_multiset(injected["truth"]) == expected_truth_multiset
    assert _row_multiset(repeated["truth"]) == expected_truth_multiset
    assert _row_multiset(injected["rows"]) == _row_multiset(repeated["rows"])
    assert rows == original_rows
    assert {row["data_origin"] for row in rows} == {"real"}
    assert {row["data_origin"] for row in injected["rows"]} == {"fault_test"}
    assert all(copy is not row for copy in injected["rows"] for row in rows)

    # 셔플 전 행을 별도로 구성해 원본 필드, ID, 재전송 한 건을 대조한다.
    before_shuffle = [dict(row, data_origin="fault_test") for row in original_rows]
    expected_by_record = {row["source_record_no"]: row for row in before_shuffle}
    expected_by_record[5][config["missing_field"]] = None
    expected_by_record[9]["event_time"] = "INVALID"
    expected_by_record[18]["event_time"] = future_timestamp
    expected_by_record[7]["price"] = "-1.00"
    before_shuffle.append(expected_by_record[4].copy())
    assert _row_multiset(injected["rows"]) == _row_multiset(before_shuffle)

    # 재전송의 삽입 위치와 독립적으로 셔플 위치와 해시 내림차순을 확인한다.
    before_order = [ids[number] for number in expected_fault_by_record if number != 4]
    shuffle_ids = {
        item["source_event_id"] for item in expected_truth
        if item["fault_type"] == "storage_shuffle"
    }
    shuffled_ids = sorted(shuffle_ids, key=hash_by_id.__getitem__, reverse=True)
    assert shuffled_ids == [ids[56], ids[37], ids[42]]
    shuffled_order = iter(shuffled_ids)
    assert [
        row["source_event_id"] for row in injected["rows"] if row["source_event_id"] != ids[4]
    ] == [
        next(shuffled_order) if event_id in shuffle_ids else event_id
        for event_id in before_order
    ]

    clean_config = {"mode": "fault_test", "day": DAY, "allowed_event_types": {"view"}}
    result = silver.prepare_silver_rows_for_mode(injected["rows"], **clean_config)
    unshuffled_result = silver.prepare_silver_rows_for_mode(before_shuffle, **clean_config)
    # 원본 9행과 재전송 1행이 정제 입력 10행을 이루고, 고유 9행이 분류된다.
    assert len(injected["truth"]) == 9
    assert (
        result.input_count, result.silver_count,
        result.quarantine_count, result.retransmission_count,
    ) == (10, 6, 3, 1)
    assert result.quarantine_reason_counts == {
        "missing_required_value": 1, "event_time_unparseable": 1, "outside_day": 1,
    }
    assert {row["source_event_id"]: row["reason_code"] for row in result.quarantine_rows} == {
        ids[5]: "missing_required_value", ids[9]: "event_time_unparseable", ids[18]: "outside_day",
    }
    accepted = {row["source_event_id"]: row for row in result.silver_rows}
    assert set(accepted) == {ids[number] for number in (4, 42, 37, 6, 56, 7)}
    assert accepted[ids[7]]["price"] == Decimal("-1.00")
    assert accepted[ids[7]]["price_raw"] == "-1.00"
    assert accepted[ids[7]]["quality_flags"] == ["price_nonpositive"]
    assert accepted[ids[6]]["quality_flags"] == []
    assert {row["data_origin"] for row in result.silver_rows + result.quarantine_rows} == {
        "fault_test",
    }
    assert _row_multiset(result.silver_rows) == _row_multiset(unshuffled_result.silver_rows)
    assert _row_multiset(result.quarantine_rows) == _row_multiset(unshuffled_result.quarantine_rows)


def test_real_silver_rejects_fault_origin():
    """기존 real API는 fault 출처를 받으면 분류 전에 중단한다."""
    row = bronze_row(data_origin="fault_test")
    with pytest.raises(ValueError, match="data_origin"):
        silver.prepare_silver_rows([row], day=DAY, allowed_event_types={"view"})


def test_fault_storage_policy_rejects_real_silver_target():
    """저장소 접근 없이 기존 정책에서 real 게시 대상을 거부함을 확인한다."""
    from lake_io import DatasetPolicy

    policy = DatasetPolicy("fault_test", batch_id="a" * 64)
    with pytest.raises(ValueError, match="fault_test"):
        policy.validate_write("publish", "silver_events")

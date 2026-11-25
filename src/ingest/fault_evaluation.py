"""작은 고정 fixture의 결함 정답과 공통 정제 결과를 메모리에서 평가한다."""

from collections import Counter
from copy import deepcopy
from datetime import UTC, date, datetime, time
from decimal import Decimal


# 기존 silver 후보 schema의 의미 컬럼만 비교한다. 경로·모드·배치 메타는 제외한다.
_MEANING_FIELDS = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session", "source_file_id",
    "source_record_no", "source_event_id", "event_date", "price_raw",
    "event_ts_utc", "session_key", "quality_flags", "brand_normalized",
    "category_code_normalized", "reason_code",
)
_REASONS = {
    "missing_required_value": "missing_required_value",
    "event_time_unparseable": "event_time_unparseable",
    "future_timestamp": "outside_day",
}
_TYPES = (*_REASONS, "negative_price", "id_retransmission", "storage_shuffle")


def _canonical(value):
    """금액을 float로 바꾸지 않고 UTC 시각·날짜·목록을 무손실 표현한다."""
    if isinstance(value, Decimal):
        return ("decimal", value)
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("의미 시각은 명시적인 시간대가 필요합니다")
        return ("datetime", value.astimezone(UTC).isoformat(timespec="microseconds"))
    if isinstance(value, date):
        return ("date", value.isoformat())
    if isinstance(value, time):
        return ("time", value.isoformat(timespec="microseconds"), value.fold)
    if isinstance(value, (list, tuple)):
        return ("sequence", tuple(_canonical(item) for item in value))
    if value is None or type(value) in (str, int, bool):
        return (type(value).__name__, value)
    raise ValueError("의미 컬럼에 지원하지 않는 타입이 있습니다")


def _row_multiset(rows):
    """행 순서를 무시하되 컬럼 값과 동일 행 출현 횟수는 보존한다."""
    return Counter(tuple((name, _canonical(row.get(name))) for name in _MEANING_FIELDS)
                   for row in rows)


def _ratio(numerator, denominator):
    """분모 0은 성공률로 꾸미지 않고 정의 불가로 표시한다."""
    return {"numerator": numerator, "denominator": denominator,
            "value": numerator / denominator if denominator else None}


def _validate_injection(injected, originals):
    """정답은 원본 ID마다 정확히 한 건이고 재전송만 입력 한 건을 추가한다."""
    truth = {}
    for item in injected["truth"]:
        event_id, fault = item["source_event_id"], item["fault_type"]
        if event_id not in originals or event_id in truth or fault not in (*_TYPES, None):
            raise ValueError("누락·중복·상충 또는 알 수 없는 truth ID/유형")
        truth[event_id] = fault
    if truth.keys() != originals.keys():
        raise ValueError("원본 ID의 truth 누락")
    counts = Counter()
    for row in injected["rows"]:
        if row.get("data_origin") != "fault_test":
            raise ValueError("결함 사본의 data_origin 불일치")
        event_id = row.get("source_event_id")
        if event_id not in truth:
            raise ValueError("알 수 없는 주입 입력 ID")
        counts[event_id] += 1
    expected = Counter({key: 2 if fault == "id_retransmission" else 1
                        for key, fault in truth.items()})
    if counts != expected:
        raise ValueError("주입 입력 ID 누락 또는 중복 횟수 불일치")
    for key, count in counts.items():
        copies = [row for row in injected["rows"] if row["source_event_id"] == key]
        if count == 2 and copies[0] != copies[1]:
            raise ValueError("상충하는 재전송 입력")
    return truth, counts


def _validate_result(result, truth, input_counts):
    """실제 결과 ID와 출처를 확인하고 사유·플래그를 ID별로 연결한다."""
    accepted, quarantined = {}, {}
    for rows, target in ((result.silver_rows, accepted),
                         (result.quarantine_rows, quarantined)):
        for row in rows:
            key = row.get("source_event_id")
            if key not in truth or key in accepted or key in quarantined:
                raise ValueError("알 수 없거나 중복된 output ID")
            if row.get("data_origin") != "fault_test":
                raise ValueError("output data_origin은 fault_test여야 합니다")
            target[key] = row
    if accepted.keys() | quarantined.keys() != truth.keys():
        raise ValueError("output ID 누락")
    removed = sum(input_counts.values()) - len(accepted) - len(quarantined)
    if (result.input_count != sum(input_counts.values())
            or result.retransmission_count != removed):
        raise ValueError("정제 입력·재전송 집계 불일치")
    # 재전송의 실제 제거는 ID별 입력 횟수와 유일한 출력으로 계산한다.
    return {key: {"silver": int(key in accepted), "quarantine": int(key in quarantined),
                  "reason_code": quarantined[key].get("reason_code") if key in quarantined else None,
                  "quality_flags": list(accepted[key].get("quality_flags", [])) if key in accepted else [],
                  "removed": input_counts[key] - 1}
            for key in truth}


def _result_multiset(result):
    """수용·격리의 구분과 재전송 개수도 재현성 비교에 포함한다."""
    return (_row_multiset(result.silver_rows), _row_multiset(result.quarantine_rows),
            result.input_count, result.retransmission_count)


def run_fault_fixture_evaluation(
    rows, *, seed, selection_permyriad, missing_field, future_timestamp, day,
    allowed_event_types, max_fixture_rows, cleaner=None,
) -> dict:
    """명시 상한의 real 합성 fixture를 복사해 주입·정제·평가하며 IO는 하지 않는다.

    cleaner는 prepare_silver_rows_for_mode와 같은 인자와 SilverResult 계약을 따른다.
    재현성과 순서 불변성은 정답 처리의 정확성과 별도로 보고한다.
    """
    if type(max_fixture_rows) is not int or max_fixture_rows < 0:
        raise ValueError("max_fixture_rows는 0 이상의 명시 정수여야 합니다")
    originals = {}
    for row in rows:
        if len(originals) >= max_fixture_rows:
            raise ValueError("max_fixture_rows 초과")
        key = row.get("source_event_id")
        if row.get("data_origin") != "real":
            raise ValueError("원본 fixture의 data_origin은 real이어야 합니다")
        if not isinstance(key, str) or not key or key in originals:
            raise ValueError("원본 fixture ID 누락 또는 중복")
        originals[key] = deepcopy(row)

    # 의존 모듈은 실행 시점에만 로드하여 source-only import를 순수하게 유지한다.
    from .fault_fixture import inject_fault_rows
    from .silver import prepare_silver_rows_for_mode
    classify = prepare_silver_rows_for_mode if cleaner is None else cleaner
    config = dict(seed=seed, selection_permyriad=selection_permyriad,
                  missing_field=missing_field, future_timestamp=future_timestamp)
    clean_config = dict(mode="fault_test", day=day,
                        allowed_event_types=tuple(allowed_event_types))
    injections, results, actuals = [], [], []
    for _ in range(2):
        injected = inject_fault_rows(deepcopy(list(originals.values())), **config)
        truth, input_counts = _validate_injection(injected, originals)
        result = deepcopy(classify(deepcopy(injected["rows"]), **clean_config))
        actual = _validate_result(result, truth, input_counts)
        injections.append(injected)
        results.append(result)
        actuals.append(actual)

    # 주입된 값은 그대로 두고 원본 슬롯 순서로 복원해 저장 순서 효과만 비교한다.
    order = {key: index for index, key in enumerate(originals)}
    unshuffled = sorted(deepcopy(injections[0]["rows"]),
                        key=lambda row: order[row["source_event_id"]])
    reference = classify(unshuffled, **clean_config)
    truth, input_counts = _validate_injection(injections[0], originals)
    _validate_result(reference, truth, input_counts)
    actual = actuals[0]
    metrics = {}
    records = []
    for key, fault in truth.items():
        observed = actual[key]
        if fault in _REASONS:
            expected = {"silver": 0, "quarantine": 1, "reason_code": _REASONS[fault],
                        "required_flag": None, "removed": 0}
        else:
            expected = {"silver": 1, "quarantine": 0, "reason_code": None,
                        "required_flag": "price_nonpositive" if fault == "negative_price" else None,
                        "removed": 1 if fault == "id_retransmission" else 0}
        matches = all(observed[name] == expected[name]
                      for name in ("silver", "quarantine", "reason_code", "removed"))
        if expected["required_flag"]:
            matches = matches and expected["required_flag"] in observed["quality_flags"]
        records.append({"source_event_id": key,
                        "source_record_no": originals[key]["source_record_no"],
                        "fault_type": fault, "expected": expected, "actual": observed,
                        "matches_expected": matches})

    for fault in (*_REASONS, "negative_price", "id_retransmission"):
        def processed(item):
            if fault in _REASONS:
                return item["quarantine"] == 1 and item["reason_code"] == _REASONS[fault]
            if fault == "negative_price":
                return item["silver"] == 1 and "price_nonpositive" in item["quality_flags"]
            return item["removed"] == 1 and item["silver"] == 1 and item["quarantine"] == 0
        correct = sum(r["fault_type"] == fault and r["matches_expected"] for r in records)
        metrics[fault] = {"precision": _ratio(correct, sum(processed(a) for a in actual.values())),
                          "recall": _ratio(correct, sum(t == fault for t in truth.values()))}

    repeat = {"injection": (_row_multiset(injections[0]["rows"]) ==
                             _row_multiset(injections[1]["rows"])
                             and injections[0]["truth"] == injections[1]["truth"]),
              "cleaning": _result_multiset(results[0]) == _result_multiset(results[1])}
    invariant = _result_multiset(results[0]) == _result_multiset(reference)
    normal = _ratio(sum(a["quarantine"] for key, a in actual.items() if truth[key] is None),
                    sum(t is None for t in truth.values()))
    return {"counts": {"original": len(originals), "input": results[0].input_count,
                       "silver": len(results[0].silver_rows),
                       "quarantine": len(results[0].quarantine_rows),
                       "retransmission": results[0].retransmission_count},
            "records": records, "metrics": metrics, "normal_false_quarantine": normal,
            "reproducibility": repeat,
            "storage_shuffle": {"injected": sum(t == "storage_shuffle" for t in truth.values()),
                                "invariant": invariant},
            "passed": (all(r["matches_expected"] for r in records) and all(repeat.values())
                       and invariant and all(m["precision"]["numerator"] ==
                                             m["precision"]["denominator"] for m in metrics.values()))}

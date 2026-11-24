"""정규화된 단일 파티션 배치에 적용하는 순수 분류·stage 범위 게이트.

미래 실제 트랜잭션 sink가 직접 호출할 application 함수다. JSON/시간 파싱,
DB 행 잠금, 장부 skip, finalized 검사, 커밋 및 실제 Kafka 복구는 구현하지
않는다. 이 모듈만으로 전체 스트리밍·장애 시험 완료를 뜻하지 않는다.
"""


WINDOW_US = 60_000_000
HORIZON_US = 600_000_000
FUTURE_TOLERANCE_US = 300_000_000


def _require_int(value, name):
    """bool을 정수로 오인하거나 문자열을 자동 변환하지 않는다."""
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{name} must be an int (not bool)")


def _require_generation(value, name):
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a nonempty str")


def _validated_records(records, run_generation):
    """분류 전에 전체 계약·세대를 검사하고 원본과 별개인 정렬 목록을 만든다."""
    _require_generation(run_generation, "run_generation")
    try:
        rows = list(records)
    except TypeError as exc:
        raise ValueError("records must be iterable") from exc
    required = {"offset", "eid", "t_us", "kafka_ts_us", "cat", "bad", "gen"}
    for row in rows:
        if not isinstance(row, dict) or not required.issubset(row):
            raise ValueError("each record must be a normalized dict with all fields")
        _require_generation(row["gen"], "gen")
        if row["gen"] != run_generation:
            raise ValueError("run_generation mismatch")
        _require_int(row["offset"], "offset")
        _require_int(row["kafka_ts_us"], "kafka_ts_us")
        if not isinstance(row["bad"], bool):
            raise ValueError("bad must be bool")
        # malformed의 미관측 시각만 None을 허용하고 시각 bool은 항상 거부한다.
        if row["t_us"] is not None:
            _require_int(row["t_us"], "t_us")
        # 파싱 실패 행의 payload는 해석하지 않고 malformed로 남긴다.
        if not row["bad"]:
            if not isinstance(row["eid"], str) or not row["eid"]:
                raise ValueError("eid must be a nonempty str when bad is False")
            if not isinstance(row["cat"], str):
                raise ValueError("cat must be str when bad is False")
            _require_int(row["t_us"], "t_us")
    rows.sort(key=lambda row: row["offset"])
    for previous, current in zip(rows, rows[1:]):
        if previous["offset"] == current["offset"]:
            raise ValueError("duplicate offset")
    return rows


def classify_stream_batch(
    records, *, run_generation, accepted_ids, F_prev_us, max_event_time_us,
    window_us, horizon_us, future_tolerance_us,
):
    """배치 시작 경계와 기록된 Kafka 시각으로 분류하고 새 상태 사본을 반환한다.

    F_prev_us와 max_event_time_us은 UTC epoch 정수 microseconds이며 None은 각각 음의 무한대와
    미관측을 뜻한다. 입력 행·수용 ID는 변경하지 않는다. affected_windows_us는
    신규 수용의 창 시작만 알린다. 기존 수용분을 포함한 전체 창 재집계는
    호출하는 DB sink의 책임이며 여기서는 최종 metric을 만들지 않는다.
    """
    for name, value in (("window_us", window_us),
                        ("horizon_us", horizon_us),
                        ("future_tolerance_us", future_tolerance_us)):
        _require_int(value, name)
        if value < 0 or (name == "window_us" and value == 0):
            raise ValueError(f"invalid {name}")
    for name, value in (("F_prev_us", F_prev_us), ("max_event_time_us", max_event_time_us)):
        if value is not None:
            _require_int(value, name)
    if not isinstance(accepted_ids, (set, frozenset)):
        raise ValueError("accepted_ids must be a set of accepted event IDs")
    if any(not isinstance(eid, str) or not eid for eid in accepted_ids):
        raise ValueError("accepted_ids must contain nonempty strings")
    rows = _validated_records(records, run_generation)
    seen = set(accepted_ids)
    classifications = {}
    accepted = []
    affected_windows_us = set()
    new_max = max_event_time_us
    for row in rows:
        if row["bad"]:
            label = "malformed"
        elif row["t_us"] > row["kafka_ts_us"] + future_tolerance_us:
            label = "future"
        elif row["eid"] in seen:
            label = "duplicate"
        elif (F_prev_us is not None
              and (row["t_us"] // window_us + 1) * window_us <= F_prev_us):
            label = "late"
        else:
            label = "accepted"
            # 수용한 ID만 예약하며, 입력 레코드 자체는 반환하지 않는다.
            seen.add(row["eid"])
            accepted.append(dict(row))
            affected_windows_us.add((row["t_us"] // window_us) * window_us)
            new_max = row["t_us"] if new_max is None else max(new_max, row["t_us"])
        classifications[row["offset"]] = label
    # 과거 max가 있어도 이번 배치의 신규 수용이 없으면 경계를 전진시키지 않는다.
    F_new_us = F_prev_us
    if accepted:
        candidate = new_max - horizon_us
        F_new_us = candidate if F_prev_us is None else max(F_prev_us, candidate)
    return dict(classifications=classifications, accepted=accepted,
                accepted_ids=seen, max_event_time_us=new_max, F_new_us=F_new_us,
                affected_windows_us=affected_windows_us)


def validate_stage_range(
    records, *, run_generation, driver_min, driver_max, driver_count, next_offset,
):
    """실제 stage 정규화 행과 별도 수집한 driver 통계를 비교한다.

    단일 파티션의 연속 오프셋을 검사한다. 거대한 range 집합은 만들지 않는다.
    이 순수 검사는 DB 행 잠금·장부 skip·finalized 검사를 대신하지 않으며,
    트랜잭션이나 실제 Kafka 복구를 수행하지 않는다.
    """
    _require_int(driver_count, "driver_count")
    _require_int(next_offset, "next_offset")
    if driver_count < 0:
        raise ValueError("driver_count must be nonnegative")
    rows = _validated_records(records, run_generation)
    if driver_count == 0:
        if rows or driver_min is not None or driver_max is not None:
            raise ValueError("empty driver batch requires empty stage and None bounds")
        return dict(lo=None, hi=None, count=0, next_offset=next_offset)
    _require_int(driver_min, "driver_min")
    _require_int(driver_max, "driver_max")
    if driver_count != driver_max - driver_min + 1 or driver_min != next_offset:
        raise ValueError("driver range is not contiguous from next_offset")
    if len(rows) != driver_count:
        raise ValueError("stage count differs from driver_count")
    if rows[0]["offset"] != driver_min or rows[-1]["offset"] != driver_max:
        raise ValueError("stage bounds differ from driver bounds")
    for index, row in enumerate(rows):
        if row["offset"] != driver_min + index:
            raise ValueError("stage offsets are not contiguous")
    return dict(lo=driver_min, hi=driver_max, count=driver_count,
                next_offset=driver_max + 1)

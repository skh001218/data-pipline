"""기획서 6.3의 real 데이터셋 이름을 검증한다."""

REAL_DATASETS = frozenset({
    "bronze_real",
    "bronze_stream",
    "silver_events",
    "quarantine_bronze_split",
    "quarantine_silver",
})


def validate_real_dataset(name: object) -> str:
    """허용된 real 데이터셋 이름을 입력 그대로 반환한다."""
    # 입력을 변환하지 않고 내장 문자열 전체를 고정 허용 목록과 비교한다.
    if type(name) is not str or name not in REAL_DATASETS:
        raise ValueError("허용되지 않는 real 데이터셋 이름")
    return name

"""기획서 v9 6.1의 출력량과 가용 디스크를 검사한다."""


def check_output_budget(
    *,
    output_bytes: int,
    max_output_bytes: int,
    free_bytes: int,
    min_free_bytes: int,
) -> None:
    """출력량이 상한을 넘거나 가용 디스크가 하한에 못 미치면 ValueError를 낸다."""
    # 호출자가 staging에서 측정한 바이트 값과 호출자가 지정한 한도를 검사한다.
    for argument, value, minimum in (
        ("output_bytes", output_bytes, 0),
        ("max_output_bytes", max_output_bytes, 1),
        ("free_bytes", free_bytes, 0),
        ("min_free_bytes", min_free_bytes, 0),
    ):
        if type(value) is not int or value < minimum:
            raise ValueError(f"{argument}는 {minimum} 이상의 내장 정수여야 합니다")

    if output_bytes > max_output_bytes:
        raise ValueError("출력량이 최대 허용 바이트를 초과했습니다")
    if free_bytes < min_free_bytes:
        raise ValueError("가용 디스크가 최소 요구 바이트에 못 미칩니다")

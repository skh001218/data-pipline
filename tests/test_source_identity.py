"""원본 이벤트 식별자의 고정 직렬화·입력 계약을 검증한다."""
import pytest


def test_source_event_id_known_vectors():
    # 기대값은 고정 상수여서 구현 함수로 기대값을 다시 계산하지 않는다.
    from ingest.identity import source_event_id

    assert source_event_id("0" * 64, 1) == "0014ab94578f46aac267ddc24503efc56ad0d5941c006f8ca0ef7e5a63c8f17f"
    assert source_event_id("a" * 64, 42) == "ba7b37304e3cb9f89a69f30ebdb57fcaff24f01516546bfb59c6f7bb63c1dbf1"


@pytest.mark.parametrize("file_id,record_no", [
    ("A" * 64, 1), ("g" * 64, 1), ("0" * 63, 1),
    ("0" * 64 + "\n", 1), (None, 1),
    ("0" * 64, 0), ("0" * 64, -1),
    ("0" * 64, True), ("0" * 64, 1.0), ("0" * 64, "1"),
])
def test_source_event_id_rejects_invalid_contract(file_id, record_no):
    # 잘못된 입력을 자동 보정하지 않고 호출자에게 오류를 돌려준다.
    from ingest.identity import source_event_id

    with pytest.raises(ValueError):
        source_event_id(file_id, record_no)

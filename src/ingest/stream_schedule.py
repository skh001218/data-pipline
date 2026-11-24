"""주입된 대기·관측 callback으로 정상 interval 재생의 wire만 준비한다.

원문 입력과 세대 manifest, 실제 송신 및 저장은 호출자 소유다.
"""

import re
from collections.abc import Iterator

from ingest.stream_checkpoint import _int64
from ingest.stream_replay import encode_replay_record, replay_event_us


_ROW_KEYS = frozenset((
    "event_id", "session_key", "original_event_ts", "original_us",
    "event_type", "category_id", "price",
))


def iter_interval_replay(rows, *, run_generation, T0_us, t0_us, num, den,
                         replay_batch_id, wait_until_us,
                         clock_us) -> Iterator[tuple[bytes, bytes]]:
    """공통 설정은 즉시, 행은 한 건씩 검증해 wait→clock→wire 순서를 지킨다."""
    # generator 본문 밖에서 검사하므로 SDK 생성 전 공통 오류를 발견한다.
    replay_event_us(T0_us=T0_us, t0_us=t0_us, original_us=t0_us,
                    num=num, den=den)
    if (not isinstance(run_generation, str)
            or re.fullmatch(r"[A-Za-z0-9_-]+", run_generation) is None):
        raise ValueError("invalid run_generation")
    if len("shop.events.replay." + run_generation) > 249:
        raise ValueError("topic exceeds Kafka name limit")
    if not isinstance(replay_batch_id, str) or not replay_batch_id:
        raise ValueError("replay_batch_id must be a nonempty str")
    if not callable(wait_until_us) or not callable(clock_us):
        raise ValueError("wait_until_us and clock_us must be callable")
    iterator = iter(rows)

    def generate():
        for row in iterator:
            if type(row) is not dict:
                raise ValueError("interval row must be an exact seven-key dict")
            # 허용된 값은 불변 scalar이며, 원래 dict의 callback 중 변경을 격리한다.
            snapshot = row.copy()
            if snapshot.keys() != _ROW_KEYS:
                raise ValueError("interval row must be an exact seven-key dict")
            planned_us = replay_event_us(
                T0_us=T0_us, t0_us=t0_us, original_us=snapshot["original_us"],
                num=num, den=den)
            common = dict(snapshot, run_generation=run_generation,
                          T0_us=T0_us, t0_us=t0_us, num=num, den=den,
                          replay_batch_id=replay_batch_id)
            # planned_us를 넣은 DTO는 선검증용이며 실제 송신·관측 시각이 아니다.
            # 원문과 변환 시각의 wire 검증을 모두 통과한 뒤에만 대기한다.
            encode_replay_record(**common, sent_at_us=planned_us)
            # 이미 지난 deadline의 즉시 반환은 waiter 책임이며 계획은 재기준하지 않는다.
            wait_until_us(planned_us)
            sent_at_us = clock_us()
            if not _int64(sent_at_us):
                raise ValueError("clock_us must return nonnegative int64")
            if sent_at_us < planned_us:
                raise ValueError("clock_us precedes scheduled deadline")
            # 예외는 재시도 없이 원객체 그대로 전파하고 다음 행은 소비하지 않는다.
            yield encode_replay_record(**common, sent_at_us=sent_at_us)

    return generate()

"""v8 9.4 세대 분리 논리 검산 (순수 Python, Kafka 통합 실행 아님).

같은 원본 구간(같은 source_event_id)을 두 세대에서 재생한다.
- 공유 토픽 + 토픽 시작부터 읽기(v7 방식): 두 번째 세대의 새 레코드가 duplicate가 되는지 재현
- 세대 전용 토픽(v8 방식): 두 번째 세대가 자기 레코드를 모두 accepted 하는지 확인
- 다른 세대 메시지가 섞이면 run_generation 검사로 중단하는지 확인
"""
import stream_sink_sim_v6 as S


def records(gen, base_t, base_off=0):
    return [dict(offset=base_off + i, eid=f"src{i}", t=base_t + i * 5, kafka_ts=base_t + i * 5,
                 cat="A", bad=False, gen=gen) for i in range(20)]


class GenSink(S.SinkV6):
    def __init__(self, gen, start_offset=0):
        super().__init__(query_name=f"q-{gen}", start_offset=start_offset)
        self.gen = gen

    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        for o in range(lo, hi + 1):
            r = self.stage.get((bid, o))
            if r is not None and r["gen"] != self.gen:
                raise RuntimeError("run_generation 불일치 → 배치 실패, 시험 중단")
        return super().commit_batch(bid, lo, hi, wall_clock, crash)


def consume(sink, recs):
    sink.write_stage(0, recs)
    sink.commit_batch(0, recs[0]["offset"], recs[-1]["offset"])
    return sink.db["records"]


if __name__ == "__main__":
    g1, g2 = records("g1", 10_000), records("g2", 50_000, base_off=20)
    shared = S.SinkV6()                                   # v7: 공유 토픽 처음부터, 세대 검사 없음
    cls = consume(shared, g1 + g2)
    print("v7 공유 토픽: 두 번째 세대 분류 =", sorted(set(cls[o] for o in range(20, 40))))
    own = GenSink("g2")                                   # v8: 세대 전용 토픽(오프셋 0부터 g2만)
    cls = consume(own, records("g2", 50_000))
    print("v8 전용 토픽: 두 번째 세대 분류 =", sorted(set(cls.values())))
    mixed = GenSink("g2")
    try:
        consume(mixed, records("g1", 10_000)[:3] + [dict(r, offset=r["offset"] + 3) for r in records("g2", 50_000)])
        print("다른 세대 혼입: 통과(결함)")
    except RuntimeError as e:
        print("다른 세대 혼입:", e)

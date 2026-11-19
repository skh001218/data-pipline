"""
스트리밍 sink 설계 규칙 시뮬레이션 v6 (기획서 v6 9.4 검증용)

순수 Python 논리 모델이다. Spark·Kafka·PostgreSQL 통합 실행 결과가 아니다.

v3 대비 추가:
- 수신 시각은 Kafka 레코드 타임스탬프(LogAppendTime)로 레코드에 고정 저장된 값만 사용. 재시도 때 벽시계가 바뀌어도 분류 불변.
- stage 쓰기: task 재시도로 같은 레코드가 여러 번 들어와도 (query, batch, partition, offset) 키로 멱등. stage가 배치 오프셋 범위를 빠짐없이 덮지 않으면 최종 커밋 거부.
- 빈 배치, accepted 0건, 빈 토픽의 의미 정의.
- finalize: 캡처한 종료 오프셋(배타적 끝)까지 장부가 틈 없이 덮는지 확인. finalized 이후 새 배치는 처리 거부(이미 커밋된 배치 재호출은 skip).
- 검사기: 최종 경계, 확정 창 집합의 정확한 일치, 확정된 창 값의 이후 불변성, 커밋 순서, 고정 기대값 fixture.
"""
import copy
import random
from collections import Counter

WIN = 60
H = 600
FUT = 300


def ws(t):
    return t - (t % WIN)


def we(t):
    return ws(t) + WIN


class FinalizedError(Exception):
    pass


class StageIncomplete(Exception):
    pass


class SinkV6:
    def __init__(self, query_name="q-gen1", start_offset=0):
        self.query = query_name
        self.start_offset = start_offset
        self.stage = {}           # (batch_id, offset) -> record  (멱등 키)
        self.db = dict(
            ledger={},            # batch_id -> dict(lo, hi, F_prev, F_new, seq, empty)
            seq=0,
            records={},
            accepted={},
            max_t=None,
            F=float("-inf"),
            metrics={},
            finalized=set(),
            status="running",
        )
        self.finalized_history = []   # (seq, {win: metric snapshot}) 검사용

    # executor 단계: task 재시도로 같은 레코드가 여러 번 올 수 있음
    def write_stage(self, batch_id, recs, task_retry_dup=False):
        for r in recs:
            self.stage[(batch_id, r["offset"])] = r          # 같은 키는 덮어씀 (멱등)
        if task_retry_dup:
            for r in recs[: max(1, len(recs) // 3)]:
                self.stage[(batch_id, r["offset"])] = r

    def _recompute(self, db, wins):
        for w in wins:
            for k in [k for k in db["metrics"] if k[0] == w]:
                del db["metrics"][k]
        for eid, (t, cat, off) in db["accepted"].items():
            w = ws(t)
            if w in wins:
                for key in ((w, "events", ""), (w, "events_by_cat", cat)):
                    db["metrics"][key] = db["metrics"].get(key, 0) + 1

    def commit_batch(self, batch_id, lo, hi, wall_clock=None, crash=None):
        """드라이버의 단일 최종 트랜잭션. [lo, hi]는 Spark가 알려준 배치 오프셋 범위(빈 배치는 lo > hi).
        wall_clock은 일부러 받지만 분류에 쓰지 않는다(수신 시각은 레코드에 고정)."""
        db = copy.deepcopy(self.db)
        if batch_id in db["ledger"]:
            return "skipped"
        if db["status"] == "finalized":
            raise FinalizedError("종료된 실행 세대에는 새 배치를 받지 않음")
        # 드라이버가 배치 DataFrame에서 따로 계산한 (min, max, count) = (lo, hi, hi-lo+1)
        staged = sorted(o for (b, o) in self.stage if b == batch_id)
        expected_n = hi - lo + 1 if hi >= lo else 0
        prev_hi = max((v["hi"] for v in db["ledger"].values() if not v["empty"]), default=self.start_offset - 1)
        if len(staged) != expected_n:
            raise StageIncomplete("stage 행 수 ≠ 드라이버 count → 커밋 거부")
        if expected_n and (staged[0] != lo or staged[-1] != hi):
            raise StageIncomplete("stage 오프셋 범위 ≠ 드라이버 범위 → 커밋 거부")
        if expected_n and lo != prev_hi + 1:
            raise StageIncomplete("min offset ≠ 장부 직전 max + 1 → 커밋 거부")
        recs = [self.stage[(batch_id, o)] for o in range(lo, hi + 1)]
        F_prev = db["F"]
        seen = set(db["accepted"])
        new_acc = []
        for r in recs:                                   # 오프셋 순
            if r["bad"]:
                c = "malformed"
            elif r["t"] > r["kafka_ts"] + FUT:
                c = "future"
            elif r["eid"] in seen:
                c = "duplicate"
            elif we(r["t"]) <= F_prev:
                c = "late"
            else:
                c = "accepted"
                seen.add(r["eid"])
                new_acc.append(r)
            db["records"][r["offset"]] = c
        for r in new_acc:
            db["accepted"][r["eid"]] = (r["t"], r["cat"], r["offset"])
        self._recompute(db, {ws(r["t"]) for r in new_acc})
        if new_acc:
            m = max(r["t"] for r in new_acc)
            db["max_t"] = m if db["max_t"] is None else max(db["max_t"], m)
        F_new = F_prev if db["max_t"] is None else max(F_prev, db["max_t"] - H)
        for w in {k[0] for k in db["metrics"]}:
            if w + WIN <= F_new:
                db["finalized"].add(w)
        db["F"] = F_new
        db["seq"] += 1
        db["ledger"][batch_id] = dict(lo=lo, hi=hi, F_prev=F_prev, F_new=F_new, seq=db["seq"], empty=lo > hi)
        if crash == "before_commit":
            return "crashed"
        self.db = db
        snap = {w: {k: v for k, v in db["metrics"].items() if k[0] == w} for w in db["finalized"]}
        self.finalized_history.append((db["seq"], snap))
        if crash == "after_commit":
            return "crashed_after_commit"
        return "committed"

    def finalize(self, end_exclusive):
        """end_exclusive: finalize 직전에 캡처한 토픽 끝 오프셋(다음에 쓸 오프셋)."""
        db = copy.deepcopy(self.db)
        if db["status"] == "finalized":
            return "already"
        covered = sorted((v["lo"], v["hi"]) for v in db["ledger"].values() if not v["empty"])
        nxt = self.start_offset
        for lo, hi in covered:
            if lo != nxt:
                return "not_ready"
            nxt = hi + 1
        if nxt != end_exclusive:
            return "not_ready"
        if db["max_t"] is not None:
            db["F"] = max(db["F"], we(db["max_t"]))
        for w in {k[0] for k in db["metrics"]}:
            if w + WIN <= db["F"]:
                db["finalized"].add(w)
        db["status"] = "finalized"
        self.db = db
        return "finalized"


# ------------------------------------------------------------ 독립 참조 계산
def reference(raw, ledger):
    """입력 사실만 사용: raw(오프셋·Kafka 타임스탬프 포함 원문), 장부의 배치 범위와 커밋 순서."""
    by_off = {r["offset"]: r for r in raw}
    order = sorted(ledger.items(), key=lambda kv: kv[1]["seq"])
    first_acc = {}                                    # eid -> offset
    cls = {}
    F = None
    max_t = None
    F_hist = {}
    for bid, b in order:
        F_start = F
        for off in range(b["lo"], b["hi"] + 1):
            r = by_off[off]
            if r["bad"]:
                k = "malformed"
            elif r["t"] - r["kafka_ts"] > FUT:
                k = "future"
            elif r["eid"] in first_acc:
                k = "duplicate"
            elif F_start is not None and (r["t"] // WIN + 1) * WIN <= F_start:
                k = "late"
            else:
                k = "accepted"
                first_acc[r["eid"]] = off
                max_t = r["t"] if max_t is None else max(max_t, r["t"])
            cls[off] = k
        if max_t is not None:
            cand = max_t - H
            F = cand if F is None else max(F, cand)
        F_hist[bid] = (F_start, F)
    met = Counter()
    for eid, off in first_acc.items():
        r = by_off[off]
        w = (r["t"] // WIN) * WIN
        met[(w, "events", "")] += 1
        met[(w, "events_by_cat", r["cat"])] += 1
    F_final = F
    if max_t is not None:
        F_final = max(F if F is not None else float("-inf"), (max_t // WIN + 1) * WIN)
    fin = {w for (w, _, _) in met if w + WIN <= F_final} if F_final is not None else set()
    return cls, set(first_acc), dict(met), F_hist, F_final, fin


# ------------------------------------------------------------ 스트림·실행
def make_stream(rng, n=300, base=0):
    sent, now = [], 1_000_000
    for i in range(n):
        now += rng.randint(0, 20)
        t = now - rng.choice([0] * 8 + [rng.randint(0, 2000)])
        if rng.random() < 0.02:
            t = now + 10_000
        sent.append(dict(eid=f"e{i}", t=t, cat=rng.choice("ABC"), kafka_ts=now, bad=rng.random() < 0.02))
        if rng.random() < 0.08:
            old = dict(rng.choice(sent))
            old["kafka_ts"] = now + rng.randint(0, 3000)
            sent.append(old)
    return [dict(s, offset=base + i) for i, s in enumerate(sent)]


def run(rng, recs, sink):
    """lo/hi와 종료값을 리스트 인덱스가 아니라 실제 레코드 오프셋으로 만든다(비영 시작 지원)."""
    i, bid = 0, 0
    while i < len(recs):
        size = rng.choice([0] + list(range(1, 26)))          # 빈 배치 포함
        batch = recs[i:i + size]
        if batch:
            lo, hi = batch[0]["offset"], batch[-1]["offset"]
        else:
            lo, hi = recs[i]["offset"], recs[i]["offset"] - 1  # 빈 범위
        while True:
            sink.write_stage(bid, batch, task_retry_dup=rng.random() < 0.3)
            crash = rng.choice([None, None, None, "before_commit", "after_commit"])
            res = sink.commit_batch(bid, lo, hi, wall_clock=rng.randint(0, 10 ** 9), crash=crash)
            if res in ("committed", "skipped"):
                break
            if res == "crashed_after_commit":
                assert sink.commit_batch(bid, lo, hi, wall_clock=rng.randint(0, 10 ** 9)) == "skipped"
                break
        i += len(batch)
        bid += 1
    end = (recs[-1]["offset"] + 1) if recs else sink.start_offset
    assert sink.finalize(end) == "finalized"
    assert sink.finalize(end) == "already"


def check(raw, sink, start_offset, end_offset_exclusive):
    """start/end는 검사 대상과 독립적으로 캡처한 Kafka 구간(raw의 실제 오프셋에서 얻음)."""
    db = sink.db
    e = []
    span = set(range(start_offset, end_offset_exclusive))
    if {r["offset"] for r in raw} != span:
        e.append("원문이 캡처 구간을 정확히 덮지 않음")
    if set(db["records"]) != span:
        e.append("received_records가 캡처 구간을 정확히 덮지 않음")
    covered = set()
    for b in db["ledger"].values():
        if not b["empty"]:
            rng_ = set(range(b["lo"], b["hi"] + 1))
            if covered & rng_:
                e.append("장부 범위 겹침")
            covered |= rng_
    if covered != span:
        e.append("장부 범위가 캡처 구간과 다름")
    by_off = {r["offset"]: r for r in raw}
    for eid, (t_, cat, off) in db["accepted"].items():
        r = by_off.get(off)
        if r is None or (r["eid"], r["t"], r["cat"]) != (eid, t_, cat):
            e.append("수용 이벤트 payload가 원문과 다름")
            break
    cls, acc, met, F_hist, F_final, fin = reference(raw, db["ledger"])
    if any(db["records"].get(o) != c for o, c in cls.items()):
        e.append("분류 불일치")
    if set(db["accepted"]) != acc:
        e.append("수용 집합 불일치")
    if db["metrics"] != met:
        e.append("지표 불일치")
    for bid, b in db["ledger"].items():
        Fs, Fn = F_hist[bid]
        Fs = float("-inf") if Fs is None else Fs
        Fn = float("-inf") if Fn is None else Fn
        if (b["F_prev"], b["F_new"]) != (Fs, Fn):
            e.append("배치 경계 불일치")
            break
    if (F_final if F_final is not None else float("-inf")) != db["F"]:
        e.append("최종 경계 불일치")
    if db["finalized"] != fin:
        e.append("확정 창 집합 불일치")
    led = sorted(db["ledger"].values(), key=lambda b: b["seq"])
    nxt = start_offset
    for b in led:
        if b["empty"]:
            continue
        if b["lo"] != nxt:
            e.append("커밋 순서·오프셋 범위 불일치")
            break
        nxt = b["hi"] + 1
    for seq, snap in sink.finalized_history:
        for w, vals in snap.items():
            now = {k: v for k, v in db["metrics"].items() if k[0] == w}
            if now != vals:
                e.append("확정된 창 값이 이후 변경됨")
                break
    if db["status"] != "finalized":
        e.append("상태 미종료")
    return e, Counter(cls.values())


# ------------------------------------------------------------ 고정 기대값 fixture
def fixture_tests():
    out = []
    R = lambda off, eid, t, ts, cat="A", bad=False: dict(offset=off, eid=eid, t=t, kafka_ts=ts, cat=cat, bad=bad)
    raw = [
        R(0, "a", 100, 100),          # accepted, 창 60
        R(1, "b", 1000, 1000),        # accepted → max 1000, F = 400
        R(2, "c", 120, 1010),         # 창 [120,180) 종료 180 ≤ 400 → late
        R(3, "a", 100, 1020),         # duplicate (late보다 우선)
        R(4, "d", 9000, 1030),        # future
        R(5, "e", 0, 0, bad=True),    # malformed
        R(6, "f", 1100, 1100),        # accepted
    ]
    s = SinkV6()
    plan = [(0, 0, 1), (1, 2, 1), (2, 2, 3), (3, 4, 6)]       # (batch, lo, hi) — batch1은 빈 배치
    for bid, lo, hi in plan:
        s.write_stage(bid, raw[lo:hi + 1])
        assert s.commit_batch(bid, lo, hi) == "committed"
    exp = {0: "accepted", 1: "accepted", 2: "late", 3: "duplicate", 4: "future", 5: "malformed", 6: "accepted"}
    out.append(("fixture 분류", s.db["records"] == exp))
    out.append(("fixture 배치0 이후 경계 F=400", s.db["ledger"][0]["F_new"] == 400))
    out.append(("fixture 빈 배치는 경계 불변", s.db["ledger"][1]["F_prev"] == s.db["ledger"][1]["F_new"] == 400))
    out.append(("fixture finalize 전 범위 미완료면 거부", s.finalize(8) == "not_ready"))
    out.append(("fixture finalize", s.finalize(7) == "finalized"))
    out.append(("fixture 최종 경계 = 마지막 창 끝 1140", s.db["F"] == 1140))
    try:
        s.write_stage(9, [R(7, "g", 1200, 1200)])
        s.commit_batch(9, 7, 7)
        out.append(("fixture finalize 후 새 배치 거부", False))
    except FinalizedError:
        out.append(("fixture finalize 후 새 배치 거부", True))
    out.append(("fixture finalize 후 기존 배치 재호출 skip", s.commit_batch(0, 0, 1) == "skipped"))
    e = SinkV6()
    out.append(("빈 토픽 finalize", e.finalize(0) == "finalized" and e.db["finalized"] == set()))
    m = SinkV6()
    m.write_stage(0, [R(0, "x", 0, 0, bad=True)])
    m.commit_batch(0, 0, 0)
    out.append(("accepted 0건 finalize", m.finalize(1) == "finalized" and m.db["max_t"] is None))
    p = SinkV6()
    p.write_stage(0, raw[0:1])
    try:
        p.commit_batch(0, 0, 1)
        out.append(("stage 누락 시 커밋 거부", False))
    except StageIncomplete:
        out.append(("stage 누락 시 커밋 거부", True))
    # 벽시계 변화에도 분류 불변
    a, b = SinkV6(), SinkV6()
    for sk, clk in ((a, 0), (b, 10 ** 9)):
        sk.write_stage(0, raw[0:7])
        sk.commit_batch(0, 0, 6, wall_clock=clk)
    out.append(("벽시계가 달라도 분류 동일", a.db["records"] == b.db["records"]))
    # stage 범위 검사 fixture (V4-M2)
    def stage_case(stage_offs, lo, hi, pre=None):
        s = SinkV6()
        if pre:
            s.write_stage(0, raw[pre[0]:pre[1] + 1]); s.commit_batch(0, pre[0], pre[1])
        s.write_stage(1, [raw[o] for o in stage_offs])
        try:
            s.commit_batch(1, lo, hi); return "committed"
        except StageIncomplete:
            return "refused"
    out.append(("stage 앞부분 누락 거부", stage_case([1, 2], 0, 2) == "refused"))
    out.append(("stage 중간 누락 거부", stage_case([0, 2], 0, 2) == "refused"))
    out.append(("stage 범위 밖 여분 행 거부", stage_case([0, 1, 2, 3], 0, 2) == "refused"))
    out.append(("첫 배치가 시작 오프셋이 아니면 거부", stage_case([1, 2], 1, 2) == "refused"))
    out.append(("이전 배치와 겹치면 거부", stage_case([1, 2], 1, 2, pre=(0, 1)) == "refused"))
    out.append(("정상 연속 배치는 커밋", stage_case([2, 3], 2, 3, pre=(0, 1)) == "committed"))
    s = SinkV6(); s.write_stage(0, raw[0:2]); s.commit_batch(0, 0, 1)
    out.append(("같은 배치 재호출 skip", s.commit_batch(0, 0, 1) == "skipped"))
    # 검사기 자체 fixture (V4-M1)
    s = SinkV6(); s.write_stage(0, raw[0:1]); s.commit_batch(0, 0, 0); s.finalize(1)
    errs, _ = check(raw[0:2], s, 0, 2)
    out.append(("검사기: 원문 꼬리 누락 처리 탐지", bool(errs)))
    s = SinkV6(); s.write_stage(0, raw[0:2]); s.commit_batch(0, 0, 1); s.finalize(2)
    eid = next(iter(s.db["accepted"])); t_, c_, o_ = s.db["accepted"][eid]
    s.db["accepted"][eid] = (t_, "Z", o_)
    errs, _ = check(raw[0:2], s, 0, 2)
    out.append(("검사기: 수용 payload 훼손 탐지", bool(errs)))
    # 비영 시작 오프셋 (V5-M1)
    nz = [dict(r, offset=r["offset"] + 10) for r in raw]
    s = SinkV6(start_offset=10)
    s.write_stage(0, nz[0:1]); s.commit_batch(0, 10, 10); s.finalize(11)
    errs, _ = check(nz[0:1], s, 10, 11)
    out.append(("비영 시작 [10,11) 정상 처리 통과", errs == []))
    s = SinkV6(start_offset=10)
    s.write_stage(0, nz[0:2]); s.commit_batch(0, 10, 11); s.finalize(12)
    errs, _ = check(nz[0:2], s, 10, 12)
    out.append(("비영 시작 [10,12) 정상 처리 통과", errs == []))
    s = SinkV6(start_offset=10)
    ok = s.finalize(10) == "finalized"
    errs, _ = check([], s, 10, 10)
    out.append(("빈 비영 구간 [10,10) 통과", ok and errs == []))
    s = SinkV6(start_offset=10)
    s.write_stage(0, nz[1:2])
    try:
        s.commit_batch(0, 11, 11); out.append(("비영 시작에서 첫 배치가 11부터면 거부", False))
    except StageIncomplete:
        out.append(("비영 시작에서 첫 배치가 11부터면 거부", True))
    return out


if __name__ == "__main__":
    print("[고정 기대값 fixture]")
    for name, ok in fixture_tests():
        print(f"  {name}: {ok}")
    rng = random.Random(20261118)
    N, fails, total = 500, 0, Counter()
    for k in range(N):
        base = 0 if k % 2 == 0 else rng.randint(1, 10 ** 6)     # 절반은 비영 시작
        recs = make_stream(rng, base=base)
        s = SinkV6(start_offset=base)
        run(rng, recs, s)
        errs, c = check(recs, s, min(r["offset"] for r in recs), max(r["offset"] for r in recs) + 1)
        total += c
        if errs:
            fails += 1
            print("  실패:", errs[:3])
    print(f"[무작위 시험] 스트림 {N}개(절반은 비영 시작 오프셋, 빈 배치·stage 중복 쓰기·장애·벽시계 변화 포함), 실패 {fails}개")
    print("  분류 합계:", dict(total))

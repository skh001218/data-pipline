"""
스트리밍 sink 설계 규칙 시뮬레이션 (기획서 v3 9.4 검증용)

실제 Spark·Kafka·PostgreSQL 실행이 아니라, 설계 규칙의 논리만 검사하는 순수 Python 모델이다.

1) Veri가 v2에서 지적한 세 반례를 v2 규칙으로 재현한다.
2) v3 규칙(구현 모델)과 독립적으로 작성한 참조 계산을 무작위 스트림·무작위 배치 분할·
   무작위 장애(커밋 전 / 커밋 후 체크포인트 전 종료)에서 비교한다.
"""
import copy
import random
from collections import Counter, defaultdict

WIN = 60    # 1분 창 (초)
H = 600     # 확정 지연 H (초)
FUT = 300   # 미래 허용 (초)


def win_start(t):
    return t - (t % WIN)


def win_end(t):
    return win_start(t) + WIN


# ---------------------------------------------------------------- v3 구현 모델
class SinkV3:
    """foreachBatch 1회 = DB 트랜잭션 1회. 상태는 커밋 시에만 반영된다."""

    def __init__(self, query_name="q-gen1"):
        self.query = query_name
        self.db = dict(
            ledger={},            # batch_id -> (min_offset, max_offset, F_prev, F_new)
            records={},           # offset -> class
            accepted={},          # event_id -> (t, cat, offset)
            max_t=None,
            F=float("-inf"),
            metrics={},           # (win_start, metric, dim) -> count
            finalized=set(),      # win_start
            status="running",
        )

    def _recompute(self, db, wins):
        for w in wins:
            for k in [k for k in db["metrics"] if k[0] == w]:
                del db["metrics"][k]
        for eid, (t, cat, off) in db["accepted"].items():
            w = win_start(t)
            if w in wins:
                for key in ((w, "events", ""), (w, "events_by_cat", cat)):
                    db["metrics"][key] = db["metrics"].get(key, 0) + 1

    def process_batch(self, batch_id, recs, crash=None):
        """recs: list of dict(offset, eid, t, cat, recv, bad). crash in {None,'before_commit','after_commit'}"""
        db = copy.deepcopy(self.db)              # 트랜잭션 시작 (진행 행 잠금 가정)
        if batch_id in db["ledger"]:              # 이미 커밋된 배치 → 건너뜀
            return "skipped"
        F_prev = db["F"]                          # 배치 시작 경계를 배치 전체에 적용 (H-D)
        seen = set(db["accepted"])
        new_acc = []
        for r in sorted(recs, key=lambda r: r["offset"]):   # 고정 분류 순서
            if r["bad"]:
                c = "malformed"
            elif r["t"] > r["recv"] + FUT:
                c = "future"
            elif r["eid"] in seen:
                c = "duplicate"
            elif win_end(r["t"]) <= F_prev:
                c = "late"
            else:
                c = "accepted"
                seen.add(r["eid"])
                new_acc.append(r)
            db["records"][r["offset"]] = c
        for r in new_acc:
            db["accepted"][r["eid"]] = (r["t"], r["cat"], r["offset"])
        # 이번 배치가 바꾼 모든 창 재집계 (경계 갱신 전, H-A)
        self._recompute(db, {win_start(r["t"]) for r in new_acc})
        if new_acc:
            m = max(r["t"] for r in new_acc)
            db["max_t"] = m if db["max_t"] is None else max(db["max_t"], m)
        F_new = F_prev if db["max_t"] is None else max(F_prev, db["max_t"] - H)
        for w in {k[0] for k in db["metrics"]}:
            if w + WIN <= F_new:
                db["finalized"].add(w)
        db["F"] = F_new
        offs = [r["offset"] for r in recs]
        db["ledger"][batch_id] = (min(offs), max(offs), F_prev, F_new)
        if crash == "before_commit":
            return "crashed"                      # 롤백: self.db 그대로
        self.db = db                              # 커밋
        if crash == "after_commit":
            return "crashed_after_commit"         # 체크포인트 미기록 → 같은 batch_id 재실행
        return "committed"

    def finalize(self):
        db = copy.deepcopy(self.db)
        if db["status"] == "finalized":
            return
        if db["max_t"] is not None:
            db["F"] = max(db["F"], win_end(db["max_t"]))      # 마지막 창의 종료 시각까지 (H-B)
        for w in {k[0] for k in db["metrics"]}:
            if w + WIN <= db["F"]:
                db["finalized"].add(w)
        db["status"] = "finalized"
        self.db = db


# ---------------------------------------------------------------- 독립 참조 계산
def reference(all_recs, ledger):
    """구현의 판정을 쓰지 않고, 입력 사실(배치별 오프셋 범위·커밋 순서)만으로 기대값 계산."""
    by_off = {r["offset"]: r for r in all_recs}
    batches = sorted(ledger.items(), key=lambda kv: kv[1][0])
    max_t = None
    F = float("-inf")
    acc = {}
    cls = {}
    expected_F = []
    for bid, (lo, hi, _, _) in batches:
        F_start = F
        for off in range(lo, hi + 1):
            r = by_off[off]
            if r["bad"]:
                cls[off] = "malformed"
            elif r["t"] > r["recv"] + FUT:
                cls[off] = "future"
            elif r["eid"] in acc:
                cls[off] = "duplicate"
            elif (r["t"] // WIN + 1) * WIN <= F_start:
                cls[off] = "late"
            else:
                cls[off] = "accepted"
                acc[r["eid"]] = r
                max_t = r["t"] if max_t is None else max(max_t, r["t"])
        if max_t is not None:
            F = max(F, max_t - H)
        expected_F.append((bid, F_start, F))
    met = Counter()
    for r in acc.values():
        w = (r["t"] // WIN) * WIN
        met[(w, "events", "")] += 1
        met[(w, "events_by_cat", r["cat"])] += 1
    return cls, acc, dict(met), expected_F


# ---------------------------------------------------------------- 스트림 생성·실행
def make_stream(rng, n=300):
    recs, off, now = [], 0, 1_000_000
    sent = []
    for i in range(n):
        now += rng.randint(0, 20)
        t = now - rng.choice([0] * 8 + [rng.randint(0, 2000)])          # 일부 지연
        if rng.random() < 0.02:
            t = now + 10_000                                            # 미래 시각
        eid = f"e{i}"
        sent.append(dict(eid=eid, t=t, cat=rng.choice("ABC"), recv=now, bad=rng.random() < 0.02))
        if rng.random() < 0.08 and sent:                                 # 재전송 (같은 ID)
            old = dict(rng.choice(sent))
            old["recv"] = now + rng.randint(0, 3000)
            sent.append(old)
    for s in sent:
        recs.append(dict(s, offset=off))
        off += 1
    return recs


def run(rng, recs, sink):
    i, bid = 0, 0
    while i < len(recs):
        size = rng.randint(1, 25)
        batch = recs[i:i + size]
        while True:
            crash = rng.choice([None, None, None, "before_commit", "after_commit"])
            res = sink.process_batch(bid, batch, crash)
            if res in ("committed", "skipped"):
                break
            if res == "crashed_after_commit":
                assert sink.process_batch(bid, batch, None) == "skipped"
                break
        i += size
        bid += 1
    sink.finalize()
    sink.finalize()                                                     # 재실행 멱등


def check(recs, sink):
    db = sink.db
    cls, acc, met, expF = reference(recs, db["ledger"])
    errs = []
    if set(db["records"]) != {r["offset"] for r in recs}:
        errs.append("모든 오프셋이 정확히 한 번 분류되지 않음")
    if db["records"] != cls:
        errs.append("분류가 참조와 다름")
    if set(db["accepted"]) != set(acc):
        errs.append("수용 ID 집합이 참조와 다름")
    if db["metrics"] != met:
        errs.append("지표가 참조와 다름")
    led = sorted(db["ledger"].values())
    for (lo1, hi1, *_), (lo2, *_r) in zip(led, led[1:]):
        if lo2 != hi1 + 1:
            errs.append("배치 오프셋 범위에 틈 또는 겹침")
    for bid, Fs, Fn in expF:
        if db["ledger"][bid][2:] != (Fs, Fn):
            errs.append("저장된 경계가 참조 경계와 다름")
            break
    Fs = [v[3] for v in led]
    if Fs != sorted(Fs):
        errs.append("경계가 단조 증가하지 않음")
    open_w = {k[0] for k in met} - db["finalized"]
    if open_w:
        errs.append(f"finalize 후 열린 창 {len(open_w)}개")
    return errs, Counter(cls.values())


# ---------------------------------------------------------------- v2 반례 재현
def v2_counterexamples():
    out = []
    # (H-A) v2: 경계를 먼저 올리고 '미확정 창'만 재집계
    F_prev = 0
    old_ev, new_ev = 100, 5000
    max_t = new_ev
    F_new = max(F_prev, max_t - H)
    counted = [t for t in (old_ev, new_ev) if not (win_end(t) <= F_new)]
    out.append(("H-A v2 집계 누락", old_ev not in counted))
    # (H-B) v2: finalize 경계 = max_event_time
    last = 12 * 60 + 5
    out.append(("H-B v2 마지막 창 미확정", not (win_end(last) <= last)))
    # (H-C) v2: 기대 집합 = manifest - late 판정 ID
    first_accepted, retrans_late = "e1", "e1"
    expected = {"e1"} - {retrans_late}
    out.append(("H-C v2 기대 집합에서 정상 ID 소실", first_accepted not in expected))
    return out


def v3_targeted():
    out = []
    s = SinkV3()
    s.process_batch(0, [dict(offset=0, eid="a", t=100, cat="A", recv=5000, bad=False),
                        dict(offset=1, eid="b", t=5000, cat="A", recv=5000, bad=False)])
    out.append(("H-A v3 같은 배치의 오래된 이벤트 집계", s.db["metrics"].get((win_start(100), "events", "")) == 1))
    s2 = SinkV3()
    s2.process_batch(0, [dict(offset=0, eid="x", t=12 * 60 + 5, cat="A", recv=800, bad=False)])
    s2.finalize()
    out.append(("H-B v3 마지막 창 확정", win_start(12 * 60 + 5) in s2.db["finalized"]))
    s3 = SinkV3()
    s3.process_batch(0, [dict(offset=0, eid="e1", t=100, cat="A", recv=100, bad=False)])
    s3.process_batch(1, [dict(offset=1, eid="z", t=9000, cat="A", recv=9000, bad=False)])
    s3.process_batch(2, [dict(offset=2, eid="e1", t=100, cat="A", recv=9100, bad=False)])
    out.append(("H-C v3 재전송은 duplicate, 최초 수용 유지",
                 s3.db["records"][2] == "duplicate" and "e1" in s3.db["accepted"]))
    return out


if __name__ == "__main__":
    print("[v2 반례 재현] True = v2 규칙에서 문제가 발생함")
    for name, ok in v2_counterexamples():
        print(f"  {name}: {ok}")
    print("[v3 표적 검사] True = 해결됨")
    for name, ok in v3_targeted():
        print(f"  {name}: {ok}")
    rng = random.Random(20261118)
    total = Counter()
    fails = 0
    N = 500
    for _ in range(N):
        recs = make_stream(rng)
        sink = SinkV3()
        run(rng, recs, sink)
        errs, c = check(recs, sink)
        total += c
        if errs:
            fails += 1
            print("  실패:", errs[:3])
    print(f"[v3 무작위 시험] 스트림 {N}개, 실패 {fails}개")
    print("  분류 합계:", dict(total))

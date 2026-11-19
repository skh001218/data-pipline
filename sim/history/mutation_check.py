"""검사기가 실제로 오류를 잡는지 확인: v3 구현에 의도적 결함을 넣은 변형을 같은 검사기로 돌린다."""
import random
import stream_sink_sim as s


class BugFinalizeToMax(s.SinkV3):
    def finalize(self):
        db = self.db
        if db["max_t"] is not None:
            db["F"] = max(db["F"], db["max_t"])          # v2 방식
        for w in {k[0] for k in db["metrics"]}:
            if w + s.WIN <= db["F"]:
                db["finalized"].add(w)


class BugLateBeforeDup(s.SinkV3):
    def process_batch(self, batch_id, recs, crash=None):
        # 분류 순서를 late → duplicate로 바꾼 변형
        import copy
        db = copy.deepcopy(self.db)
        if batch_id in db["ledger"]:
            return "skipped"
        F_prev = db["F"]
        seen = set(db["accepted"])
        new_acc = []
        for r in sorted(recs, key=lambda r: r["offset"]):
            if r["bad"]:
                c = "malformed"
            elif r["t"] > r["recv"] + s.FUT:
                c = "future"
            elif s.win_end(r["t"]) <= F_prev:
                c = "late"
            elif r["eid"] in seen:
                c = "duplicate"
            else:
                c = "accepted"
                seen.add(r["eid"])
                new_acc.append(r)
            db["records"][r["offset"]] = c
        for r in new_acc:
            db["accepted"][r["eid"]] = (r["t"], r["cat"], r["offset"])
        self._recompute(db, {s.win_start(r["t"]) for r in new_acc})
        if new_acc:
            m = max(r["t"] for r in new_acc)
            db["max_t"] = m if db["max_t"] is None else max(db["max_t"], m)
        F_new = F_prev if db["max_t"] is None else max(F_prev, db["max_t"] - s.H)
        for w in {k[0] for k in db["metrics"]}:
            if w + s.WIN <= F_new:
                db["finalized"].add(w)
        db["F"] = F_new
        offs = [r["offset"] for r in recs]
        db["ledger"][batch_id] = (min(offs), max(offs), F_prev, F_new)
        if crash == "before_commit":
            return "crashed"
        self.db = db
        return "crashed_after_commit" if crash == "after_commit" else "committed"


class BugNoLedgerSkip(s.SinkV3):
    def process_batch(self, batch_id, recs, crash=None):
        self.db["ledger"].pop(batch_id, None)            # 장부 확인 제거
        return super().process_batch(batch_id, recs, crash)


for cls in (BugFinalizeToMax, BugLateBeforeDup, BugNoLedgerSkip):
    rng = random.Random(7)
    detected = 0
    for _ in range(100):
        recs = s.make_stream(rng)
        sink = cls()
        try:
            s.run(rng, recs, sink)
            errs, _ = s.check(recs, sink)
        except AssertionError:
            errs = ["재실행 건너뜀 실패"]
        detected += bool(errs)
    print(f"{cls.__name__}: 100개 중 {detected}개에서 검사기가 결함 탐지")

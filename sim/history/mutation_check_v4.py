"""v4 검사기가 의도적 결함을 잡는지 확인한다(순수 Python 논리 모델)."""
import random
import stream_sink_sim_v4 as S


class FinalizeToMax(S.SinkV4):          # 종료 경계를 마지막 창 끝이 아니라 최대 시각까지만
    def finalize(self, end_exclusive):
        r = super().finalize(end_exclusive)
        if r == "finalized" and self.db["max_t"] is not None:
            self.db["F"] = self.db["max_t"]
        return r


class LateBeforeDup(S.SinkV4):          # late를 duplicate보다 먼저
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        orig = S.we
        res = super().commit_batch(bid, lo, hi, wall_clock, crash)
        if res == "committed":
            F_prev = self.db["ledger"][bid]["F_prev"]
            for o in range(lo, hi + 1):
                r = self.stage[(bid, o)]
                if self.db["records"][o] == "duplicate" and orig(r["t"]) <= F_prev:
                    self.db["records"][o] = "late"
        return res


class NoLedgerSkip(S.SinkV4):           # 장부 확인 제거 → 재실행 시 이중 처리
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        self.db["ledger"].pop(bid, None)
        return super().commit_batch(bid, lo, hi, wall_clock, crash)


class OverAdvance(S.SinkV4):            # 경계 과대 전진(H를 절반만 적용)
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        res = super().commit_batch(bid, lo, hi, wall_clock, crash)
        if res == "committed" and self.db["max_t"] is not None:
            self.db["F"] = max(self.db["F"], self.db["max_t"] - S.H // 2)
            self.db["ledger"][bid]["F_new"] = self.db["F"]
        return res


class WallClockFuture(S.SinkV4):        # 수신 시각을 재처리 시점 벽시계로 다시 만듦
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        for o in range(lo, hi + 1):
            r = self.stage.get((bid, o))
            if r is not None and wall_clock is not None:
                r = dict(r, kafka_ts=r["kafka_ts"] + (wall_clock % 20000))
                self.stage[(bid, o)] = r
        return super().commit_batch(bid, lo, hi, wall_clock, crash)


class StageAppend(S.SinkV4):            # stage를 키 없이 추가만 함(task 재시도 중복)
    def write_stage(self, bid, recs, task_retry_dup=False):
        super().write_stage(bid, recs, task_retry_dup)
        self.extra = getattr(self, "extra", [])
        if task_retry_dup:
            self.extra += [(bid, r) for r in recs[: max(1, len(recs) // 3)]]

    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        res = super().commit_batch(bid, lo, hi, wall_clock, crash)
        if res == "committed":
            for b, r in getattr(self, "extra", []):
                if b == bid and r["eid"] in self.db["accepted"]:
                    for k in ((S.ws(r["t"]), "events", ""),):
                        self.db["metrics"][k] = self.db["metrics"].get(k, 0) + 1
        return res


class AcceptAfterFinalize(S.SinkV4):    # 종료 후 입력을 받아들임
    def finalize(self, end_exclusive):
        r = super().finalize(end_exclusive)
        if r == "finalized":
            self.db["status"] = "running"
        return r


def after_finalize_probe(sink_cls):
    s = sink_cls()
    rec = dict(offset=0, eid="a", t=100, kafka_ts=100, cat="A", bad=False)
    s.write_stage(0, [rec]); s.commit_batch(0, 0, 0); s.finalize(1)
    try:
        s.write_stage(1, [dict(rec, offset=1, eid="z", t=5000, kafka_ts=5000)])
        s.commit_batch(1, 1, 1)
        return True     # 받아들였으면 결함 탐지
    except S.FinalizedError:
        return False


if __name__ == "__main__":
    for cls in (FinalizeToMax, LateBeforeDup, NoLedgerSkip, OverAdvance, WallClockFuture, StageAppend):
        rng = random.Random(7)
        hit = 0
        for _ in range(100):
            recs = S.make_stream(rng)
            s = cls()
            try:
                S.run(rng, recs, s)
                errs, _ = S.check(recs, s)
            except Exception as ex:          # 실행 중 계약 위반도 탐지로 본다
                errs = [repr(ex)]
            hit += bool(errs)
        print(f"{cls.__name__}: 100개 중 {hit}개 탐지")
    print("AcceptAfterFinalize: 종료 후 입력 수용 탐지 =", after_finalize_probe(AcceptAfterFinalize),
          "/ 정상 구현 오탐 =", after_finalize_probe(S.SinkV4))

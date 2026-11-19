"""v5 검사기가 의도적 결함을 잡는지 확인한다(순수 Python 논리 모델)."""
import random
import stream_sink_sim_v5 as S


class FinalizeToMax(S.SinkV5):          # 종료 경계를 마지막 창 끝이 아니라 최대 시각까지만
    def finalize(self, end_exclusive):
        r = super().finalize(end_exclusive)
        if r == "finalized" and self.db["max_t"] is not None:
            self.db["F"] = self.db["max_t"]
        return r


class LateBeforeDup(S.SinkV5):          # late를 duplicate보다 먼저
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


class NoLedgerSkip(S.SinkV5):           # 장부 확인 제거 → 재실행 시 이중 처리
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        self.db["ledger"].pop(bid, None)
        return super().commit_batch(bid, lo, hi, wall_clock, crash)


class OverAdvance(S.SinkV5):            # 경계 과대 전진(H를 절반만 적용)
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        res = super().commit_batch(bid, lo, hi, wall_clock, crash)
        if res == "committed" and self.db["max_t"] is not None:
            self.db["F"] = max(self.db["F"], self.db["max_t"] - S.H // 2)
            self.db["ledger"][bid]["F_new"] = self.db["F"]
        return res


class WallClockFuture(S.SinkV5):        # 수신 시각을 재처리 시점 벽시계로 다시 만듦
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        for o in range(lo, hi + 1):
            r = self.stage.get((bid, o))
            if r is not None and wall_clock is not None:
                r = dict(r, kafka_ts=r["kafka_ts"] + (wall_clock % 20000))
                self.stage[(bid, o)] = r
        return super().commit_batch(bid, lo, hi, wall_clock, crash)


class StageNoRangeCheck(S.SinkV5):      # 문서의 stage 범위 검사를 빼고 stage에 있는 것만 처리
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        offs = sorted(o for (b, o) in self.stage if b == bid and lo <= o <= hi)
        if offs and (offs[0], offs[-1], len(offs)) != (lo, hi, hi - lo + 1):
            # 범위를 실제 stage에 맞춰 좁혀 버림(누락을 숨김)
            lo, hi = offs[0], offs[-1]
            self.stage = {k: v for k, v in self.stage.items() if not (k[0] == bid and not lo <= k[1] <= hi)}
        return super().commit_batch(bid, lo, hi, wall_clock, crash)

    def write_stage(self, bid, recs, task_retry_dup=False):
        # task 일부 유실 상황: 가끔 마지막 레코드가 stage에 안 들어감
        if len(recs) > 1 and hash((bid, len(recs))) % 4 == 0:
            recs = recs[:-1]
        super().write_stage(bid, recs, task_retry_dup)


class PayloadCorrupt(S.SinkV5):         # 수용 이벤트의 카테고리를 잘못 저장
    def commit_batch(self, bid, lo, hi, wall_clock=None, crash=None):
        res = super().commit_batch(bid, lo, hi, wall_clock, crash)
        if res == "committed":
            for eid, (t_, c, o) in list(self.db["accepted"].items())[:1]:
                self.db["accepted"][eid] = (t_, c + "_bad", o)
        return res


def wallclock_fixture(sink_cls):
    """고정 fixture를 변형 구현에 직접 적용: 처리 때 벽시계가 달라도 기대 분류가 나와야 함."""
    rec = dict(offset=0, eid="f", t=1000 + S.FUT + 100, kafka_ts=1000, cat="A", bad=False)  # 기대: future
    s = sink_cls(); s.write_stage(0, [rec]); s.commit_batch(0, 0, 0, wall_clock=5000)
    return s.db["records"][0] != "future"     # True면 결함 탐지


class AcceptAfterFinalize(S.SinkV5):    # 종료 후 입력을 받아들임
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
    for cls in (FinalizeToMax, LateBeforeDup, NoLedgerSkip, OverAdvance, WallClockFuture, StageNoRangeCheck, PayloadCorrupt):
        rng = random.Random(7)
        by_ref = by_contract = 0
        for _ in range(100):
            recs = S.make_stream(rng)
            s = cls()
            try:
                S.run(rng, recs, s)
            except Exception:                # 실행 계약 위반(재시도 harness assertion, 종료 불가 등)
                by_contract += 1
                continue
            errs, _ = S.check(recs, s, 0, len(recs))
            by_ref += bool(errs)
        print(f"{cls.__name__}: 100개 중 검사기 탐지 {by_ref} / 실행 계약 위반 탐지 {by_contract} / 합계 {by_ref + by_contract}")
    print("WallClockFuture 고정 fixture 직접 적용 탐지 =", wallclock_fixture(WallClockFuture),
          "/ 정상 구현 오탐 =", wallclock_fixture(S.SinkV5))
    print("AcceptAfterFinalize: 종료 후 입력 수용 탐지 =", after_finalize_probe(AcceptAfterFinalize),
          "/ 정상 구현 오탐 =", after_finalize_probe(S.SinkV5))

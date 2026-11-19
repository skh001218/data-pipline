"""데이터셋 파티션 단일 작성자 잠금: PostgreSQL 세션 advisory lock (기획서 8.5).

사용 계약
- 잠금 전용 autocommit 연결에서만 잡는다(일반 트랜잭션 연결이면 ValueError).
  일반 트랜잭션 연결에서 SQL 오류가 나면 연결이 aborted 상태가 되어 unlock 이 실패하고
  세션 잠금이 남기 때문이다. 업무 SQL 은 다른 연결에서 실행한다.
- 가장 쉬운 사용법은 PartitionLock.connect(conninfo, dataset, partition): 전용 연결을 열고 닫는다.
- 해제(unlock)가 실패하면 연결을 닫아 서버가 잠금을 풀게 한다. 본문에서 난 원래 예외는 그대로 전파한다.
- 프로세스가 죽거나 연결이 끊기면 서버가 세션 잠금을 해제한다.
- 이 클래스는 호출자의 업무 트랜잭션을 rollback 하지 않는다.
- 잠금 연결은 업무 코드에서 닫지 않는다. assert_held() 는 서버의 pg_locks 로 실제 보유를 확인하고,
  연결이 닫혔거나 잠금을 잃었으면 LockLostError 를 낸다. 저장소(publish/cleanup)가 이를 호출한다.
  (네트워크 분할까지 막는 완전한 fencing 은 아니다. 관측 가능한 연결 종료·잠금 상실을 거부하는 수준이다.)
"""
from __future__ import annotations

import hashlib


class LockBusyError(RuntimeError):
    pass


def _key_parts(key: int) -> tuple[int, int]:
    """bigint advisory lock 키 → pg_locks 의 (classid, objid). 상위·하위 32비트."""
    u = key & 0xFFFFFFFFFFFFFFFF
    return u >> 32, u & 0xFFFFFFFF


def lock_key(dataset: str, partition: str) -> int:
    d = hashlib.blake2b(f"lake:{dataset}:{partition}".encode(), digest_size=8).digest()
    return int.from_bytes(d, "big", signed=True)


class PartitionLock:
    def __init__(self, conn, dataset: str, partition: str, *, _owns_conn: bool = False):
        if getattr(conn, "autocommit", False) is not True:
            raise ValueError("PartitionLock 은 잠금 전용 autocommit 연결이 필요함")
        self.conn = conn
        self.key = lock_key(dataset, partition)
        self.held = False
        self._owns_conn = _owns_conn

    @classmethod
    def connect(cls, conninfo: str, dataset: str, partition: str) -> "PartitionLock":
        import psycopg
        return cls(psycopg.connect(conninfo, autocommit=True), dataset, partition, _owns_conn=True)

    def __enter__(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (self.key,))
            ok = cur.fetchone()[0]
        if not ok:
            if self._owns_conn:
                self.conn.close()
            raise LockBusyError(f"다른 작성자가 잠금 보유 중 (key={self.key})")
        self.held = True
        return self

    def assert_held(self) -> None:
        from .local import LockLostError
        if not self.held or self.conn.closed:
            raise LockLostError("잠금 연결이 닫혔거나 잠금을 보유하지 않음")
        classid, objid = _key_parts(self.key)
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
                    " AND classid::bigint = %s AND objid::bigint = %s AND objsubid = 1 AND granted",
                    (classid, objid))
                n = cur.fetchone()[0]
        except Exception as e:
            raise LockLostError(f"잠금 확인 실패: {e!r}") from e
        if n < 1:
            raise LockLostError("서버에서 잠금이 확인되지 않음")

    def __exit__(self, exc_type, exc, tb):
        try:
            if self.held and not self.conn.closed:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
                    if not cur.fetchone()[0]:
                        raise RuntimeError("잠금 해제 실패: 보유하지 않은 잠금")
        except Exception:
            # 해제 실패: 연결을 닫으면 서버가 세션 잠금을 해제한다.
            self.conn.close()
            if exc_type is None:
                raise
        finally:
            self.held = False
            if self._owns_conn and not self.conn.closed:
                self.conn.close()
        return False  # 본문 예외는 그대로 전파

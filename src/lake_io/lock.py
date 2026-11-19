"""데이터셋 파티션 단일 작성자 잠금: PostgreSQL 세션 advisory lock (기획서 8.5).
잠금은 작업 동안 유지되는 DB 연결에서 잡는다. 연결이 끊기면 서버가 잠금을 해제한다."""
from __future__ import annotations

import hashlib


class LockBusyError(RuntimeError):
    pass


def lock_key(dataset: str, partition: str) -> int:
    d = hashlib.blake2b(f"lake:{dataset}:{partition}".encode(), digest_size=8).digest()
    return int.from_bytes(d, "big", signed=True)


class PartitionLock:
    def __init__(self, conn, dataset: str, partition: str):
        self.conn = conn
        self.key = lock_key(dataset, partition)
        self.held = False

    def __enter__(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (self.key,))
            ok = cur.fetchone()[0]
        if not ok:
            raise LockBusyError(f"다른 작성자가 잠금 보유 중 (key={self.key})")
        self.held = True
        return self

    def __exit__(self, *exc):
        if self.held and not self.conn.closed:
            with self.conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
        self.held = False

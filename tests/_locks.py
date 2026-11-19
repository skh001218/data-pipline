"""DB 없이 돌리는 시험용 잠금. 실제 PartitionLock(PostgreSQL) 시험은 test_stage0_docker.py 에 있다.
시험 안에서 작성자가 한 명뿐일 때만 쓴다(상호 배제를 흉내 내지 않음)."""
from lake_io import lock_key


class HeldLock:
    def __init__(self, dataset: str, partition: str):
        self.key = lock_key(dataset, partition)
        self.held = True

    def assert_held(self):
        from lake_io import LockLostError
        if not self.held:
            raise LockLostError("released")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.held = False
        return False

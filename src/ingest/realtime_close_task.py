"""Local R5 task adapter for a caller-owned, frozen Iceberg date snapshot.

Scheduling and durable silver publishing remain the responsibility of B5.
"""

from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from ingest.realtime_close_store import day_start_ms
from ingest.realtime_daily_close import close_day, FINAL_REVISION_BIT, Row


def _canonical(data):
    return json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


@contextmanager
def _day_lock(path):
    with path.open('a+b') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def _persist(path, value):
    # Publish a complete artifact only after fsync; within the date lock no other
    # invocation should race. A hard link also prevents accidental overwrite.
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            handle.write(_canonical(value) + b'\n')
            handle.flush()
            os.fsync(handle.fileno())
            os.link(tmp, path)
            fd = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            tmp.unlink(missing_ok=True)


def run_frozen_close(day, bronze, store, state_dir):
    """Compare then publish, retrying only with the same bronze and original provisional snapshot."""
    start = day_start_ms(day)
    state = Path(state_dir)
    if not state.is_dir():
        raise ValueError('provide an existing scheduler-owned R5 state directory')
    rows = sorted(bronze, key=lambda r: r['event_id'])
    digest = sha256(_canonical(rows)).hexdigest()
    stamp = day.isoformat()
    snapshot = state / f'{stamp}.baseline.json'
    report = state / f'{stamp}.differences.json'
    with _day_lock(state / f'{stamp}.lock'):
        if snapshot.exists():
            saved = json.loads(snapshot.read_bytes())
            if saved['bronze_sha256'] != digest:
                raise ValueError('frozen bronze inputs changed across close retries')
        else:
            baseline = store.read_day(day)
            if any(row['status'] != 'provisional' for row in baseline):
                raise ValueError('cannot close an already finalized date without its saved baseline')
            saved = {'bronze_sha256': digest, 'provisional': baseline}
            _persist(snapshot, saved)

        class Adapter:
            def read_provisional(self, start_ms: int, end_ms: int) -> list[Row]:
                if (start_ms, end_ms) != (start, start + 86_400_000):
                    raise ValueError('date bounds changed in the close task')
                return [dict(r, result=json.dumps(r['result'])) for r in saved['provisional']]

            def write_final(self, day, rows: tuple[Row, ...]) -> None:
                candidate = []
                for row in rows:
                    result, revision = row['result'], row['revision']
                    if not isinstance(result, str) or type(revision) is not int or revision < FINAL_REVISION_BIT:
                        raise ValueError('unexpected final row encoding')
                    candidate.append(dict(row, result=json.loads(result), revision=revision ^ FINAL_REVISION_BIT))
                store.publish_day(day, candidate)

        result = close_day(day, read_bronze=lambda lo, hi: rows, store=Adapter())
        value = {'bronze_sha256': digest, 'day': stamp, 'differences': list(result.differences)}
        if report.exists():
            if json.loads(report.read_bytes()) != value:
                raise RuntimeError('recomputed differences disagree with existing report')
        else:
            _persist(report, value)
        return result

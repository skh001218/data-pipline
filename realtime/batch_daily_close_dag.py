"""Isolated R5 Airflow DAG; opt in with a private, frozen Flink export directory."""
import importlib.util
import json
import os
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronDataIntervalTimetable
import pendulum

from ingest.realtime_batch_daily_close import batch_daily_close
from ingest.realtime_close_store import CloseStore

_B5_LOCK_SHA256 = '683611233b5c5cd9f6cd1cd9e3425854dda6453b660e20e229036e3c288df651'


def _candidate_lock(root):
    path = root / 'refresh_overlap.py'
    source = path.read_bytes()
    if sha256(source).hexdigest() != _B5_LOCK_SHA256:
        raise ValueError('B5 handoff lock helper does not match the verified source')
    # Execute exactly the verified bytes, not a pyc or a second open of the path.
    spec = importlib.util.spec_from_file_location('_r5_b5_refresh_overlap', path)
    if spec is None:
        raise ValueError('cannot load B5 refresh helper')
    module = importlib.util.module_from_spec(spec)
    exec(compile(source, str(path), 'exec'), module.__dict__)
    return module.run_synthetic_refresh_once


def _close(*, data_interval_end):
    end = data_interval_end.in_timezone('UTC')
    if (end.hour, end.minute, end.second, end.microsecond) != (1, 0, 0, 0):
        raise ValueError('daily close requires an interval ending at 01:00 UTC')
    # The timetable fires at 01:00 UTC, but the event date is the previous UTC day.
    day = date(end.year, end.month, end.day) - timedelta(days=1)
    root = Path(os.environ['ELP_R5_CLOSE_ROOT'])
    if (not root.is_absolute() or root.is_symlink() or root.stat().st_uid != os.geteuid()
            or root.stat().st_mode & 0o077):
        raise ValueError('R5 close requires a private local fixture root')
    rows = json.loads((root / f'{day}.bronze.json').read_bytes())
    store = CloseStore('http://127.0.0.1:18123', user='rt_local')
    close = batch_daily_close(day, rows, store, root, refresh_once=_candidate_lock(root))
    if os.environ.get('ELP_R5_VERIFY_LOCAL_REDIS') == '1':
        from redis import Redis
        from ingest.realtime_final_cache import sync_final_cache

        # Redis is derived state. Retry from durable final rows, including when
        # the previous attempt committed ClickHouse but lost the cache response.
        finals = store.read_day(day)
        if len(finals) != len(close.final_rows):
            raise RuntimeError('cannot refresh cache from an incomplete final date')
        with Redis(host='127.0.0.1', port=16379, socket_connect_timeout=3, socket_timeout=3) as client:
            sync_final_cache(finals, client)
    return {'date': day.isoformat(), 'silver_rows': len(close.silver_rows),
            'final_rows': len(close.final_rows), 'differences': len(close.differences)}


with DAG(
    dag_id='batch_daily_close',
    schedule=CronDataIntervalTimetable('0 1 * * *', timezone='UTC'),
    start_date=pendulum.datetime(2024, 1, 1, 1, tz='UTC'),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:
    PythonOperator(task_id='close_frozen_day', python_callable=_close,
                   execution_timeout=timedelta(minutes=2), retries=0)

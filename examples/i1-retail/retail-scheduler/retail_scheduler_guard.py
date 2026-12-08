"""Fail-closed Airflow dispatch for Retail full recompute and daily close."""

from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import file_digest, sha256
from importlib import import_module
import json
import os
from pathlib import Path
import re
import stat

from airflow.sdk.exceptions import AirflowFailException

RECEIPT_DIRECTORY = Path("/opt/retail/receipts")
# Dedicated session advisory lock. Keep distinct from Gold publication and generation locks.
ADMISSION_LOCK = 104_2114_0401


def require(condition, message):
    if not condition:
        raise AirflowFailException(message)


def utc(value):
    stamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    require(isinstance(stamp, datetime) and stamp.utcoffset() is not None,
            "Airflow and receipt intervals need explicit offsets")
    return stamp.astimezone(timezone.utc)


@contextmanager
def regular_file(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "Retail receipt file must be regular")
        yield stream


def check_run_receipt(dag_id, run_id, data_interval_start, data_interval_end):
    require(bool(run_id), "Airflow run ID is required")
    token = sha256(json.dumps([dag_id, run_id], separators=(",", ":")).encode()).hexdigest()
    start = utc(data_interval_start)
    end = utc(data_interval_end)
    try:
        with regular_file(RECEIPT_DIRECTORY / f"{token}.receipt.json") as stream:
            receipt = json.load(stream)
        require((receipt["dag_id"], receipt["run_id"], receipt["generation"]) ==
                (dag_id, run_id, f"airflow:{token}")
                and utc(receipt["interval_start"]) == start
                and utc(receipt["interval_end"]) == end and start < end,
                "Retail receipt identity or interval differs from this Airflow run")
        with regular_file(RECEIPT_DIRECTORY / f"{token}.oracle.json") as stream:
            require(file_digest(stream, "sha256").hexdigest() == receipt["oracle_sha256"],
                    "Retail run oracle hash differs")
    except (OSError, ValueError, TypeError, KeyError):
        raise AirflowFailException("Exact Retail run receipt and oracle are required") from None
    return f"airflow:{token}"


def limit(name):
    value = os.environ.get(name, "")
    require(re.fullmatch(r"[1-9][0-9]{0,17}", value) is not None, f"Set a positive {name}")
    return int(value)


def settings():
    require(os.environ.get("ELP_RETAIL_EXECUTION_ENABLED") == "1", "Retail execution is disabled")
    maximum_runs = limit("ELP_RETAIL_MAX_WORK_GENERATIONS")
    maximum_bytes = limit("ELP_RETAIL_MAX_MART_BYTES")
    reserve_bytes = limit("ELP_RETAIL_RECOMPUTE_RESERVE_BYTES")
    require(reserve_bytes < maximum_bytes, "Retail recompute reserve must be below the mart cap")
    return maximum_runs, maximum_bytes, reserve_bytes


def configured_worker():
    factory = os.environ.get("ELP_RETAIL_GOLD_FACTORY", "")
    require(re.fullmatch(r"(?:[A-Za-z_]\w*\.)*[A-Za-z_]\w*:[A-Za-z_]\w*", factory) is not None,
            "The Dev Retail worker factory is required")
    module, name = factory.split(":")
    worker = getattr(import_module(module), name)()
    require(Path(worker.receipts.directory).resolve() == RECEIPT_DIRECTORY,
            "Retail worker must read the guarded receipt directory")
    return worker


@contextmanager
def capacity(dsn, generation, *, new_generation, reserve_growth, limits):
    import psycopg

    maximum_runs, maximum_bytes, reserve_bytes = limits
    with psycopg.connect(dsn, connect_timeout=5, autocommit=True) as conn:
        with conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            # The session lock persists past this read-only transaction and
            # spans the backend call on its own connection.
            locked, = conn.execute("SELECT pg_try_advisory_lock(%s::bigint)",
                                   (ADMISSION_LOCK,)).fetchone()
            require(locked, "Retail work admission is busy")
            count, existing, size = conn.execute("""
                SELECT count(*), coalesce(bool_or(generation = %s), false),
                       pg_database_size(current_database()) FROM retail_gold_work.run
            """, (generation,)).fetchone()
        require(count <= maximum_runs and (not new_generation or existing or count < maximum_runs),
                "Retail work generation retention limit reached")
        require(size + (reserve_bytes if reserve_growth else 0) <= maximum_bytes,
                "Retail mart capacity limit or recompute reserve reached")
        yield


def run_stage(stage, *, previous, **run):
    require(run["dag_id"] == "batch_refresh", "Batch refresh DAG identity required")
    limits = settings()
    generation = check_run_receipt(**run)
    worker = configured_worker()
    # Only extract admits a new generation. Reserve measured full-run headroom
    # there, and sample the database cap again before every subsequent stage.
    with capacity(worker.dsn, generation, new_generation=(stage == "extract"),
                  reserve_growth=(stage == "extract"), limits=limits):
        return worker.run_stage(stage, previous=previous, **run)


def run_daily_close(**run):
    require(run["dag_id"] == "batch_daily_close", "Batch daily close DAG identity required")
    limits = settings()
    generation = check_run_receipt(**run)
    worker = configured_worker()
    with capacity(worker.dsn, generation, new_generation=False, reserve_growth=False, limits=limits):
        result = worker.run_daily_close(**run)
    require(result["passed"] is True, "Retail daily reconciliation differs")

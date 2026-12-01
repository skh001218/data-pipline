"""Stage two pinned B2 Bronze inputs for the bounded B5 daily model.

The caller owns the connection admission, grants and candidate lifecycle.
"""
from datetime import UTC, datetime
import json
import re

from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from . import b2_capture, b2_demo
from .b5_batch_runtime import CONFIG_SHA256


SILVER_DDL = """
CREATE SCHEMA silver;
CREATE TABLE silver.b5_data_path_runs (
    run_id text PRIMARY KEY,
    previous_run_id text REFERENCES silver.b5_data_path_runs,
    app_snapshot jsonb NOT NULL,
    retail_snapshot jsonb NOT NULL,
    config_sha256 text NOT NULL,
    retail_config_sha256 text NOT NULL
);
CREATE TABLE silver.events_common (
    run_id text NOT NULL REFERENCES silver.b5_data_path_runs,
    source_id text NOT NULL,
    source_table text NOT NULL,
    event_id text NOT NULL,
    event_ts_utc timestamptz NOT NULL,
    amount_minor bigint,
    data_origin text NOT NULL CHECK (data_origin IN ('real', 'replay', 'simulated_change')),
    PRIMARY KEY (run_id, source_id, source_table, event_id),
    CHECK (
        (source_id = 'rees46' AND source_table = 'b2.app_events' AND amount_minor IS NOT NULL)
        OR
        (source_id = 'online_retail_ii' AND source_table = 'b2_demo.orders' AND amount_minor IS NULL)
    )
);
"""

_APP = ("rees46", "b2.app_events", "incremental")
_RETAIL = ("online_retail_ii", "b2_demo.orders", "cdc")
_APP_SQL = "source_id = 'rees46' AND source_table = 'b2.app_events'"


def _scan(table, snapshot_id, contract, config_sha256):
    if type(snapshot_id) is not int or table.snapshot_by_id(snapshot_id) is None:
        raise ValueError("unknown pinned B2 snapshot")
    rows = table.scan(snapshot_id=snapshot_id).to_arrow().to_pylist()
    for row in rows:
        identity = (row["source_id"], row["source_table"], row["capture_path"])
        if (identity != contract or row["config_sha256"] != config_sha256
                or row["data_origin"] not in b2_capture.ORIGINS):
            raise ValueError("unexpected B2 source or configuration")
    return rows, [str(table.metadata.table_uuid), snapshot_id]


def _app_events(rows):
    events = {}
    if len(rows) > 256:
        raise ValueError("B3 synthetic fixture limit")
    for row in rows:
        key = row["event_id"]
        amount = json.loads(row["payload"])["amount_minor"]
        if (not key or key in events or type(amount) is not int
                or not -(2**63) <= amount < 2**63):
            raise ValueError("invalid B2 app event")
        timestamp = row["created_at"].astimezone(UTC).replace(microsecond=0)
        events[key] = (timestamp, amount, row["data_origin"])
    return events


def _retail_events(rows):
    seen = set()
    for row in rows:
        position = (b2_capture.lsn_int(row["end_lsn"]), row["ordinal"])
        op = row["op"]
        if (position in seen or not row["order_id"]
                or op not in {"SNAPSHOT", "INSERT", "UPDATE", "DELETE"}):
            raise ValueError("invalid B2 Retail CDC identity")
        if op != "SNAPSHOT" and row["data_origin"] != "simulated_change":
            raise ValueError("Retail CDC change is outside the approved fixture")
        seen.add(position)
        for field, required in (("before", op in {"UPDATE", "DELETE"}), ("after", op != "DELETE")):
            if (row[field] is not None) != required:
                raise ValueError("invalid B2 Retail CDC image")
            if required:
                image = json.loads(row[field])
                paid_at = image["paid_at"]
                if (image["order_id"] != row["order_id"]
                        or (paid_at is not None and datetime.fromisoformat(paid_at).utcoffset() is None)):
                    raise ValueError("invalid B2 Retail CDC image")
    projected = b2_capture.events_from_bronze(rows, b2_demo.EVENTS_FROM)
    return {
        key: (datetime.fromisoformat(event["event_ts"]), None, event["data_origin"])
        for key, event in projected.items()
    }


def _continues(table, current, previous):
    ancestor = current
    while ancestor is not None:
        if ancestor == previous:
            return True
        snapshot = table.snapshot_by_id(ancestor)
        if snapshot is None:
            break
        ancestor = snapshot.parent_snapshot_id
    return False


def stage_silver(connection, *, run_id, previous_run_id, app_table, app_snapshot_id,
                 retail_table, retail_snapshot_id, retail_config_sha256, in_stage_transaction=False):
    """Persist one immutable input version and return its affected UTC app dates."""
    required = TransactionStatus.INTRANS if in_stage_transaction else TransactionStatus.IDLE
    if connection.info.transaction_status != required:
        raise ValueError("Silver staging requires the designated transaction state")
    if (not isinstance(run_id, str) or not re.fullmatch(r"[a-z0-9_]{1,40}", run_id)
            or not isinstance(retail_config_sha256, str)
            or not re.fullmatch(r"[0-9a-f]{64}", retail_config_sha256)):
        raise ValueError("invalid Silver run or Retail configuration identity")
    app_rows, app_head = _scan(app_table, app_snapshot_id, _APP, CONFIG_SHA256)
    retail_rows, retail_head = _scan(retail_table, retail_snapshot_id, _RETAIL, retail_config_sha256)
    app, retail = _app_events(app_rows), _retail_events(retail_rows)

    with connection.transaction(), connection.cursor() as cursor:
        previous = {}
        if previous_run_id is not None:
            cursor.execute("""
                SELECT app_snapshot, retail_snapshot, retail_config_sha256
                FROM silver.b5_data_path_runs WHERE run_id = %s
            """, (previous_run_id,))
            stored = cursor.fetchone()
            if stored is None:
                raise ValueError("unknown previous Silver run")
            prior_app, prior_retail, prior_config = stored
            if (prior_config != retail_config_sha256 or prior_app[0] != app_head[0]
                    or prior_retail[0] != retail_head[0]
                    or not _continues(app_table, app_snapshot_id, prior_app[1])
                    or not _continues(retail_table, retail_snapshot_id, prior_retail[1])):
                raise ValueError("previous Silver run has different B2 input bindings")
            cursor.execute(f"""
                SELECT event_id, event_ts_utc, amount_minor, data_origin FROM silver.events_common
                WHERE run_id = %s AND {_APP_SQL}
            """, (previous_run_id,))
            previous = {key: (ts, amount, origin) for key, ts, amount, origin in cursor}
            if any(app.get(key) != value for key, value in previous.items()):
                raise ValueError("append-only app input was corrected or deleted")

        cursor.execute("""
            INSERT INTO silver.b5_data_path_runs
            (run_id, previous_run_id, app_snapshot, retail_snapshot, config_sha256, retail_config_sha256)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (run_id, previous_run_id, Jsonb(app_head), Jsonb(retail_head),
              CONFIG_SHA256, retail_config_sha256))
        with cursor.copy("""
            COPY silver.events_common
            (run_id, source_id, source_table, event_id, event_ts_utc, amount_minor, data_origin)
            FROM STDIN
        """) as copy:
            for contract, events in ((_APP, app), (_RETAIL, retail)):
                for key, values in events.items():
                    copy.write_row((run_id, *contract[:2], key, *values))
    return tuple(sorted({app[key][0].date() for key in app.keys() - previous.keys()}))

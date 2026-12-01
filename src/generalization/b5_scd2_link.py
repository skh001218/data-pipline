"""Opt-in D-22 link within an admitted B5 PostgreSQL Silver transaction."""

from datetime import datetime
import json
import re

from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from . import b4_retail_scd2 as b4
from . import b5_data_model as silver


SCD2_LINK_DDL = """
CREATE TABLE silver.b5_scd2_link_runs (
    run_id text PRIMARY KEY REFERENCES silver.b5_data_path_runs,
    customer_snapshot jsonb NOT NULL,
    customer_config_sha256 text NOT NULL
);
CREATE TABLE silver.orders_current (
    run_id text NOT NULL REFERENCES silver.b5_scd2_link_runs,
    order_id text NOT NULL,
    customer_id text,
    paid_at timestamptz,
    data_origin text NOT NULL CHECK (data_origin = 'simulated_change'),
    PRIMARY KEY (run_id, order_id)
);
CREATE TABLE silver.customers_scd2 (
    run_id text NOT NULL REFERENCES silver.b5_scd2_link_runs,
    customer_id text NOT NULL,
    tier text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz CHECK (valid_to > valid_from),
    data_origin text NOT NULL CHECK (data_origin = 'simulated_change'),
    PRIMARY KEY (run_id, customer_id, valid_from)
);
CREATE UNIQUE INDEX b5_one_open_customer_version
    ON silver.customers_scd2 (run_id, customer_id) WHERE valid_to IS NULL;
CREATE VIEW silver.customers_current AS
    SELECT run_id, customer_id, tier, valid_from, data_origin
    FROM silver.customers_scd2 WHERE valid_to IS NULL;
CREATE VIEW silver.retail_paid_customer_as_of AS
    SELECT e.run_id, e.event_id, e.event_ts_utc, o.order_id, o.customer_id,
           d.tier, d.valid_from, d.valid_to, e.data_origin,
           d.data_origin AS tier_data_origin
    FROM silver.events_common e
    JOIN silver.orders_current o ON o.run_id = e.run_id
        AND e.event_id = 'online_retail_ii:orders:' || o.order_id || ':order_paid'
        AND e.event_ts_utc = o.paid_at AND e.data_origin = o.data_origin
    LEFT JOIN silver.customers_scd2 d ON d.run_id = e.run_id AND d.customer_id = o.customer_id
        AND d.valid_from <= e.event_ts_utc
        AND (d.valid_to IS NULL OR e.event_ts_utc < d.valid_to)
    WHERE e.source_id = 'online_retail_ii' AND e.source_table = 'b2_demo.orders';
"""


def _orders(rows):
    current = {}
    for row in sorted(rows, key=lambda row: (b4.capture.lsn_int(row["end_lsn"]), row["ordinal"])):
        if row["data_origin"] != b4.ORIGIN:
            raise ValueError("D-22 Silver link requires synthetic Retail orders")
        key = row["order_id"]
        if row["op"] == "DELETE":
            current.pop(key, None)
            continue
        image = json.loads(row["after"])
        customer = image["customer_id"]
        if customer is not None and (not isinstance(customer, str) or not customer):
            raise ValueError("invalid Retail order customer key")
        paid_at = image["paid_at"]
        current[key] = (customer, datetime.fromisoformat(paid_at) if paid_at is not None else None,
                        b4.ORIGIN)
    return current


def _versions(rows):
    """Apply B4 commit-time half-open transitions, including the delete boundary."""
    positions = set()
    open_versions = {}
    last_commit = {}
    versions = []
    for row in sorted(rows, key=lambda row: (b4.capture.lsn_int(row["end_lsn"]), row["ordinal"])):
        position = (b4.capture.lsn_int(row["end_lsn"]), row["ordinal"])
        key, commit, op = row["customer_id"], row["committed_at"], row["op"]
        if (position in positions or not key or commit is None or commit.utcoffset() is None
                or (key in last_commit and commit <= last_commit[key])
                or row["data_origin"] != b4.ORIGIN or op not in {"INSERT", "UPDATE", "DELETE"}):
            raise ValueError("invalid B4 customer CDC identity or commit boundary")
        positions.add(position)
        last_commit[key] = commit

        before, after = (json.loads(row[name]) if row[name] is not None else None
                         for name in ("before", "after"))
        prior = open_versions.pop(key, None)
        expected_before = (dict(customer_id=key, tier=prior[0], data_origin=b4.ORIGIN)
                           if prior is not None else None)
        if (op == "INSERT") != (prior is None) or before != expected_before:
            raise ValueError("invalid B4 customer CDC predecessor")
        if prior is not None:
            versions.append((key, *prior, commit, b4.ORIGIN))
        if op == "DELETE":
            if after is not None:
                raise ValueError("invalid B4 delete image")
        else:
            if (not isinstance(after, dict) or after.get("customer_id") != key
                    or after.get("data_origin") != b4.ORIGIN
                    or not isinstance(after.get("tier"), str) or not after["tier"]):
                raise ValueError("invalid B4 customer tier image")
            open_versions[key] = (after["tier"], commit)
    versions.extend((key, *version, None, b4.ORIGIN) for key, version in open_versions.items())
    return versions


def stage_silver_with_customer_link(connection, *, customer_table, customer_head,
                                    customer_config_sha256, **silver_inputs):
    """Stage the approved inputs and the opt-in link together, inside the caller's stage transaction.

    The caller supplies the trusted B4 table UUID, snapshot ID and config hash
    alongside the existing admitted B5 inputs. The return value follows stage_silver.
    """
    if connection.info.transaction_status != TransactionStatus.INTRANS:
        raise ValueError("D-22 link requires an admitted Silver stage transaction")
    if (not isinstance(customer_config_sha256, str)
            or not re.fullmatch(r"[0-9a-f]{64}", customer_config_sha256)
            or not isinstance(customer_head, (tuple, list)) or len(customer_head) != 2
            or customer_head[0] != str(customer_table.metadata.table_uuid)):
        raise ValueError("invalid B4 customer Bronze binding")

    run_id = silver_inputs["run_id"]
    retail_table = silver_inputs["retail_table"]
    with connection.transaction(), connection.cursor() as cursor:
        days = silver.stage_silver(connection, **silver_inputs, in_stage_transaction=True)
        retail_head, retail_config, previous = cursor.execute("""
            SELECT retail_snapshot, retail_config_sha256, previous_run_id
            FROM silver.b5_data_path_runs WHERE run_id = %s
        """, (run_id,)).fetchone()
        if retail_head[0] != str(retail_table.metadata.table_uuid):
            raise ValueError("Retail order Bronze binding changed")
        retail_rows, _ = silver._scan(retail_table, retail_head[1], silver._RETAIL, retail_config)
        customer_rows, pinned = silver._scan(
            customer_table, customer_head[1], (b4.SOURCE_ID, b4.SOURCE_TABLE, "cdc"),
            customer_config_sha256,
        )
        prior = cursor.execute("""
            SELECT customer_snapshot, customer_config_sha256
            FROM silver.b5_scd2_link_runs WHERE run_id = %s
        """, (previous,)).fetchone()
        if prior is not None and (prior[0][0] != pinned[0] or prior[1] != customer_config_sha256
                                  or not silver._continues(customer_table, pinned[1], prior[0][1])):
            raise ValueError("previous Silver run has a different B4 customer binding")

        orders, versions = _orders(retail_rows), _versions(customer_rows)
        cursor.execute("INSERT INTO silver.b5_scd2_link_runs VALUES (%s, %s, %s)",
                       (run_id, Jsonb(pinned), customer_config_sha256))
        cursor.executemany("INSERT INTO silver.orders_current VALUES (%s, %s, %s, %s, %s)",
                           [(run_id, key, *values) for key, values in orders.items()])
        cursor.executemany("INSERT INTO silver.customers_scd2 VALUES (%s, %s, %s, %s, %s, %s)",
                           [(run_id, *version) for version in versions])

        events, matched, distinct = cursor.execute("""
            SELECT (SELECT count(*) FROM silver.events_common WHERE run_id = %s
                      AND source_id = 'online_retail_ii' AND source_table = 'b2_demo.orders'),
                   count(*), count(DISTINCT event_id)
            FROM silver.retail_paid_customer_as_of WHERE run_id = %s
        """, (run_id, run_id)).fetchone()
        if events != matched or matched != distinct or events != sum(
            paid_at is not None for _, paid_at, _ in orders.values()
        ):
            raise ValueError("Retail Silver event and D-22 link cardinality differ")
    return days

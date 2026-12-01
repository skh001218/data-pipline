"""Verify the added D-22 link only, on an owned private B5 PostgreSQL instance."""

from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import sys

import psycopg

from generalization import b2_capture as capture, b2_demo, b4_retail_scd2 as b4
from generalization import b5_batch_runtime as runtime
from generalization.b5_batch_store import POSTGRES_STAGE_DDL, PostgresStore
from generalization.b5_data_model import SILVER_DDL
from generalization.b5_scd2_link import SCD2_LINK_DDL, stage_silver_with_customer_link

ORIGIN = b4.ORIGIN
ORDERS_CONFIG = sha256(b"isolated B5 D-22 orders").hexdigest()
B4_LOG_HASH = "3ba0e4e20ffb872962f1fb025dd03df2c88c85fa7f3325c8fce1f0a22c4c1064"
RETAIL_PREFIX = "online_retail_ii:orders:"


def open_admin(endpoint, database):
    with endpoint.socket_host() as host:
        conn = psycopg.connect(host=host, port=runtime.SOCKET_PORT, hostaddr="",
                               dbname=database, user="fixture_admin",
                               autocommit=True, connect_timeout=3)
    assert conn.execute("""
        SELECT current_database(), current_user, inet_server_addr(),
               current_setting('listen_addresses'), system_identifier::text
        FROM pg_control_system()
    """).fetchone() == (database, "fixture_admin", None, "", endpoint.owner["system_identifier"])
    return conn


def fixture(log_path):
    data = log_path.read_bytes()
    assert sha256(data).hexdigest() == B4_LOG_HASH
    source = json.loads(data)
    assert [change["op"] for change in source] == ["INSERT", "UPDATE", "UPDATE", "DELETE", "INSERT"]
    keys = {}
    changes = []
    for change in source:
        assert change["data_origin"] == ORIGIN
        key = keys.setdefault(change["customer_id"], f"synthetic-customer-{len(keys) + 1}")
        changes.append({**change, "customer_id": key,
                        "committed_at": datetime.fromisoformat(change["committed_at"])})
    return changes


def append_customers(table, changes, config):
    current = {}
    rows = []
    for index, change in enumerate(changes, 1):
        key = change["customer_id"]
        previous = current.get(key)
        image = None if change["op"] == "DELETE" else dict(
            customer_id=key, tier=change["tier"], data_origin=ORIGIN)
        current[key] = image
        rows.append(dict(source_id=b4.SOURCE_ID, source_table=b4.SOURCE_TABLE,
                         config_sha256=config, capture_run_id="b4_synthetic_readback",
                         capture_path="cdc", data_origin=ORIGIN, end_lsn=f"0/{index:X}",
                         ordinal=0, xid=change["xid"], committed_at=change["committed_at"],
                         customer_id=key, op=change["op"], before=json.dumps(previous) if previous else None,
                         after=json.dumps(image) if image else None))
    capture.commit_rows(table, b4.SCHEMA, rows[::-1], ("end_lsn", "ordinal"), config, None)


def order_row(index, key, after, *, op="SNAPSHOT", before=None):
    return dict(source_id=b4.SOURCE_ID, source_table="b2_demo.orders", config_sha256=ORDERS_CONFIG,
                capture_run_id="synthetic_orders", capture_path="cdc", data_origin=ORIGIN,
                end_lsn=f"0/{index:X}", ordinal=0, xid=None, committed_at=None, order_id=key, op=op,
                before=json.dumps(before) if before else None, after=json.dumps(after) if after else None)


def paid_image(key, customer, stamp):
    return dict(order_id=key, customer_id=customer, paid_at=stamp.isoformat() if stamp else None)


def readback(tx, run_id, expected_orders, changes):
    observed = tx.connection.execute("""
        SELECT order_id, customer_id, paid_at FROM silver.orders_current WHERE run_id = %s
    """, (run_id,)).fetchall()
    assert {key: (customer, stamp) for key, customer, stamp in observed} == expected_orders

    observed = tx.connection.execute("""
        SELECT customer_id, tier, data_origin FROM silver.customers_current WHERE run_id = %s
    """, (run_id,)).fetchall()
    assert observed == [(changes[-1]["customer_id"], changes[-1]["tier"], ORIGIN)]

    observed = tx.connection.execute("""
        SELECT customer_id, tier, valid_from, valid_to, data_origin
        FROM silver.customers_scd2 WHERE run_id = %s ORDER BY valid_from
    """, (run_id,)).fetchall()
    expected = [(a["customer_id"], a["tier"], a["committed_at"], b["committed_at"], ORIGIN)
                for a, b in zip(changes[:3], changes[1:4])]
    live = changes[-1]
    assert observed == [*expected, (live["customer_id"], live["tier"], live["committed_at"], None, ORIGIN)]

    observed = tx.connection.execute("""
        SELECT order_id, tier, data_origin, tier_data_origin
        FROM silver.retail_paid_customer_as_of WHERE run_id = %s ORDER BY order_id
    """, (run_id,)).fetchall()
    expected = []
    for order, (customer, stamp) in sorted(expected_orders.items()):
        if stamp is None:
            continue
        tier = None
        for change in changes:
            if change["customer_id"] == customer and change["committed_at"] <= stamp:
                tier = None if change["op"] == "DELETE" else change["tier"]
        expected.append((order, tier, ORIGIN, ORIGIN if tier is not None else None))
    assert observed == expected
    return {order: tier for order, tier, _, _ in observed}


def verify(root, change_log):
    endpoint = runtime.PrivatePostgres(root)
    with open_admin(endpoint, "postgres") as conn:
        conn.execute("CREATE DATABASE elp_b5_runtime")
    with open_admin(endpoint, runtime.DATABASE) as conn:
        conn.execute("""
            CREATE ROLE b5_stage_writer LOGIN;
            REVOKE ALL ON DATABASE elp_b5_runtime FROM PUBLIC;
            GRANT CONNECT ON DATABASE elp_b5_runtime TO b5_stage_writer;
            GRANT EXECUTE ON FUNCTION pg_control_system() TO b5_stage_writer;
            REVOKE ALL ON SCHEMA public FROM PUBLIC;
            CREATE SCHEMA b5_fixture;
        """)
        conn.execute(POSTGRES_STAGE_DDL + SILVER_DDL + SCD2_LINK_DDL)
        conn.execute("""
            GRANT USAGE ON SCHEMA silver, b5_fixture TO b5_stage_writer;
            GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA silver TO b5_stage_writer;
            GRANT SELECT, UPDATE ON b5_fixture.refresh_head TO b5_stage_writer;
            GRANT SELECT, INSERT ON b5_fixture.refresh_stage TO b5_stage_writer;
        """)

    changes = fixture(change_log)
    initial, updated, short, deleted, live = [change["committed_at"] for change in changes]
    overlap = timedelta(microseconds=1)
    changing, still_open = changes[0]["customer_id"], changes[-1]["customer_id"]
    expected_first = {
        "before-insert": (changing, initial - overlap), "corrected": (changing, updated - overlap),
        "at-short": (changing, short), "removed": (changing, deleted - overlap),
        "at-delete": (changing, deleted), "no-history": ("synthetic-unknown", live),
        "null-key": (None, live), "open": (still_open, live), "unpaid": (still_open, None),
    }
    expected_second = {**expected_first, "corrected": (changing, updated)}
    del expected_second["removed"]
    customer_config = sha256(b"B4 synthetic keys\0" + bytes.fromhex(B4_LOG_HASH)).hexdigest()

    with capture.catalog(root / "bronze") as catalog:
        catalog.create_namespace("bronze")
        app = catalog.create_table(capture.LOG, capture.LOG_SCHEMA)
        retail = catalog.create_table(b2_demo.ORDER_LOG, capture.CDC_SCHEMA)
        customer = catalog.create_table(b4.TABLE, b4.SCHEMA)
        app_row = {**capture.metadata(capture.LOG, ORIGIN, runtime.CONFIG_SHA256, "d22_app"),
                   "event_id": RETAIL_PREFIX + "corrected:order_paid", "seq": 1,
                   "created_at": initial, "payload": '{"amount_minor":7}'}
        app_snapshot = capture.commit_rows(app, capture.LOG_SCHEMA, [app_row], ("event_id",),
                                           runtime.CONFIG_SHA256, None)["snapshot_id"]
        append_customers(customer, changes, customer_config)
        head = [str(customer.metadata.table_uuid), customer.current_snapshot().snapshot_id]
        seed = [order_row(i, key, paid_image(key, *values))
                for i, (key, values) in enumerate(expected_first.items(), 1)]
        first_snapshot = capture.commit_rows(retail, capture.CDC_SCHEMA, seed, ("end_lsn", "ordinal"),
                                             ORDERS_CONFIG, None)["snapshot_id"]
        changed = [
            order_row(20, "corrected", paid_image("corrected", *expected_second["corrected"]),
                      op="UPDATE", before=paid_image("corrected", *expected_first["corrected"])),
            order_row(21, "removed", None, op="DELETE",
                      before=paid_image("removed", *expected_first["removed"])),
        ]
        second_snapshot = capture.commit_rows(retail, capture.CDC_SCHEMA, changed, ("end_lsn", "ordinal"),
                                              ORDERS_CONFIG, None)["snapshot_id"]
        store = PostgresStore(lambda: endpoint.connect(runtime.WRITER, verify_system=True))

        def stage(tx, run_id, previous, snapshot, config=customer_config):
            days = stage_silver_with_customer_link(
                tx.connection, run_id=run_id, previous_run_id=previous,
                app_table=app, app_snapshot_id=app_snapshot,
                retail_table=retail, retail_snapshot_id=snapshot, retail_config_sha256=ORDERS_CONFIG,
                customer_table=customer, customer_head=head, customer_config_sha256=config,
            )
            tx.save("batch_refresh", run_id, "refresh_silver",
                    sha256(run_id.encode()).hexdigest(), json.dumps({"silver_run": run_id}))
            return days

        with store.transaction() as tx:
            assert stage(tx, "d22_first", None, first_snapshot) == (initial.date(),)
        with store.transaction() as tx:
            try:
                stage(tx, "d22_next", "d22_first", second_snapshot, config="0" * 64)
            except ValueError as exc:
                assert str(exc) == "unexpected B2 source or configuration"
                rejection = str(exc)
            else:
                raise AssertionError("mismatched customer config was accepted")
            for table in ("b5_data_path_runs", "events_common", "b5_scd2_link_runs",
                          "orders_current", "customers_scd2"):
                assert not tx.connection.execute(
                    f"SELECT 1 FROM silver.{table} WHERE run_id = 'd22_next'").fetchone()
            assert tx.load("batch_refresh", "d22_next", "refresh_silver") is None
            assert stage(tx, "d22_next", "d22_first", second_snapshot) == ()

    with store.transaction() as tx:
        before = readback(tx, "d22_first", expected_first, changes)
        after = readback(tx, "d22_next", expected_second, changes)
        assert before["corrected"] == changes[0]["tier"] and after["corrected"] == changes[1]["tier"]
        assert before["at-delete"] is None and "removed" not in after
        assert tx.connection.execute("""
            SELECT source_id, count(*) FROM silver.events_common
            WHERE event_id = %s GROUP BY source_id ORDER BY source_id
        """, (RETAIL_PREFIX + "corrected:order_paid",)).fetchall() == [
            ("online_retail_ii", 2), ("rees46", 2)]
        assert tx.connection.execute("""
            SELECT b.run_id, b.retail_snapshot, b.retail_config_sha256,
                   l.customer_snapshot, l.customer_config_sha256
            FROM silver.b5_data_path_runs b JOIN silver.b5_scd2_link_runs l USING (run_id)
            ORDER BY b.run_id
        """).fetchall() == [("d22_first", [str(retail.metadata.table_uuid), first_snapshot],
                             ORDERS_CONFIG, head, customer_config),
                            ("d22_next", [str(retail.metadata.table_uuid), second_snapshot],
                             ORDERS_CONFIG, head, customer_config)]
        for run_id in ("d22_first", "d22_next"):
            assert json.loads(tx.load("batch_refresh", run_id, "refresh_silver")[1]) == {"silver_run": run_id}
    return dict(first=before, next=after, current_customer_rows_per_run=1,
                scd2_versions_per_run=4, first_order_current=len(expected_first),
                next_order_current=len(expected_second), rejected_customer_config=rejection,
                failed_run_rolled_back_and_retry_passed=True, previous_run_preserved=True,
                rees46_collision_excluded=True, b4_simulator_log_sha256=B4_LOG_HASH,
                retail_snapshots=[first_snapshot, second_snapshot], customer_snapshot=head,
                same_stage_transaction=True, system_identifier=endpoint.owner["system_identifier"])


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), indent=2, sort_keys=True))

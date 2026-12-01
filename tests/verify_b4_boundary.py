"""Run the B4 PostgreSQL/Iceberg fixture in an explicitly private runtime."""

from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from hashlib import sha256
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

from generalization import b4_retail_scd2 as b4, xlsx_reader
from generalization.contracts import load_contract
from generalization.source_v2.fanout import EdgeEvidence, Step, decide_fanout
from generalization.source_v2.validator import validate


def write_json(path, value):
    path.write_text(json.dumps(value, default=str, indent=2, ensure_ascii=False) + "\n")


def simulate(conn, changing, live):
    changes = []
    steps = [
        (changing, "INSERT", "basic"), (changing, "UPDATE", "plus"),
        (changing, "UPDATE", "premium"), (changing, "DELETE", None),
        (live, "INSERT", "basic"),
    ]
    for customer_id, op, tier in steps:
        with conn.transaction():
            conn.execute("SELECT pg_logical_emit_message(true, %s::text, %s::text)",
                         (b4.PREFIX.decode(), json.dumps(
                             dict(customer_id=customer_id, op=op, data_origin=b4.ORIGIN)
                         )))
            if op == "INSERT":
                result = conn.execute("INSERT INTO demo.customers VALUES (%s, %s, %s)",
                                      (customer_id, tier, b4.ORIGIN))
            elif op == "UPDATE":
                result = conn.execute("UPDATE demo.customers SET tier = %s, data_origin = %s "
                                      "WHERE customer_id = %s", (tier, b4.ORIGIN, customer_id))
            else:
                result = conn.execute("DELETE FROM demo.customers WHERE customer_id = %s", (customer_id,))
            assert result.rowcount == 1
            txn, = conn.execute("SELECT pg_current_xact_id()::text").fetchone()
        committed_at, = conn.execute(
            "SELECT pg_xact_commit_timestamp(%s::xid)", (txn,)
        ).fetchone()
        assert committed_at is not None
        changes.append(dict(customer_id=customer_id, tier=tier, op=op, xid=int(txn),
                            data_origin=b4.ORIGIN, committed_at=committed_at.isoformat()))
    return changes


def expected_at(changes, order):
    """Forward replay on the producer log, without interval or CDC reader code."""
    order_id, customer_id, instant, invoice_origin = order
    tier = origin = started = stopped = None
    for change in changes:
        if change["customer_id"] != customer_id:
            continue
        when = datetime.fromisoformat(change["committed_at"])
        if when > instant:
            if tier is not None:
                stopped = when
            break
        tier = change["tier"]
        origin = change["data_origin"] if tier is not None else None
        started = when if tier is not None else None
    return order_id, instant, tier if tier is not None else "unknown", started, stopped, invoice_origin, origin


def synthetic_invoice_date(instant):
    """Serialize fixture wall-clock time as an Excel serial, retaining microseconds."""
    local = instant.astimezone(ZoneInfo("Europe/London")).replace(tzinfo=None)
    delta = local - datetime(1899, 12, 30)
    with localcontext() as ctx:
        ctx.prec = 45
        return str(Decimal(delta.days) +
                   Decimal(delta.seconds * 1_000_000 + delta.microseconds) / Decimal(86_400_000_000))


def check_preaggregated(conn, lines):
    """Cover the positive preaggregation boundary beyond the preserved raw guard."""
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE demo.order_items (order_id text, line_no int, amount numeric, "
                    "PRIMARY KEY (order_id, line_no))")
        cur.executemany("INSERT INTO demo.order_items VALUES (%s, %s, %s)", lines)
        rows = cur.execute("""
            WITH invoice_measure AS (
                SELECT order_id, count(*) AS invoice_count FROM demo.orders
                WHERE data_origin = 'real' GROUP BY order_id
            ), item_measure AS (
                SELECT order_id, count(*) AS item_count, sum(amount) AS item_amount
                FROM demo.order_items GROUP BY order_id
            )
            SELECT order_id, invoice_count, item_count, item_amount
            FROM invoice_measure JOIN item_measure USING (order_id) ORDER BY order_id
        """).fetchall()
    groups = defaultdict(list)
    for invoice, _, amount in lines:
        groups[invoice].append(amount)
    assert rows == [(invoice, 1, len(amounts), sum(amounts))
                    for invoice, amounts in sorted(groups.items())]
    assert len({row[0] for row in rows}) == 5 and sum(row[2] for row in rows) == 64
    endpoints = ("orders.order_id", "order_items.order_id")
    relation = ["order_items.order_id -> orders.order_id"]
    evidence = EdgeEvidence(cardinality="many_to_one", key_verified=True, scd2_match="not_applicable",
                            grain_relation="cross_grain", input_form="preaggregated",
                            both_sides_own_grain=True, both_sides_common_key_unique=True,
                            common_key_endpoints=endpoints)
    decision = decide_fanout(relation, [Step(0, *endpoints, evidence)],
                             measure_table="orders", target_table="order_items",
                             measure_side_proven=True, path_resolved_unique=True)
    assert decision.status == "safe"
    return dict(verdict=decision.status, invoices=len(rows), items=sum(row[2] for row in rows),
                groups_match_independent_python=True)


def check_unsupported(config_path):
    """Exercise only the remaining §7 exclusion boundary."""
    import yaml

    config = yaml.safe_load(config_path.read_text())
    assert not validate(config)
    relation = "orders.order_id -> order_items.order_id"
    endpoints = ("orders.order_id", "order_items.order_id")
    decision = decide_fanout(
        [relation], [Step(0, *endpoints, EdgeEvidence(cardinality="many_to_many", key_verified=True,
                                                    scd2_match="not_applicable"))],
        measure_table="orders", target_table="order_items",
        measure_side_proven=True, path_resolved_unique=True,
    )
    assert decision.status == "reject"
    rejections = {}
    for name, predicate in {"range": "orders.order_id < order_items.order_id",
                            "similarity": "orders.order_id ~ order_items.order_id"}.items():
        errors = validate(dict(config, relationships=[predicate]))
        assert any(error["path"] == "relationships[0]" for error in errors), errors
        rejections[name] = errors
    return dict(many_to_many=decision.reasons, **rejections)


def run(conn, root, repo, workbook, preserved, config):
    reference = json.loads(preserved.read_text())
    sample = reference["source"]["online_retail_ii"]
    assert xlsx_reader.source_sha256(workbook) == sample["full_sha256_verified"]
    contract_path = repo / "sources/online_retail_ii.yaml"
    settings = repo / "sources/online_retail_ii.u01.yaml"
    contract = load_contract(contract_path)
    config_hash = sha256(contract_path.read_bytes() + b"\0" + settings.read_bytes()).hexdigest()
    observed_orders, lines = b4.read_invoice_sample(workbook, contract, settings, 64)
    assert len(observed_orders) == reference["paths"]["retail_order_customer"]["sql"]["rows"] == 5
    assert (min(row[2] for row in observed_orders).replace(tzinfo=None).isoformat(),
            max(row[2] for row in observed_orders).replace(tzinfo=None).isoformat()) == (
                sample["sample_observed_min"], sample["sample_observed_max"])

    assert conn.execute("SELECT current_database(), inet_server_addr(), "
                        "current_setting('track_commit_timestamp'), current_setting('listen_addresses')"
                        ).fetchone() == ("elp_b4", None, "on", "")
    pg_identity, = conn.execute("SELECT system_identifier::text FROM pg_control_system()").fetchone()
    conn.execute(b4.SCHEMAS)
    customer_ids = sorted({row[1] for row in observed_orders if row[1]})
    changing, live, no_history = customer_ids[:3]
    # Untiered customers are loaded as-is. Two selected source IDs are inserted by the simulator.
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO demo.orders VALUES (%s, %s, %s, %s)", observed_orders)
        cur.executemany("INSERT INTO demo.customers VALUES (%s, NULL, 'real')",
                        [(key,) for key in customer_ids if key not in (changing, live)])
    conn.execute("CREATE PUBLICATION elp_b4_customers FOR TABLE demo.customers")
    conn.execute("SELECT * FROM pg_create_logical_replication_slot(%s, 'pgoutput')", (b4.SLOT,))
    assert not b4.capture.peek(conn, b4.SLOT)
    b4.create_bronze(root)

    preaggregated = check_preaggregated(conn, lines)
    changes = simulate(conn, changing, live)
    write_json(root / "simulator-change-log.json", changes)
    initial, updated, short, deleted, active = (
        datetime.fromisoformat(change["committed_at"]) for change in changes
    )
    us = timedelta(microseconds=1)
    assert updated - initial > us and short - updated > us and deleted - short > us
    assert short - updated < timedelta(seconds=1)

    fixtures = [
        ("demo-before-first", changing, initial - us),
        ("demo-initial", changing, initial),
        ("demo-before-update", changing, updated - us),
        ("demo-at-update", changing, updated),
        ("demo-before-short", changing, short - us),
        ("demo-at-short", changing, short),
        ("demo-before-delete", changing, deleted - us),
        ("demo-at-delete", changing, deleted),
        ("demo-no-history", no_history, active),
        ("demo-null-key", None, active),
        ("demo-current", live, active),
    ]
    demo_observed = [(invoice, key, xlsx_reader._timestamp(synthetic_invoice_date(when), False,
                                                           ZoneInfo(contract["input"]["timezone"])),
                      b4.ORIGIN) for invoice, key, when in fixtures]
    demo_expected = [(invoice, key, when, b4.ORIGIN) for invoice, key, when in fixtures]
    assert demo_observed == demo_expected
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO demo.orders VALUES (%s, %s, %s, %s)", demo_observed)
    capture_result = b4.capture_customers(conn, root, config_hash, "b4-capture")
    assert capture_result["added"] == len(changes) == 5
    assert capture_result["confirmed_before"] != capture_result["confirmed_after"]
    assert not b4.capture.peek(conn, b4.SLOT)

    # Reopen through the Iceberg catalog. Deliver the committed rows newest first to silver.
    bronze_table = b4.capture.catalog(root).load_table(b4.TABLE)
    bronze = sorted(bronze_table.scan().to_arrow().to_pylist(),
                    key=lambda row: b4.capture.lsn_int(row["end_lsn"]), reverse=True)
    producer_log = json.loads((root / "simulator-change-log.json").read_text())
    assert len(bronze) == len(producer_log)
    before_tiers = [None, "basic", "plus", "premium", None]
    for item, change, before_tier in zip(reversed(bronze), producer_log, before_tiers, strict=True):
        assert item["committed_at"] == datetime.fromisoformat(change["committed_at"])
        assert all(item[key] == change[key] for key in ("customer_id", "op", "xid", "data_origin"))
        for column, tier in (("before", before_tier), ("after", change["tier"])):
            assert (json.loads(item[column]) if item[column] else None) == (
                dict(customer_id=change["customer_id"], tier=tier, data_origin=b4.ORIGIN)
                if tier is not None else None
            )
    delivery = [item["committed_at"] for item in bronze]
    assert delivery == sorted(delivery, reverse=True) and len(set(delivery)) == len(delivery)
    b4.refresh_silver(conn, bronze)
    silver = conn.execute("""
        SELECT tier, valid_from, valid_to, data_origin FROM silver.customers_scd2 ORDER BY valid_from
    """).fetchall()
    assert silver == [
        ("basic", initial, updated, b4.ORIGIN), ("plus", updated, short, b4.ORIGIN),
        ("premium", short, deleted, b4.ORIGIN), ("basic", active, None, b4.ORIGIN),
    ]
    assert conn.execute("""
        SELECT s.customer_id, count(*) FROM silver.customers_scd2 s
        WHERE valid_to IS NULL GROUP BY s.customer_id
    """).fetchall() == [(live, 1)]

    b4.refresh_gold_candidate(conn, config_hash, "b4-good")
    gold_query = "SELECT * FROM gold_demo.order_tier_candidate ORDER BY order_id"
    by_tier_query = "SELECT * FROM gold_demo.orders_by_tier_candidate ORDER BY tier"
    gold = conn.execute(gold_query).fetchall()
    by_tier = conn.execute(by_tier_query).fetchall()
    expected = [expected_at(producer_log, order)
                for order in sorted(observed_orders + demo_expected)]
    assert gold == [(*row, b4.ORIGIN, config_hash, "b4-good") for row in expected]
    comparisons = [
        dict(invoice=actual[0] if actual[5] == b4.ORIGIN else f"retail-sample-{index}",
             paid_at=actual[1], sql_tier=actual[2], python_tier=oracle[2],
             valid_from=actual[3], valid_to=actual[4], invoice_data_origin=actual[5],
             tier_data_origin=actual[6], result_data_origin=actual[7])
        for index, (actual, oracle) in enumerate(zip(gold, expected, strict=True), 1)
    ]
    counts = Counter(row[2] for row in expected)
    assert by_tier == [(tier, count, b4.ORIGIN, config_hash, "b4-good")
                       for tier, count in sorted(counts.items())]
    gold_tiers = {row[0]: row[2] for row in gold}
    boundary_tiers = {
        "demo-before-first": "unknown", "demo-initial": "basic", "demo-before-update": "basic",
        "demo-at-update": "plus", "demo-before-short": "plus", "demo-at-short": "premium",
        "demo-before-delete": "premium", "demo-at-delete": "unknown", "demo-no-history": "unknown",
        "demo-null-key": "unknown", "demo-current": "basic",
    }
    assert {key: gold_tiers[key] for key in boundary_tiers} == boundary_tiers

    # Inject an overlap only within a rollback scope and calculate event multiplicity independently.
    with conn.transaction(force_rollback=True):
        start = updated + us
        conn.execute("INSERT INTO silver.customers_scd2 VALUES (%s, 'invalid', %s, %s, %s)",
                     (changing, start, short, b4.ORIGIN))
        expected_ambiguous = [
            (invoice, 2) for invoice, key, when, _ in sorted(observed_orders + demo_expected)
            if key == changing and start <= when < short
        ]
        assert expected_ambiguous == [("demo-before-short", 2)]
        try:
            b4.refresh_gold_candidate(conn, config_hash, "b4-overlap")
        except b4.CandidateRejected as rejected:
            assert rejected.args == ("event_with_multiple_scd2_versions", expected_ambiguous)
        else:
            raise AssertionError("overlap accepted")
        assert conn.execute(gold_query).fetchall() == gold
        assert conn.execute(by_tier_query).fetchall() == by_tier
    assert conn.execute("""
        SELECT count(*) FROM silver.customers_scd2 WHERE tier = 'invalid'
    """).fetchone() == (0,)

    warehouse = root / "warehouse"
    files = sorted(path for path in warehouse.rglob("*") if path.is_file())
    assert {".json", ".avro", ".parquet"} <= {path.suffix for path in files}
    return dict(
        pg_system_identifier=pg_identity, postgres_version=conn.info.server_version,
        workbook_sha256=sample["full_sha256_verified"], real_invoices=len(observed_orders),
        real_invoice_local_range=[sample["sample_observed_min"], sample["sample_observed_max"]],
        synthetic_invoices=len(demo_expected), workbook_selection=sample["selection"],
        bronze=dict(capture_result, table=bronze_table.name(), metadata=bronze_table.metadata_location,
                    warehouse_files=[str(path.relative_to(root)) for path in files],
                    downstream_delivery_commit_times=delivery),
        silver=dict(versions=silver, current_count=1, rapid_change_gap_us=(short - updated) // us),
        gold=dict(rows=len(gold), row_oracle_equal=True, comparisons=comparisons,
                  counts=dict(counts), origins={
            "invoice": dict(Counter(row[5] for row in gold)), "result": b4.ORIGIN,
            "matched_tier": b4.ORIGIN,
        }),
        boundaries=dict(equal_commit_new_version=gold_tiers["demo-at-update"],
                        rapid_updates=2, deletion=dict(before=gold_tiers["demo-before-delete"],
                                                        at=gold_tiers["demo-at-delete"]),
                        reversed_delivery_sorted=True, no_tier_history=gold_tiers["demo-no-history"],
                        missing_key=gold_tiers["demo-null-key"], overlap=dict(
                            error="event_with_multiple_scd2_versions", multiplicity=expected_ambiguous,
                            prior_candidate_rows_and_run_id_preserved=True, injected_row_rolled_back=True)),
        ac_b09=dict(preaggregated=preaggregated, unsupported=check_unsupported(config)),
    )


if __name__ == "__main__":
    root = Path(os.environ["B4_RUN"])
    repo = Path(__file__).resolve().parents[1]
    with psycopg.connect(host=str(root / "socket"), dbname="elp_b4", user="postgres",
                         autocommit=True, connect_timeout=3, options="-c statement_timeout=8000") as conn:
        result = run(conn, root, repo, Path(os.environ["B4_WORKBOOK"]),
                     Path(os.environ["B4_P4_EVIDENCE"]), Path(os.environ["B4_CONFIG"]))
    write_json(root / "verification.json", result)

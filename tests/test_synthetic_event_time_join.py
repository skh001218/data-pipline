"""Run the existing SCD2 SELECT on synthetic rows, then resolve its plan evidence."""
from contextlib import closing
from dataclasses import asdict
import sqlite3

from generalization.source_v2.event_time_join import plan_synthetic_event_time_join
from ingest.scd2_lab import as_of_sql


def test_scd2_half_open_match_and_plan_refusal():
    # Render the existing SCD2 lab SELECT unchanged; temp relations exist only in memory.
    query = as_of_sql("temp", "temp", "b").as_string()
    ids = ("boundary", "lower")
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("create temp table events (event_id text primary key, product_id text, event_ts integer)")
        db.execute("create temp table dim_product_scd2_b (product_id text, price integer, brand text, "
                   "category_id text, is_deleted integer, valid_from integer, valid_to integer)")
        db.executemany("insert into events values (?, ?, ?)", [("lower", "p", 10), ("boundary", "p", 20)])
        db.executemany("insert into dim_product_scd2_b values (?, 0, 'x', 'x', 0, ?, ?)",
                       [("p", 10, 20), ("p", 20, 30), ("other", 10, 30)])

        def observe():
            # Keep the LEFT JOIN placeholder to distinguish observed zero from missing evidence.
            rows = db.execute(query).fetchall()
            return rows, tuple((row[0], row[3] is not None) for row in rows)

        def plan(observed, key_verified=True):
            return plan_synthetic_event_time_join(ids, observed, as_of="event_time", key_verified=key_verified)

        rows, observed = observe()
        windows = [(row[0], row[2], row[3:5]) for row in rows]
        assert windows == [("boundary", 20, (20, 30)), ("lower", 10, (10, 20))]
        print(f"half-open actual rows={windows}")
        ready = plan(observed)
        assert (ready.status, ready.reasons, ready.execution_ready) == ("safe", ("structural_fanout_only",), False)
        assert plan(observed, key_verified=False).status == "unknown"
        assert plan(observed[1:]).reasons == ("unconfirmed_event_match_observation",)

        def assert_no_partial_result(denied, reason):
            # The plan verdict is all-or-nothing and exposes no SQL observation rows.
            assert asdict(denied) == {"status": "reject", "reasons": (reason,), "execution_ready": False}

        db.execute("delete from dim_product_scd2_b where product_id = ? and valid_from = ?", ("p", 20))
        _, gap = observe()
        assert gap == (("boundary", False), ("lower", True))
        denied = plan(gap)
        assert_no_partial_result(denied, "event_without_scd2_version")
        print(f"gap observations={gap}; verdict={asdict(denied)}")

        db.executemany("insert into dim_product_scd2_b values ('p', 0, 'x', 'x', 0, ?, ?)", [(15, 25), (20, 30)])
        _, overlap = observe()
        assert overlap == (("boundary", True), ("boundary", True), ("lower", True))
        denied = plan(overlap)
        assert_no_partial_result(denied, "event_with_multiple_scd2_versions")
        print(f"overlap observations={overlap}; verdict={asdict(denied)}")

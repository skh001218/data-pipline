"""Apply the existing synthetic replay's changes through the real offline CDC."""
from generalization.cdc_offline import CDCStorage, OfflineCDC
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after


def test_replayed_changes_match_independent_final_rows():
    table = "fixture_state"
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    changes = replay_after(plan)
    storage = CDCStorage(snapshot={table: []}, checkpoint=0)
    consumer = OfflineCDC(storage, checkpoint=0)

    def apply(batch):
        # Test-only format translation: seq is the synthetic CDC position;
        # due_us is a scheduling clock, not a position or commit timestamp.
        events = []
        for change in batch:
            assert change["synthetic_only"] is True
            assert change["data_origin"] in ("replay", "simulated_change")
            key, op = change["key"], change["op"]
            after = None if op == "DELETE" else {
                "key": key, "value": change["value"], "data_origin": "synthetic",
            }
            events.append({"lsn": change["seq"], "table": table, "key": key,
                           "op": op, "after": after, "data_origin": "synthetic"})
        consumer.advance(storage.persist(consumer.stage(events)))

    # The doomed row must actually be stored before replay delivers the delete.
    prefix = changes[:-1]
    apply(prefix)
    assert consumer.checkpoint == prefix[-1]["seq"]
    assert any(row["key"] == "fixture-delete-target" for row in storage.rows(table))
    consumer = OfflineCDC(storage, checkpoint=consumer.checkpoint)
    apply(replay_after(plan, prefix[-1]["checkpoint"]))

    # Oracle selects the last source change per key, without using translated
    # envelopes or folding the CDC sink's intermediate output.
    latest = [max((row for row in changes if row["key"] == key), key=lambda row: row["seq"])
              for key in sorted({row["key"] for row in changes})]
    expected = [{"key": row["key"], "value": row["value"], "data_origin": "synthetic"}
                for row in latest if row["op"] != "DELETE"]
    assert storage.rows(table) == expected == [
        {"key": "fixture-customer", "value": "fixture-tier-b", "data_origin": "synthetic"},
        {"key": "fixture-order", "value": "cancelled", "data_origin": "synthetic"},
    ]
    assert consumer.checkpoint == changes[-1]["seq"] == storage.applied_count == len(changes) == 6

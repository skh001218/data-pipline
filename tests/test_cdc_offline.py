"""Product tests for offline CDC; #150 expectations remain test-only."""
from copy import deepcopy
from pathlib import Path
import json

import pytest

from generalization.cdc_offline import CDCStorage, OfflineCDC


@pytest.fixture
def capture():
    return json.loads((Path(__file__).parent / "fixtures/p0_capture/cdc.json").read_text())


def setup(capture):
    storage = CDCStorage(snapshot={"orders": capture["snapshot"]["rows"]},
                         checkpoint=capture["snapshot"]["checkpoint"])
    return storage, OfflineCDC(storage, checkpoint=10)


def full_cdc(capture, through):
    # Independent #150 oracle: select the last change per key, not a replay loop.
    keys = {r["key"] for r in capture["snapshot"]["rows"]} | {c["key"] for c in capture["changes"]}
    result = []
    for key in sorted(keys):
        history = [c for c in capture["changes"] if c["key"] == key
                   and capture["snapshot"]["checkpoint"] < c["lsn"] <= through]
        if history:
            latest = max(history, key=lambda c: c["lsn"])
            if latest["op"] != "DELETE":
                result.append(latest["after"])
        else:
            result.extend(r for r in capture["snapshot"]["rows"] if r["key"] == key)
    return result


def test_150_crash_sequence(capture):
    storage, consumer = setup(capture)
    for step in capture["steps"]:
        checkpoint = consumer.checkpoint
        changes = [c for c in capture["changes"] if checkpoint < c["lsn"] <= step["through"]]
        before = storage.rows("orders")
        batch = consumer.stage(changes)
        assert storage.rows("orders") == before
        assert consumer.checkpoint == checkpoint
        assert batch.replay_duplicates == step["expected_replay_duplicates"]
        if step["failure"] != "before_durable":
            receipt = storage.persist(batch)
            assert consumer.checkpoint == checkpoint
            if step["failure"] is None:
                consumer.advance(receipt)
        assert consumer.checkpoint == step["expected_checkpoint"]
        assert storage.rows("orders") == step["expected_rows"]
        if step["failure"]:
            consumer = OfflineCDC(storage, checkpoint=consumer.checkpoint)
        else:
            assert storage.rows("orders") == full_cdc(capture, consumer.checkpoint)
    assert storage.rows("orders") == capture["expected_final_rows"]
    assert storage.applied_count == len(capture["changes"])


def test_conflict_after_durable_before_ack_is_atomic(capture):
    storage, consumer = setup(capture)
    storage.persist(consumer.stage(capture["changes"][:2]))
    consumer = OfflineCDC(storage, checkpoint=10)
    before = storage.rows("orders")
    with pytest.raises(ValueError, match="conflict"):
        consumer.stage([capture["conflicting_duplicate"], capture["changes"][2]])
    assert storage.rows("orders") == before
    assert consumer.checkpoint == 10
    assert storage.applied_count == 2


def test_exact_duplicates_and_identity_dimensions(capture):
    storage, consumer = setup(capture)
    first = capture["changes"][0]
    other_key = deepcopy(first)
    other_key["key"] = other_key["after"]["key"] = "other"
    other_table = deepcopy(first)
    other_table["table"] = "another_table"
    batch = consumer.stage([first, deepcopy(first), other_key, other_table])
    assert batch.replay_duplicates == 1
    consumer.advance(storage.persist(batch))
    assert storage.applied_count == 3
    assert len(storage.rows("orders")) == 3
    assert storage.rows("another_table") == [first["after"]]


@pytest.mark.parametrize("mutation", ["order", "op", "position", "origin", "key", "nan", "delete"])
def test_invalid_batch_has_no_partial_effect(capture, mutation):
    storage, consumer = setup(capture)
    events = deepcopy(capture["changes"][:2])
    if mutation == "order":
        events.reverse()
    elif mutation == "op":
        events[1]["op"] = "TRUNCATE"
    elif mutation == "position":
        events[1]["lsn"] = True
    elif mutation == "origin":
        events[1]["after"]["data_origin"] = "real"
    elif mutation == "key":
        events[1]["after"]["key"] = "wrong"
    elif mutation == "nan":
        events[1]["after"]["amount"] = float("nan")
    else:
        events[1]["op"] = "DELETE"
    with pytest.raises(ValueError):
        consumer.stage(events)
    assert storage.rows("orders") == capture["snapshot"]["rows"]
    assert storage.applied_count == 0
    assert consumer.checkpoint == 10


def test_confirmation_binding_and_staleness(capture):
    storage, consumer = setup(capture)
    batch = consumer.stage(capture["changes"][:1])
    with pytest.raises(ValueError):
        consumer.advance(batch)
    receipt = storage.persist(batch)
    restarted = OfflineCDC(storage, checkpoint=10)
    with pytest.raises(ValueError):
        restarted.advance(receipt)
    foreign_storage, foreign = setup(capture)
    foreign_receipt = foreign_storage.persist(foreign.stage(capture["changes"][:1]))
    with pytest.raises(ValueError):
        consumer.advance(foreign_receipt)
    consumer.advance(receipt)
    with pytest.raises(ValueError):
        consumer.advance(receipt)
    with pytest.raises(ValueError):
        storage.persist(batch)
    assert consumer.checkpoint == 20


def test_superseded_stage_and_storage_revision(capture):
    storage, consumer = setup(capture)
    old = consumer.stage(capture["changes"][:1])
    current = consumer.stage(capture["changes"][:2])
    with pytest.raises(ValueError):
        storage.persist(old)
    receipt = storage.persist(current)
    another = OfflineCDC(storage, checkpoint=10)
    another.advance(storage.persist(another.stage(capture["changes"][:3])))
    with pytest.raises(ValueError):
        consumer.advance(receipt)
    assert consumer.checkpoint == 10


def test_owned_copies_and_no_unconfirmed_resume(capture):
    storage, consumer = setup(capture)
    events = deepcopy(capture["changes"][:1])
    batch = consumer.stage(events)
    events[0]["after"]["amount"] = 999
    consumer.advance(storage.persist(batch))
    rows = storage.rows("orders")
    rows[0]["amount"] = 999
    assert storage.rows("orders") == full_cdc(capture, 20)
    with pytest.raises(ValueError):
        OfflineCDC(storage, checkpoint=30)
    with pytest.raises(ValueError):
        consumer.stage([capture["changes"][1], capture["changes"][0]])


def test_conflicting_repeat_within_stage(capture):
    storage, consumer = setup(capture)
    with pytest.raises(ValueError, match="conflict"):
        consumer.stage([capture["changes"][1], capture["conflicting_duplicate"]])
    assert storage.applied_count == 0


def test_reconstructed_confirmation_is_not_storage_confirmation(capture):
    from dataclasses import replace

    storage, consumer = setup(capture)
    batch = consumer.stage(capture["changes"][:1])
    with pytest.raises(ValueError):
        storage.persist(replace(batch))
    receipt = storage.persist(batch)
    with pytest.raises(ValueError):
        consumer.advance(replace(receipt))
    assert consumer.checkpoint == 10
    consumer.advance(receipt)
    assert consumer.checkpoint == 20


def test_empty_batch_and_snapshot_boundary(capture):
    storage, consumer = setup(capture)
    consumer.advance(storage.persist(consumer.stage([])))
    assert consumer.checkpoint == 10
    assert storage.applied_count == 0
    unknown = deepcopy(capture["changes"][0])
    unknown["lsn"] = 10
    with pytest.raises(ValueError):
        consumer.stage([unknown])
    assert storage.rows("orders") == capture["snapshot"]["rows"]


def test_repeat_metadata_conflict_is_not_silently_ignored(capture):
    storage, consumer = setup(capture)
    storage.persist(consumer.stage(capture["changes"][:1]))
    modified = deepcopy(capture["changes"][0])
    modified["commit_time"] = "2026-01-01T10:09:00Z"
    with pytest.raises(ValueError, match="conflict"):
        consumer.stage([modified])
    assert consumer.checkpoint == 10
    assert storage.applied_count == 1


def test_conflict_after_new_change_does_not_apply_prefix(capture):
    storage, consumer = setup(capture)
    events = deepcopy(capture["changes"][:2])
    conflict = deepcopy(events[1])
    conflict["after"]["amount"] = 999
    with pytest.raises(ValueError, match="conflict"):
        consumer.stage([*events, conflict])
    assert storage.rows("orders") == capture["snapshot"]["rows"]
    assert storage.applied_count == 0


def test_unseen_older_change_and_stale_consumer_refused(capture):
    storage, consumer = setup(capture)
    stale = OfflineCDC(storage, checkpoint=10)
    consumer.advance(storage.persist(consumer.stage(capture["changes"][:2])))
    unknown = deepcopy(capture["changes"][0])
    unknown["key"] = unknown["after"]["key"] = "unknown"
    with pytest.raises(ValueError):
        consumer.stage([unknown])
    with pytest.raises(ValueError):
        stale.stage(capture["changes"][:2])
    with pytest.raises(ValueError):
        OfflineCDC(storage, checkpoint=10)
    assert storage.applied_count == 2


@pytest.mark.parametrize("checkpoint", [True, -1, "10", 10.0])
def test_invalid_snapshot_position_refused(capture, checkpoint):
    with pytest.raises(ValueError):
        CDCStorage(snapshot={"orders": capture["snapshot"]["rows"]}, checkpoint=checkpoint)


def test_invalid_snapshot_rows_refused(capture):
    rows = deepcopy(capture["snapshot"]["rows"])
    with pytest.raises(ValueError):
        CDCStorage(snapshot={"orders": rows + rows}, checkpoint=10)
    rows[0]["data_origin"] = "real"
    with pytest.raises(ValueError):
        CDCStorage(snapshot={"orders": rows}, checkpoint=10)


def test_unknown_identity_at_acknowledged_position_refused(capture):
    storage, consumer = setup(capture)
    event = capture["changes"][0]
    consumer.advance(storage.persist(consumer.stage([event])))
    unknown = deepcopy(event)
    unknown["table"] = "unseen_table"
    with pytest.raises(ValueError):
        consumer.stage([unknown])
    assert storage.applied_count == 1

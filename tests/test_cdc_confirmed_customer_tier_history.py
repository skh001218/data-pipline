"""Check that only the atomically selected history can change the customer tier."""
import json

import pytest

from generalization import cdc_offline
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_replay_customer_history import (
    build_replayed_customer_tier_history,
    confirmed_customer_tier_versions,
)
from generalization.synthetic_source_replay import build_synthetic_replay
from lake_io.raw_reader import open_raw_container


def test_confirmed_customer_tier_survives_failed_update_and_reopen(tmp_path, monkeypatch):
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    root = tmp_path / 'customer-replay'
    local = cdc_offline.OfflineCDC.start_local(root, snapshot={'fixture_state': []}, checkpoint=0)
    def reopen():
        return cdc_offline.OfflineCDC.reopen_local(root)

    assert confirmed_customer_tier_versions(reopen()) == ()
    assert capture_replay_batch(local, plan, limit=2, customer_commit_us={2: 1000}) is not None
    local = reopen()
    pointer = root / 'checkpoint.json'
    prior_pointer = pointer.read_bytes()

    def versions(session):
        # Compare the complete public interval data independently of replay scheduling.
        return [(v.value, v.valid_from_us, v.valid_to_us) for v in confirmed_customer_tier_versions(session)]

    def read_selected(record_bytes):
        record = json.loads(record_bytes)
        with open_raw_container(cdc_offline._local_backend(root), record['name'], record['version']) as raw:
            return raw.read()

    prior_raw = read_selected(prior_pointer)
    initial = [('fixture-tier-a', 1000, None)]
    assert local.checkpoint == local.applied_count == 2 and versions(local) == initial
    # A preview can see the planned update while confirmed reads cannot.
    preview = build_replayed_customer_tier_history(plan, insert_commit_us=1000, update_commit_us=2000)
    assert preview.versions[1].value == 'fixture-tier-b'
    with pytest.raises(ValueError, match='^commit_time_unconfirmed$'):
        capture_replay_batch(local, plan, limit=2)
    with pytest.raises(ValueError, match='^commit_time_unconfirmed$'):
        capture_replay_batch(local, plan, limit=2, customer_commit_us={3: 2000})
    with pytest.raises(ValueError, match='^commit_order_unconfirmed$'):
        capture_replay_batch(local, plan, limit=2, customer_commit_us={4: 1000})
    assert pointer.read_bytes() == prior_pointer and versions(reopen()) == initial

    attempted = []
    def refuse_replace(source, target):
        assert target == pointer and versions(local) == initial
        candidate = json.loads(read_selected(source.read_bytes()))
        change = candidate['batches'][-1]['changes'][-1]
        assert (change['lsn'], change['key'], change['op'], change['commit_us']) == (
            4, 'fixture-customer', 'UPDATE', 2000,
        )
        attempted.append(target)
        raise OSError('synthetic checkpoint replace failure')

    with monkeypatch.context() as fault:
        fault.setattr(cdc_offline.os, 'replace', refuse_replace)
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$'):
            capture_replay_batch(local, plan, limit=2, customer_commit_us={4: 2000})
    assert attempted == [pointer] and pointer.read_bytes() == prior_pointer
    failed = reopen()
    assert read_selected(prior_pointer) == prior_raw
    assert (local.checkpoint, versions(local)) == (2, initial)
    assert (failed.checkpoint, failed.applied_count, versions(failed)) == (2, 2, initial)

    assert capture_replay_batch(failed, plan, limit=2, customer_commit_us={4: 2000}) is not None
    restored = reopen()
    assert restored.checkpoint == restored.applied_count == 4
    assert versions(restored) == [('fixture-tier-a', 1000, 2000), ('fixture-tier-b', 2000, None)]
    for instant, expected in ((1999, 'fixture-tier-a'), (2000, 'fixture-tier-b')):
        assert [v for v, start, end in versions(restored) if start <= instant and (end is None or instant < end)] == [expected]

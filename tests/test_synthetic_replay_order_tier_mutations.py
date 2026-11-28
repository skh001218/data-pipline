"""Verify the paid-order tier join after replayed corrections and deletion."""
from calendar import timegm
from datetime import datetime

import pytest

from generalization import synthetic_source_replay as replay
from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_order_customer_tier_join import join_confirmed_paid_order_tiers
from generalization.synthetic_replay_cdc import capture_replay_batch


def test_reopened_order_tier_changes_only_for_corrected_then_deleted_order(tmp_path):
    boundary = timegm(datetime(2500, 1, 1).timetuple()) * 1_000_000 + 1
    dim_root = tmp_path / 'customer-history'
    dim = OfflineCDC.start_local(dim_root, snapshot={'fixture_state': []}, checkpoint=0)
    dim_plan = replay.build_synthetic_replay(T0_us=100, num=2, den=1)
    assert capture_replay_batch(dim, dim_plan, limit=4,
                                customer_commit_us={2: boundary - 1_000_000, 4: boundary}) is not None
    dim = OfflineCDC.reopen_local(dim_root)
    assert dim.checkpoint == 4

    target, control = 'fixture-order-before', 'fixture-order-boundary'
    original_time = '2500-01-01T00:00:00.000000Z'
    corrected_time = '2500-01-01T00:00:00.000002Z'
    # Both selectable plans share their initial rows but never share resume identities.
    settings = dict(T0_us=100, num=2, den=1)
    legacy_plan = replay.build_synthetic_keyed_order_replay(**settings)
    plan = replay.build_synthetic_keyed_order_replay(**settings, include_mutations=True)
    legacy_rows, mutation_rows = replay.replay_after(legacy_plan), replay.replay_after(plan)
    assert len(legacy_rows) == 2 and len(mutation_rows) == 4
    assert [{k: v for k, v in row.items() if k != 'checkpoint'} for row in legacy_rows] == [
        {k: v for k, v in row.items() if k != 'checkpoint'} for row in mutation_rows[:2]
    ]
    assert legacy_rows[1]['checkpoint']['schedule_sha256'] != mutation_rows[1]['checkpoint']['schedule_sha256']
    root = tmp_path / 'order-replay'
    orders = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)

    def confirm_and_reopen(session, limit, expected_position):
        # Exercise actual capture, saved token reconstruction, and independent state restoration.
        captured = capture_replay_batch(session, plan, limit=limit)
        assert captured is not None
        receipt, token = captured
        restored = OfflineCDC.reopen_local(root)
        assert restored.checkpoint == restored.applied_count == receipt.position == expected_position
        assert restored.confirmed_replay_checkpoint() == token
        return restored

    orders = confirm_and_reopen(orders, 2, 2)
    # The wrong plan cannot change the selected history even at the common prefix.
    pointer = (root / 'checkpoint.json').read_bytes()
    with pytest.raises(ValueError, match='^replay_checkpoint_mismatch$'):
        capture_replay_batch(orders, legacy_plan)
    assert (root / 'checkpoint.json').read_bytes() == pointer
    initial = {row['key']: row for row in orders.rows('orders')}
    assert initial[target]['paid_at'] == original_time
    assert join_confirmed_paid_order_tiers(orders, dim) == ((target, 'fixture-tier-a'), (control, 'fixture-tier-b'))

    orders = confirm_and_reopen(orders, 1, 3)
    updated = {row['key']: row for row in orders.rows('orders')}
    assert updated == {target: dict(initial[target], paid_at=corrected_time, data_origin='simulated_change'),
                       control: initial[control]}
    assert join_confirmed_paid_order_tiers(orders, dim) == ((target, 'fixture-tier-b'), (control, 'fixture-tier-b'))

    orders = confirm_and_reopen(orders, 1, 4)
    assert orders.rows('orders') == [initial[control]]
    assert join_confirmed_paid_order_tiers(orders, dim) == ((control, 'fixture-tier-b'),)

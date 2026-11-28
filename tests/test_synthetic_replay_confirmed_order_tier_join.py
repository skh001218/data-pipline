"""Join reopened paid orders to reopened SCD2 history at microsecond precision."""
from calendar import timegm
from datetime import datetime

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_order_customer_tier_join import join_confirmed_paid_order_tiers
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import (
    build_synthetic_keyed_order_replay,
    build_synthetic_order_replay,
    build_synthetic_replay,
)


def test_replayed_confirmed_order_tiers_and_missing_customer_key(tmp_path):
    # Choose an epoch magnitude where float seconds cannot preserve every microsecond.
    boundary = timegm(datetime(2500, 1, 1).timetuple()) * 1_000_000 + 1
    dim_root = tmp_path / 'customer-history'
    dim = OfflineCDC.start_local(dim_root, snapshot={'fixture_state': []}, checkpoint=0)
    dim_plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    assert capture_replay_batch(dim, dim_plan, limit=4,
                                customer_commit_us={2: boundary - 1_000_000, 4: boundary}) is not None
    dim = OfflineCDC.reopen_local(dim_root)
    assert dim.checkpoint == 4

    order_root = tmp_path / 'keyed-orders'
    orders = OfflineCDC.start_local(order_root, snapshot={'orders': []}, checkpoint=0)
    plan = build_synthetic_keyed_order_replay(T0_us=100, num=2, den=1)
    assert capture_replay_batch(orders, plan, limit=1) is not None
    orders = OfflineCDC.reopen_local(order_root)
    assert orders.checkpoint == 1
    with pytest.raises(ValueError, match='^replay_checkpoint_mismatch$'):
        capture_replay_batch(orders, build_synthetic_order_replay(T0_us=100, num=2, den=1))
    assert capture_replay_batch(orders, plan) is not None
    orders = OfflineCDC.reopen_local(order_root)
    assert orders.checkpoint == orders.applied_count == 2
    assert join_confirmed_paid_order_tiers(orders, dim) == (
        ('fixture-order-before', 'fixture-tier-a'),
        ('fixture-order-boundary', 'fixture-tier-b'),
    )

    # Confirm a mixed batch through real CDC, omitting the second key rather than inventing one.
    mixed_root = tmp_path / 'mixed-orders'
    mixed = OfflineCDC.start_local(mixed_root, snapshot={'orders': []}, checkpoint=0)
    rows = orders.rows('orders')
    assert rows[1].pop('customer_id') == 'fixture-customer'
    mixed.capture_local([dict(lsn=i, table='orders', key=row['key'], op='INSERT',
                              after=row, data_origin=row['data_origin']) for i, row in enumerate(rows, 1)])
    mixed = OfflineCDC.reopen_local(mixed_root)
    assert mixed.checkpoint == 2 and 'customer_id' not in mixed.rows('orders')[1]
    with pytest.raises(ValueError, match='^explicit_synthetic_order_key_and_event_time_required$'):
        join_confirmed_paid_order_tiers(mixed, dim)

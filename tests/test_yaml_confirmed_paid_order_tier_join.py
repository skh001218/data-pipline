"""Join two YAML-confirmed synthetic stores after reopening their files."""
from calendar import timegm
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.synthetic_order_customer_tier_join import join_confirmed_paid_order_tiers
from generalization.synthetic_source_replay import (
    build_synthetic_contract_order_replay,
    build_synthetic_customer_tier_replay,
)


def test_yaml_confirmed_paid_orders_join_reopened_customer_history(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    customer_root, order_root = tmp_path / 'customers', tmp_path / 'orders'
    customers = OfflineCDC.start_local(customer_root, snapshot={'customers': []}, checkpoint=0)
    orders = OfflineCDC.start_local(order_root, snapshot={'orders': []}, checkpoint=0)
    customer_plan = build_synthetic_customer_tier_replay(T0_us=100, num=2, den=1)
    # Use a boundary where float epochs cannot preserve adjacent microseconds.
    boundary = timegm(datetime(2500, 1, 1, tzinfo=timezone.utc).utctimetuple()) * 1_000_000 + 1
    captured = capture_replay_batch_from_yaml(
        customers, raw, table='customers', plan=customer_plan,
        customer_commit_us={1: boundary - 1_000_000, 2: boundary},
    )
    assert captured is not None and captured[0].position == 2
    customers = OfflineCDC.reopen_local(customer_root)
    assert customers.checkpoint == customers.applied_count == 2

    # Supply only the synthetic order schedule in the test; run real replay, YAML validation and storage.
    # The plan hash includes these payloads, so the test tokens cannot stand in for the shipped example.
    order_rows = tuple(
        (offset, 'INSERT', cdc_key, (('order_id', order_id), ('customer_id', customer_id),
                                    ('paid_at', paid_at)), 'replay')
        for offset, cdc_key, order_id, customer_id, paid_at in (
            (0, 'cdc-1', 'before', 'fixture-customer-id', '2500-01-01T00:00:00.000000Z'),
            (1, 'cdc-2', 'boundary', 'fixture-customer-id', '2500-01-01T00:00:00.000001Z'),
            (2, 'cdc-3', 'no-version', 'fixture-customer', '2500-01-01T00:00:00.000001Z'),
        )
    )
    with patch('generalization.synthetic_source_replay._CONTRACT_ORDER_EVENT_ROWS', order_rows):
        order_plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)
        first = capture_replay_batch_from_yaml(orders, raw, table='orders', plan=order_plan, limit=2)
        assert first is not None and first[0].position == 2
        orders = OfflineCDC.reopen_local(order_root)
        assert orders.checkpoint == orders.applied_count == 2
        assert join_confirmed_paid_order_tiers(orders, customers, customer_table='customers') == (
            ('before', 'fixture-tier-a'), ('boundary', 'fixture-tier-b'),
        )

        # The internal CDC customer key has no version as an explicit business key.
        mixed = capture_replay_batch_from_yaml(orders, raw, table='orders', plan=order_plan, checkpoint=first[1])
        assert mixed is not None and mixed[0].position == 3
    orders = OfflineCDC.reopen_local(order_root)
    assert orders.checkpoint == orders.applied_count == 3
    pointers = [path / 'checkpoint.json' for path in (order_root, customer_root)]
    before = [p.read_bytes() for p in pointers]
    with pytest.raises(ValueError, match='^event_without_scd2_version$'):
        join_confirmed_paid_order_tiers(orders, customers, customer_table='customers')
    assert [p.read_bytes() for p in pointers] == before

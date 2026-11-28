"""Check privacy on both YAML declarations before any confirmed join input is read."""
from calendar import timegm
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC, _local_backend
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.synthetic_order_customer_tier_join import join_confirmed_paid_order_tiers_from_yaml
from generalization.synthetic_source_replay import (
    build_synthetic_contract_order_tier_replay,
    build_synthetic_customer_tier_replay,
)

from lake_io.raw_reader import open_raw_container


def test_yaml_paid_join_checks_both_tables_before_reads(tmp_path):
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

    # Select the shipped synthetic order schedule without replacing replay inputs.
    order_plan = build_synthetic_contract_order_tier_replay(T0_us=100, num=2, den=1)
    first = capture_replay_batch_from_yaml(orders, raw, table='orders', plan=order_plan, limit=2)
    assert first is not None and first[0].position == 2
    orders = OfflineCDC.reopen_local(order_root)
    assert orders.checkpoint == orders.applied_count == 2

    def snapshot(session, root, receipt, table):
        # Compare only the selected verified history, not an arbitrary nearby raw file.
        with open_raw_container(_local_backend(root), receipt.name, receipt.version) as stream:
            return session.checkpoint, session.rows(table), (root / 'checkpoint.json').read_bytes(), stream.read()

    targets = ((order_root, first[0], 'orders'), (customer_root, captured[0], 'customers'))
    before = [snapshot(session, *target) for session, target in zip((orders, customers), targets)]
    # This is intentionally a separate synthetic test declaration, not an approved change to the canonical policy.
    fixture = raw.replace(b'pii: { email: drop, customer_id: hash }', b'pii: { email: drop }', 1)
    assert fixture != raw
    assert join_confirmed_paid_order_tiers_from_yaml(orders, customers, fixture) == (
        ('before', 'fixture-tier-a'), ('boundary', 'fixture-tier-b'),
    )

    blocked = [
        (raw, 'pii_hash_contract_unconfirmed'),
        (fixture.replace(b'key: order_id\n', b'key: order_id\n    pii: { unrelated: hash }\n', 1),
         'pii_hash_contract_unconfirmed'),
        (fixture.replace(b'pii: { email: drop }', b'pii: { email: drop, value: keep }', 1),
         'pii_join_dependency_unavailable'),
        (b'[', 'source_yaml_invalid'),
    ]
    for column in (b'order_id', b'customer_id', b'paid_at'):
        blocked.append((fixture.replace(b'key: order_id\n', b'key: order_id\n    pii: { ' + column + b': drop }\n', 1),
                        'pii_join_dependency_unavailable'))
    for column in (b'customer_id', b'value'):
        blocked.append((fixture.replace(b'pii: { email: drop }', b'pii: { email: drop, ' + column + b': drop }', 1),
                        'pii_join_dependency_unavailable'))
    blocked.append((fixture.replace(b'order_paid: paid_at', b'order_paid: created_at', 1), 'paid_tier_join_declaration_unconfirmed'))
    with (patch.object(orders, 'rows', side_effect=AssertionError('unexpected order rows read')) as order_rows,
          patch.object(orders, 'confirmed_changes', side_effect=AssertionError('unexpected order history read')) as order_history,
          patch.object(customers, 'rows', side_effect=AssertionError('unexpected customer rows read')) as customer_rows,
          patch.object(customers, 'confirmed_changes', side_effect=AssertionError('unexpected customer history read')) as customer_history):
        for declaration, reason in blocked:
            with pytest.raises(ValueError, match=f'^{reason}$'):
                join_confirmed_paid_order_tiers_from_yaml(orders, customers, declaration)
        for reader in (order_rows, order_history, customer_rows, customer_history):
            reader.assert_not_called()

    assert [snapshot(OfflineCDC.reopen_local(target[0]), *target) for target in targets] == before

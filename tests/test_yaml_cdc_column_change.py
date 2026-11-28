"""Exercise table-local column changes before actual YAML replay capture."""
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import (
    LocalCDCColumnChange,
    SyntheticCDCColumnCheck,
    capture_replay_batch_from_yaml,
)
from generalization.synthetic_source_replay import (
    build_synthetic_contract_order_replay,
    build_synthetic_customer_tier_replay,
)
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_yaml_cdc_guards_only_the_table_with_schema_change(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    order_root, customer_root = tmp_path / 'orders', tmp_path / 'customers'
    order_plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1)
    customer_plan = build_synthetic_customer_tier_replay(T0_us=100, num=2, den=1)
    orders = OfflineCDC.start_local(order_root, snapshot={'orders': []}, checkpoint=0)
    customers = OfflineCDC.start_local(customer_root, snapshot={'customers': []}, checkpoint=0)
    order_columns = {'order_id': 'text', 'status': 'text'}
    customer_columns = {'customer_id': 'text', 'value': 'text'}
    notices = []

    def collect_orders(session, current, *, previous=order_columns, report=notices.append, table='orders'):
        # Column metadata is caller-supplied for the selected table, never inferred from rows.
        return capture_replay_batch_from_yaml(
            session, raw, table='orders', plan=order_plan, limit=1,
            column_check=SyntheticCDCColumnCheck(table, previous, current, report),
        )

    def evidence(session, root):
        pointer = (root / 'checkpoint.json').read_bytes()
        record = json.loads(pointer)
        with open_raw_container(session._backend, record['name'], record['version']) as stream:
            return session.checkpoint, session.rows('orders'), pointer, stream.read()

    added = dict(order_columns, note='text')

    def record_addition(notice):
        assert orders.checkpoint == 0
        notices.append(notice)

    assert collect_orders(orders, added, report=record_addition) is not None
    assert notices == [LocalCDCColumnChange('orders', 'columns_added', added=('note',))]
    orders = OfflineCDC.reopen_local(order_root)
    saved = evidence(orders, order_root)
    assert saved[0] == 1 and saved[1][0]['status'] == 'paid'

    # A disappearing name is blocking even if a replacement has the same type.
    cases = (
        (order_columns, {'order_id': 'text'}, 'orders',
         LocalCDCColumnChange('orders', 'blocked_schema_change', removed=('status',))),
        (order_columns, {'order_id': 'text', 'order_status': 'text'}, 'orders',
         LocalCDCColumnChange('orders', 'blocked_schema_change', added=('order_status',), removed=('status',))),
        (order_columns, dict(order_columns, status='integer', note='text'), 'orders',
         LocalCDCColumnChange('orders', 'blocked_schema_change', added=('note',), type_changed=('status',))),
        (added, None, 'orders', LocalCDCColumnChange('orders', 'column_metadata_unconfirmed')),
        (None, order_columns, 'orders', LocalCDCColumnChange('orders', 'column_metadata_unconfirmed')),
        (order_columns, {}, 'orders', LocalCDCColumnChange('orders', 'column_metadata_unconfirmed')),
        (order_columns, dict(order_columns, status=''), 'orders',
         LocalCDCColumnChange('orders', 'column_metadata_unconfirmed')),
        (order_columns, order_columns, 'customers', LocalCDCColumnChange('orders', 'column_metadata_unconfirmed')),
    )
    # Spy at the collector, replay and persistence boundaries; refusals take none of them.
    with (
        patch('generalization.source_v2.confirmed_cdc.capture_replay_batch') as collector,
        patch('generalization.synthetic_replay_cdc.replay_after') as replay,
        patch.object(LocalBackend, 'ingest_raw') as write,
        patch('generalization.cdc_offline._write_position') as pointer,
    ):
        for prior, current, table, notice in cases:
            with pytest.raises(ValueError, match=f'^{notice.status}$'):
                collect_orders(orders, current, previous=prior, table=table)
        assert notices[1:] == [notice for _, _, _, notice in cases]
        for seam in (collector, replay, write, pointer):
            seam.assert_not_called()
    assert evidence(OfflineCDC.reopen_local(order_root), order_root) == saved

    # A separate unchanged table on the same YAML is still collectable after the refusals.
    assert capture_replay_batch_from_yaml(
        customers, raw, table='customers', plan=customer_plan, limit=1, customer_commit_us={1: 1000},
        column_check=SyntheticCDCColumnCheck('customers', customer_columns, customer_columns, notices.append),
    ) is not None
    customers = OfflineCDC.reopen_local(customer_root)
    assert customers.checkpoint == 1 and customers.rows('customers')[0]['value'] == 'fixture-tier-a'
    assert len(notices) == 1 + len(cases)
    # Only incompatible orders metadata marks a local pause; customers emits no pause.
    assert [(notice.table, notice.capture_state) for notice in notices] == [
        ('orders', None),
        ('orders', 'paused_schema_change'), ('orders', 'paused_schema_change'),
        ('orders', 'paused_schema_change'),
        *[('orders', None)] * 5,
    ]
    assert evidence(OfflineCDC.reopen_local(order_root), order_root) == saved

"""Verify CDC event provenance and privacy before opening confirmed source rows."""
import json
from datetime import datetime
from functools import partial
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC, _local_backend
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml, confirmed_table_rows_from_yaml
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_contract_order_replay
from lake_io.raw_reader import open_raw_container


def test_confirmed_pii_guards_derived_rows_and_event_ids(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    drop = raw.replace(b'    key: order_id\n', b'    key: order_id\n    pii: { key: drop }\n', 1)
    other = drop.replace(b'source_id: shop_demo', b'source_id: other_demo', 1)
    plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)
    roots = [tmp_path / str(index) for index in range(3)]
    receipts = []
    for root, config in zip(roots, (drop, other, None)):
        session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
        result = (capture_replay_batch(session, plan, limit=1) if config is None else
                  capture_replay_batch_from_yaml(session, config, table='orders', plan=plan, limit=1))
        assert result is not None
        receipts.append(result[0])

    def snapshot(root, receipt):
        # Capture the original bytes through the verified reader and independently reopen the selected state.
        restored = OfflineCDC.reopen_local(root)
        pointer = (root / 'checkpoint.json').read_bytes()
        assert restored.checkpoint == receipt.position == json.loads(pointer)['position'] == 1
        with open_raw_container(_local_backend(root), receipt.name, receipt.version) as stream:
            return restored.rows('orders'), pointer, stream.read()

    before = [snapshot(root, receipt) for root, receipt in zip(roots, receipts)]
    root = roots[0]
    def rules(policy):
        return drop.replace(b'pii: { key: drop }', b'pii: { key: drop, ' + policy + b' }', 1)

    # Failure must occur before the actual raw-file seam; this spy does not replace positive I/O.
    with patch('generalization.cdc_offline.open_raw_container', wraps=open_raw_container) as reader:
        for target, config, reason in (
            (roots[1], drop, 'cdc_store_binding_mismatch'),
            (roots[2], drop, 'cdc_store_binding_unconfirmed'),
            (root, raw, 'cdc_store_binding_mismatch'),
            (root, rules(b'customer_id: hash'), 'pii_hash_contract_unconfirmed'),
            (root, rules(b'order_id: drop'), 'pii_event_dependency_unavailable'),
            (root, rules(b'paid_at: drop'), 'pii_event_dependency_unavailable'),
            (root, rules(b'data_origin: drop'), 'pii_event_dependency_unavailable'),
            (root, drop.replace(b'key: order_id', b'key: key', 1), 'pii_event_dependency_unavailable'),
        ):
            with pytest.raises(ValueError, match=f'^{reason}$'):
                confirmed_table_events_from_yaml(target, config, table='orders')
        for project in (partial(confirmed_table_rows_from_yaml, root), partial(confirmed_table_events_from_yaml, root)):
            for config, reason in ((rules(b'key: keep'), 'source_yaml_invalid'),
                                   (rules(b'email: redact'), 'source_configuration_invalid')):
                with pytest.raises(ValueError, match=f'^{reason}$'):
                    project(config, table='orders')
            with pytest.raises(ValueError, match='^pii_hash_contract_unconfirmed$'):
                project(raw, table='customers')
        reader.assert_not_called()

    events = confirmed_table_events_from_yaml(root, drop, table='orders')
    assert [(event.event_id, event.event_ts_utc, event.action, event.data_origin) for event in events] == [
        (f'shop_demo:orders:target-order:{action}', datetime.fromisoformat(f'2026-01-01T00:00:{seconds}Z'), action, 'replay')
        for action, seconds in (('order_cancelled', '04'), ('order_created', '01'), ('order_paid', '02'))
    ]
    assert [snapshot(path, receipt) for path, receipt in zip(roots, receipts)] == before

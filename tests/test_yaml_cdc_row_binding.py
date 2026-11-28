"""Require persisted CDC provenance and privacy before opening source rows."""
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC, _local_backend
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_events import confirmed_table_rows_from_yaml
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_contract_order_tier_replay
from lake_io.raw_reader import open_raw_container


def test_cdc_row_projection_checks_committed_source_and_rules_before_raw_read(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    marker = b'    key: order_id\n'
    protected = canonical.replace(marker, marker + b'    pii: { customer_id: drop }\n', 1)
    other = protected.replace(b'source_id: shop_demo', b'source_id: other_demo', 1)
    hash_required = protected.replace(b'customer_id: drop', b'customer_id: hash', 1)
    plan = build_synthetic_contract_order_tier_replay(T0_us=100, num=2, den=1)
    # Same table, plan, contents and offset; directory names don't identify a source.
    roots = [tmp_path / str(i) for i in range(3)]
    receipts = []
    for root, config in zip(roots, (protected, other, None)):
        session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
        first = (capture_replay_batch(session, plan, limit=1) if config is None else
                 capture_replay_batch_from_yaml(session, config, table='orders', plan=plan, limit=1))
        assert first is not None
        receipts.append(first[0])
    legacy = OfflineCDC.reopen_local(roots[2])
    # YAML resume of a previously committed non-YAML prefix must not certify it.
    resumed = capture_replay_batch_from_yaml(legacy, protected, table='orders', plan=plan, limit=1)
    assert resumed is not None
    receipts[2] = resumed[0]

    def snapshot(root, receipt):
        pointer = (root / 'checkpoint.json').read_bytes()
        record = json.loads(pointer)
        restored = OfflineCDC.reopen_local(root)
        assert (record['name'], record['version'], record['position']) == (receipt.name, receipt.version, restored.checkpoint)
        with open_raw_container(_local_backend(root), receipt.name, receipt.version) as stream:
            return restored.checkpoint, restored.rows('orders'), pointer, stream.read()

    before = [snapshot(root, receipt) for root, receipt in zip(roots, receipts)]
    with patch('generalization.cdc_offline.open_raw_container', wraps=open_raw_container) as reader:
        for root, config, reason in (
            (roots[1], protected, 'cdc_store_binding_mismatch'),
            (roots[2], protected, 'cdc_store_binding_unconfirmed'),
            (roots[0], canonical, 'cdc_store_binding_mismatch'),
            (roots[0], hash_required, 'pii_hash_contract_unconfirmed'),
        ):
            with pytest.raises(ValueError, match=f'^{reason}$'):
                confirmed_table_rows_from_yaml(root, config, table='orders')
        reader.assert_not_called()
    stored = dict(source_id='shop_demo', table='orders', pii={'customer_id': 'drop'})
    assert json.loads(before[0][2])['binding'] == json.loads(before[0][3])['binding'] == stored
    assert 'binding' not in json.loads(before[2][2]) and 'binding' not in json.loads(before[2][3])
    assert before[0][1][0]['customer_id'] == 'fixture-customer-id'
    assert confirmed_table_rows_from_yaml(roots[0], protected, table='orders') == (
        dict(order_id='before', paid_at='2500-01-01T00:00:00.000000Z', data_origin='replay'),
    )
    restored = OfflineCDC.reopen_local(roots[0])
    with pytest.raises(ValueError, match='^cdc_store_binding_mismatch$'):
        capture_replay_batch_from_yaml(restored, canonical, table='orders', plan=plan, limit=1)
    assert [snapshot(root, receipt) for root, receipt in zip(roots, receipts)] == before
    assert [item[0] for item in before] == [1, 1, 2]

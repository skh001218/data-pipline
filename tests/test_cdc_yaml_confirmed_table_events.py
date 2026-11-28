"""Exercise #147 YAML validation before confirmed synthetic event extraction."""
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml
from generalization.source_v2.validator import assess_safety
from generalization.source_v2.yaml_loader import _load
from generalization.synthetic_source_replay import build_synthetic_contract_order_replay


def test_yaml_changes_confirmed_projection_and_invalid_settings_never_read_rows(tmp_path):
    # The unchanged §18.5 YAML is the real schema input; no connection is opened.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    original = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    revised = original.replace(b'order_paid: paid_at', b'order_paid: created_at', 1)
    assert revised != original
    root = tmp_path / 'orders'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)
    assert capture_replay_batch_from_yaml(session, original, table='orders', plan=plan, limit=1) is not None
    assert OfflineCDC.reopen_local(root).checkpoint == 1
    created, paid = '2026-01-01T00:00:01Z', '2026-01-01T00:00:02Z'
    before = (root / 'checkpoint.json').read_bytes()

    for raw, expected in ((original, paid), (revised, created)):
        status = assess_safety(_load(raw))
        assert status['configuration_valid'] and status['errors'] == [] and status['execution_ready'] is False
        events = confirmed_table_events_from_yaml(root, raw, table='orders')
        assert [(r.event_id, r.event_ts_utc, r.action, r.data_origin) for r in events] == [
            ('shop_demo:orders:target-order:order_cancelled', datetime.fromisoformat('2026-01-01T00:00:04Z'), 'order_cancelled', 'replay'),
            ('shop_demo:orders:target-order:order_created', datetime.fromisoformat(created), 'order_created', 'replay'),
            ('shop_demo:orders:target-order:order_paid', datetime.fromisoformat(expected), 'order_paid', 'replay'),
        ]

    # Invalid declarations must fail before any verified raw-file open.
    invalid = (
        (original.replace(b'order_paid: paid_at', b'order_paid: [paid_at]', 1), 'orders', 'source_configuration_invalid'),
        (original.replace(b'order_paid: paid_at', b'order_paid: paid_at, order_paid: corrected_at', 1), 'orders', 'source_yaml_invalid'),
        (original.replace(b'key: order_id', b'key: [order_id, key]', 1), 'orders', 'table_event_declaration_unconfirmed'),
        (original.replace(b'order_paid: paid_at', b'order_paid: "bad column"', 1), 'orders', 'table_event_declaration_unconfirmed'),
        (original, 'missing_table', 'table_event_declaration_unconfirmed'),
    )
    with patch('generalization.cdc_offline.open_raw_container') as reader:
        for raw, table, reason in invalid:
            assert raw != original or table != 'orders'
            with pytest.raises(ValueError, match=f'^{reason}$'):
                confirmed_table_events_from_yaml(root, raw, table=table)
        reader.assert_not_called()
    assert (root / 'checkpoint.json').read_bytes() == before

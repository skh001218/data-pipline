"""Exercise #147 YAML validation before confirmed synthetic event extraction."""
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml
from generalization.source_v2.validator import assess_safety
from generalization.source_v2.yaml_loader import _load


def test_yaml_changes_confirmed_projection_and_invalid_settings_never_read_rows(tmp_path):
    # The unchanged §18.5 YAML is the real schema input; no connection is opened.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    original = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    revised = original.replace(b'order_paid: paid_at', b'order_paid: corrected_at', 1)
    assert revised != original
    root = tmp_path / 'orders'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    first, second = '2026-01-01T12:00:00.000001Z', '2026-01-01T12:00:00.000002Z'
    row = dict(key='cdc-1', order_id='o1', created_at=first, paid_at=first, corrected_at=second,
               cancelled_at=None, data_origin='replay')
    session.capture_local([dict(lsn=1, op='INSERT', table='orders', key='cdc-1', after=row, data_origin='replay')])
    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == 1
    before = (root / 'checkpoint.json').read_bytes()

    for raw, expected in ((original, first), (revised, second)):
        status = assess_safety(_load(raw))
        assert status['configuration_valid'] and status['errors'] == [] and status['execution_ready'] is False
        events = confirmed_table_events_from_yaml(session, raw, table='orders')
        assert [(r.event_id, r.event_ts_utc, r.action, r.data_origin) for r in events] == [
            ('shop_demo:orders:o1:order_created', datetime.fromisoformat(first), 'order_created', 'replay'),
            ('shop_demo:orders:o1:order_paid', datetime.fromisoformat(expected), 'order_paid', 'replay'),
        ]

    # Catch bypasses of either the extraction entry point or the confirmed-row accessor.
    invalid = (
        (original.replace(b'order_paid: paid_at', b'order_paid: [paid_at]', 1), 'orders', 'source_configuration_invalid'),
        (original.replace(b'order_paid: paid_at', b'order_paid: paid_at, order_paid: corrected_at', 1), 'orders', 'source_yaml_invalid'),
        (original.replace(b'key: order_id', b'key: [order_id, key]', 1), 'orders', 'table_event_declaration_unconfirmed'),
        (original.replace(b'order_paid: paid_at', b'order_paid: "bad column"', 1), 'orders', 'table_event_declaration_unconfirmed'),
        (original, 'missing_table', 'table_event_declaration_unconfirmed'),
    )
    with patch.object(session, 'rows', side_effect=AssertionError('unexpected row read')) as rows, \
         patch.object(session, 'table_events', side_effect=AssertionError('unexpected extraction')) as extract:
        for raw, table, reason in invalid:
            assert raw != original or table != 'orders'
            with pytest.raises(ValueError, match=f'^{reason}$'):
                confirmed_table_events_from_yaml(session, raw, table=table)
        rows.assert_not_called()
        extract.assert_not_called()
    assert (root / 'checkpoint.json').read_bytes() == before

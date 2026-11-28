"""Verify YAML privacy at the confirmed local row and event output boundaries."""
import json
from functools import partial
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC, _local_backend
from generalization.source_v2.confirmed_events import (
    confirmed_table_events_from_yaml,
    confirmed_table_rows_from_yaml,
)
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_confirmed_pii_guards_derived_rows_and_event_ids(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    # Use synthetic sentinels, including a duplicate of the dropped value in the internal envelope key.
    protected = 'fixture-protected'
    stamp = '2026-01-01T12:00:00Z'
    row = dict(key=protected, order_id='fixture-order', email=protected, customer_id='fixture-customer', created_at=stamp,
               paid_at=stamp, cancelled_at=None, data_origin='synthetic')
    root = tmp_path / 'orders'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    receipt = session.capture_local([
        dict(lsn=1, op='INSERT', table='orders', key=protected, after=row, data_origin='synthetic'),
    ])
    assert receipt is not None
    pointer = root / 'checkpoint.json'

    def confirmed_bytes():
        with open_raw_container(_local_backend(root), receipt.name, receipt.version) as stream:
            return stream.read()

    before = pointer.read_bytes(), confirmed_bytes()
    assert json.loads(before[1])['batches'][0]['changes'][0]['after'] == row
    session = OfflineCDC.reopen_local(root)
    drop = raw.replace(b'key: order_id\n', b'key: order_id\n    pii: { email: drop }\n', 1)
    hash_required = drop.replace(b'pii: { email: drop }', b'pii: { email: drop, customer_id: hash }', 1)
    drop_id = drop.replace(b'pii: { email: drop }', b'pii: { email: drop, order_id: drop }', 1)
    drop_clock = drop.replace(b'pii: { email: drop }', b'pii: { email: drop, paid_at: drop }', 1)
    internal_id = drop.replace(b'key: order_id\n', b'key: key\n', 1)
    malformed = drop.replace(b'pii: { email: drop }', b'pii: { email: drop, email: keep }', 1)
    invalid = drop.replace(b'pii: { email: drop }', b'pii: { email: redact }', 1)

    with (patch.object(LocalBackend, 'ingest_raw') as write,
          patch('generalization.cdc_offline._write_position') as checkpoint):
        # Legacy event output remains separate; legacy storage no longer qualifies for YAML row output.
        with pytest.raises(ValueError, match='^cdc_store_binding_unconfirmed$'):
            confirmed_table_rows_from_yaml(root, drop, table='orders')
        events = confirmed_table_events_from_yaml(session, drop, table='orders')
        assert [event.event_id for event in events] == [
            'shop_demo:orders:fixture-order:order_created', 'shop_demo:orders:fixture-order:order_paid',
        ]
        # Block before reading any rows, so a valid row cannot escape alongside a protected one.
        with patch.object(session, 'rows', side_effect=AssertionError('unexpected row read')) as read:
            for project in (partial(confirmed_table_rows_from_yaml, root),
                            partial(confirmed_table_events_from_yaml, session)):
                for yaml_bytes, reason in ((hash_required, 'pii_hash_contract_unconfirmed'),
                                            (malformed, 'source_yaml_invalid'),
                                            (invalid, 'source_configuration_invalid')):
                    with pytest.raises(ValueError, match=f'^{reason}$'):
                        project(yaml_bytes, table='orders')
                with pytest.raises(ValueError, match='^pii_hash_contract_unconfirmed$'):
                    project(raw, table='customers')
            for rules in (drop_id, drop_clock, internal_id):
                with pytest.raises(ValueError, match='^pii_event_dependency_unavailable$'):
                    confirmed_table_events_from_yaml(session, rules, table='orders')
            read.assert_not_called()
        write.assert_not_called()
        checkpoint.assert_not_called()

    reopened = OfflineCDC.reopen_local(root)
    assert reopened.checkpoint == receipt.position == 1
    assert reopened.rows('orders') == [row]
    assert (pointer.read_bytes(), confirmed_bytes()) == before

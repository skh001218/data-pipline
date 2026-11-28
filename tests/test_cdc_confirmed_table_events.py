"""Verify settings-driven event extraction from a non-order confirmed table."""
from datetime import datetime
from typing import Any

import pytest

from generalization.cdc_offline import OfflineCDC


def test_declared_non_order_event_keeps_its_identity_and_refuses_incomplete_rows(tmp_path):
    # Use parsed-shaped §18.5 inputs, not a new YAML or a physical schema.
    table = 'fixture_shipments'
    key_column = 'shipment_ref'
    events_from = {'shipment_dispatched': 'dispatched_at'}
    root = tmp_path / 'shipments'
    # The CDC envelope key differs from the configured field; another table must not be read.
    session = OfflineCDC.start_local(root, snapshot={table: [], 'other_table': [
        {'key': 'other', 'data_origin': 'synthetic'},
    ]}, checkpoint=0)
    first, corrected = '2026-01-01T12:00:00.000001Z', '2026-01-01T12:00:00.000002+00:00'
    row = dict(key='cdc-1', shipment_ref='shipment-a', dispatched_at=first, data_origin='replay')
    control = dict(key='cdc-2', shipment_ref='shipment-b', dispatched_at=None, data_origin='synthetic')

    def change(position, op, after):
        return dict(lsn=position, table=table, key=after['key'], op=op,
                    after=after, data_origin=after['data_origin'])

    def project(current):
        return current.table_events('fixture_source', table, key=key_column, events_from=events_from)

    def expected(events, timestamp, origin):
        assert [(event.event_id, event.action, event.event_ts_utc, event.data_origin) for event in events] == [
            ('fixture_source:fixture_shipments:shipment-a:shipment_dispatched', 'shipment_dispatched',
             datetime.fromisoformat(timestamp), origin),
        ]

    session.capture_local([change(1, 'INSERT', row), change(2, 'INSERT', control)])
    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == 2
    original = project(session)
    expected(original, first, 'replay')
    session.capture_local([change(3, 'UPDATE', dict(row, dispatched_at=corrected, data_origin='simulated_change'))])
    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == 3
    updated = project(session)
    expected(updated, corrected, 'simulated_change')
    assert updated[0].event_id == original[0].event_id
    # A parsed external mapping can carry an unsupported list despite the typed API.
    composite_key: Any = ['shipment_ref', 'key']
    with pytest.raises(ValueError, match='^table_event_declaration_unconfirmed$'):
        session.table_events('fixture_source', table, key=composite_key, events_from=events_from)

    # Mix a valid first row with a bad second row. No fallback to the CDC key or partial return.
    for position, column, reason in ((4, 'dispatched_at', 'table_event_time_missing'),
                                     (5, 'shipment_ref', 'table_event_key_missing')):
        incomplete = dict(control)
        del incomplete[column]
        session.capture_local([change(position, 'UPDATE', incomplete)])
        session = OfflineCDC.reopen_local(root)
        assert session.checkpoint == position
        pointer = (root / 'checkpoint.json').read_bytes()
        with pytest.raises(ValueError, match=f'^{reason}$'):
            project(session)
        assert (root / 'checkpoint.json').read_bytes() == pointer

    # Disallow a declared-key collision and non-UTC values in the same file-backed path.
    for position, row_values, reason in (
        (6, {'shipment_ref': 'shipment-a'}, 'invalid_synthetic_table_event_key'),
        (7, {'dispatched_at': '2026-01-01T12:00:00'}, 'synthetic_table_event_time_must_be_utc'),
    ):
        session.capture_local([change(position, 'UPDATE', dict(control, **row_values))])
        session = OfflineCDC.reopen_local(root)
        with pytest.raises(ValueError, match=f'^{reason}$'):
            project(session)

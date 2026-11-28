"""Verify persisted source/table binding without opening mismatched raw rows."""
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import (
    confirm_incremental_from_yaml, confirmed_incremental_rows_from_yaml,
)
from lake_io.raw_reader import open_raw_container


def test_confirmed_app_events_requires_persisted_yaml_source_and_table(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    fixture = canonical.replace(b'    pii: { user_id: hash }\n', b'', 1)
    different_source = fixture.replace(b'source_id: shop_demo', b'source_id: other_demo', 1)
    different_table = fixture.replace(b'  app_events:', b'  other_events:', 1).replace(b'app_events.', b'other_events.')
    different_mapping = fixture.replace(b'key: event_id', b'key: key', 1).replace(b'time: created_at', b'time: original_us', 1)
    visible = [dict(event_id='fixture-event', created_at=10, data_origin='synthetic')]
    cut = 20

    # The path names deliberately carry no source or table information.
    cases = ((fixture, 'app_events'), (different_source, 'app_events'), (different_table, 'other_events'),
             (None, 'app_events'), (canonical, 'app_events'))
    roots, receipts = [], []
    for index, (raw, table) in enumerate(cases):
        root = tmp_path / str(index)
        capture = SyntheticIncrementalCapture(root, watermark_us=0)
        receipt = (capture.confirm([EventRow('fixture-event', 10)], cut_us=cut, overlap_minutes=15) if raw is None
                   else confirm_incremental_from_yaml(capture, raw, table=table, visible=visible, cut_us=cut))
        roots.append(root)
        receipts.append(receipt)

    def snapshot(root, receipt):
        restored = SyntheticIncrementalCapture.reopen(root)
        with open_raw_container(restored.backend, *receipt) as stream:
            return restored.watermark_us, restored.confirmed_rows(), (root / 'checkpoint.json').read_bytes(), stream.read()

    before = [snapshot(root, receipt) for root, receipt in zip(roots, receipts)]
    assert confirmed_incremental_rows_from_yaml(roots[0], fixture, table='app_events') == (
        dict(key='fixture-event', event_us=10, data_origin='synthetic'),
    )

    # A subsequent validated capture must not retroactively certify legacy rows.
    legacy = SyntheticIncrementalCapture.reopen(roots[3])
    receipts[3] = confirm_incremental_from_yaml(legacy, fixture, table='app_events', visible=(), cut_us=cut + 1)
    before[3] = snapshot(roots[3], receipts[3])
    with patch('generalization.incremental_raw_confirmation.open_raw_container', wraps=open_raw_container) as reader:
        for root, raw, reason in (
            (roots[1], fixture, 'incremental_store_binding_mismatch'),
            (roots[2], fixture, 'incremental_store_binding_mismatch'),
            (roots[3], fixture, 'incremental_store_binding_unconfirmed'),
            (roots[0], different_mapping, 'incremental_store_binding_mismatch'),
            (roots[4], fixture, 'incremental_store_binding_mismatch'),
            (roots[0], canonical, 'pii_hash_contract_unconfirmed'),
        ):
            with pytest.raises(ValueError, match=f'^{reason}$'):
                confirmed_incremental_rows_from_yaml(root, raw, table='app_events')
        reader.assert_not_called()

    # A writer with a different declaration may not mix new rows into a bound prefix.
    capture = SyntheticIncrementalCapture.reopen(roots[0])
    with pytest.raises(ValueError, match='^incremental_store_binding_mismatch$'):
        confirm_incremental_from_yaml(capture, different_source, table='app_events', visible=visible, cut_us=cut + 1)
    assert [snapshot(root, receipt) for root, receipt in zip(roots, receipts)] == before

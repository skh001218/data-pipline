"""Exercise both YAML entry points against the same confirmed local CDC history."""
from dataclasses import asdict, replace
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization import cdc_offline
from generalization import synthetic_source_replay as replay
from generalization.cdc_offline import OfflineCDC
from generalization.paid_event_extraction import TableEvent
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml
from generalization.source_v2.local_capture_status import last_confirmed_capture_position_from_yaml


def test_yaml_cdc_reopen_projects_order_correction_and_deletion(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    root = tmp_path / 'orders'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    # Do not attribute an unbound CDC snapshot to the source named by the request.
    with patch.object(cdc_offline, 'open_raw_container') as reader:
        with pytest.raises(ValueError, match='^cdc_store_binding_unconfirmed$'):
            last_confirmed_capture_position_from_yaml(root, raw, table='orders')
        reader.assert_not_called()
    legacy = replay.build_synthetic_contract_order_replay(T0_us=100, num=2, den=1)
    plan = replay.build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)

    def confirm(current, position, limit, token=None):
        result = capture_replay_batch_from_yaml(current, raw, table='orders', plan=plan,
                                                checkpoint=token, limit=limit)
        assert result is not None
        receipt, checkpoint = result
        reopened = OfflineCDC.reopen_local(root)
        assert receipt.position == checkpoint['seq'] == reopened.checkpoint == position
        assert reopened.confirmed_replay_checkpoint() == checkpoint
        return reopened, checkpoint

    def events():
        projected = confirmed_table_events_from_yaml(root, raw, table='orders')
        by_id = {row.event_id: row for row in projected}
        assert len(by_id) == len(projected)
        return by_id

    def expected(order, day):
        # Independent literal event names, identifiers and UTC times, not read from the sink.
        return {
            identifier: TableEvent(identifier, datetime.fromisoformat(f'2026-01-{day}T00:00:{second}Z'),
                                   action, 'replay')
            for action, second in (('order_created', '01'), ('order_paid', '02'), ('order_cancelled', '04'))
            for identifier in [f'shop_demo:orders:{order}:{action}']
        }

    unaffected = expected('control-order', '02')
    initial = unaffected | expected('target-order', '01')
    corrected_key = 'shop_demo:orders:target-order:order_paid'
    corrected = initial | {corrected_key: replace(initial[corrected_key],
                                                    event_ts_utc=datetime.fromisoformat('2026-01-01T00:00:03Z'))}
    session, token = confirm(session, 2, 2)
    assert token['schedule_sha256'] != replay.replay_after(legacy)[0]['checkpoint']['schedule_sha256']
    assert events() == initial
    control_row = next(row for row in session.rows('orders') if row['key'] == 'cdc-control')
    session, token = confirm(session, 3, 1, token)
    assert events() == corrected

    # A refused checkpoint replacement must not expose the staged DELETE, even after reopening.
    pointer = root / 'checkpoint.json'
    prior = pointer.read_bytes()
    # Query the committed version without a write, before and after failed replacement.
    with patch.object(cdc_offline, '_write_position') as write, patch.object(cdc_offline.LocalBackend, 'ingest_raw') as ingest:
        observed = last_confirmed_capture_position_from_yaml(root, raw, table='orders')
        write.assert_not_called()
        ingest.assert_not_called()
    assert asdict(observed) == dict(source_id='shop_demo', table='orders', capture='cdc',
                                    position=3, position_unit='synthetic_cdc_position')
    with patch.object(cdc_offline, 'open_raw_container') as reader:
        with pytest.raises(ValueError, match='^cdc_store_binding_mismatch$'):
            last_confirmed_capture_position_from_yaml(root, raw, table='customers')
        # An incremental declaration must not fall back to interpreting a CDC store.
        with pytest.raises(OSError, match='^incremental_checkpoint_restore_failed$'):
            last_confirmed_capture_position_from_yaml(root, raw, table='app_events')
        reader.assert_not_called()
    history = session.confirmed_changes('orders', 'cdc-target')
    results = []
    with patch.object(cdc_offline.os, 'replace', side_effect=OSError('test-pointer-refusal')) as replacement:
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$') as failed:
            results.append(capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan, checkpoint=token))
    # A failed commit must return neither the confirmation nor an advanced replay token.
    assert results == [] and replacement.call_count == 1
    assert vars(failed.value) == {'reason': 'cdc_local_checkpoint_storage_failed', 'last_confirmed_position': 3}
    assert pointer.read_bytes() == prior and session.checkpoint == 3 and events() == corrected
    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == 3 and events() == corrected
    assert last_confirmed_capture_position_from_yaml(root, raw, table='orders') == observed
    assert session.confirmed_replay_checkpoint() == token
    assert session.confirmed_changes('orders', 'cdc-target') == history and history
    session, _ = confirm(session, 4, 1)
    assert events() == unaffected
    assert session.rows('orders') == [control_row]

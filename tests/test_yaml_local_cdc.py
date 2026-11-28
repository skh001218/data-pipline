"""Exercise validated CDC declarations before replaying into a local history."""
from dataclasses import asdict
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import LocalCDCNoChangesReport, capture_replay_batch_from_yaml
from generalization.synthetic_source_replay import build_synthetic_contract_order_replay, build_synthetic_order_replay
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_yaml_cdc_binds_plan_key_and_storage_before_replay(tmp_path):
    # Read the existing source contract and use a fixture with explicit order_id data.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1)
    legacy = build_synthetic_order_replay(T0_us=100, num=2, den=1)
    root, wrong_root = tmp_path / 'orders', tmp_path / 'customers'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    wrong = OfflineCDC.start_local(wrong_root, snapshot={'customers': []}, checkpoint=0)

    def evidence(session, path):
        pointer = (path / 'checkpoint.json').read_bytes()
        record = json.loads(pointer)
        with open_raw_container(session._backend, record['name'], record['version']) as stream:
            return session.checkpoint, pointer, stream.read()

    def capture(settings, selected, *, table='orders', selected_plan=plan):
        return capture_replay_batch_from_yaml(selected, settings, table=table, plan=selected_plan, limit=1)

    # Confirm from canonical YAML, then reopen and check that payload and internal keys differ.
    first = capture(raw, session)
    assert first is not None and first[1]['seq'] == 1
    assert first[0].slot_lag_bytes is first[0].retained_wal_bytes is first[0].retained_wal_warning is None
    session = OfflineCDC.reopen_local(root)
    rows = session.rows('orders')
    assert session.checkpoint == 1 and len(rows) == 1
    assert (rows[0]['key'], rows[0]['order_id']) == ('cdc-fixture-order', 'contract-order-1')
    good_before, wrong_before = evidence(session, root), evidence(wrong, wrong_root)

    # All mismatches must fail before replay generation or any raw/checkpoint write.
    wrong_capture = raw.replace(b'    capture: cdc', b'    capture: incremental\n    overlap_minutes: 5', 1)
    wrong_key = raw.replace(b'key: order_id', b'key: key', 1)
    wrong_role = raw.replace(b'role: entity_state', b'role: dimension', 1)
    assert all(value != raw for value in (wrong_capture, wrong_key, wrong_role))
    with patch('generalization.synthetic_replay_cdc.replay_after', side_effect=AssertionError('unexpected replay')) as replay, \
         patch.object(LocalBackend, 'ingest_raw', side_effect=AssertionError('unexpected raw write')) as write, \
         patch('generalization.cdc_offline._write_position', side_effect=AssertionError('unexpected pointer write')) as pointer:
        for settings, storage, table, candidate, reason in (
            (wrong_capture, session, 'orders', plan, 'source_configuration_invalid'),
            (raw, session, 'customers', plan, 'replay_cdc_declaration_mismatch'),
            (wrong_key, session, 'orders', plan, 'replay_cdc_declaration_mismatch'),
            (wrong_role, session, 'orders', plan, 'replay_cdc_declaration_mismatch'),
            (raw, session, 'orders', legacy, 'replay_cdc_declaration_mismatch'),
            (raw, wrong, 'orders', plan, 'replay_cdc_storage_target_mismatch'),
        ):
            with pytest.raises(ValueError, match=f'^{reason}$'):
                capture(settings, storage, table=table, selected_plan=candidate)
        replay.assert_not_called()
        write.assert_not_called()
        pointer.assert_not_called()
    session = OfflineCDC.reopen_local(root)
    assert evidence(session, root) == good_before and session.rows('orders') == rows
    assert evidence(OfflineCDC.reopen_local(wrong_root), wrong_root) == wrong_before
    second = capture(raw, session)
    assert second is not None and second[1]['seq'] == 2
    updated = OfflineCDC.reopen_local(root)
    assert updated.checkpoint == 2 and updated.rows('orders')[0]['order_id'] == 'contract-order-1'
    assert updated.rows('orders')[0]['status'] == 'cancelled'


@pytest.mark.parametrize('lag, retained, threshold, warning', (
    (7, 16, 15, dict(code='retained_wal_threshold_exceeded', retained_wal_bytes=16, threshold_bytes=15)),
    (7, 15, 15, None),
    (0, 0, 0, None),
    (None, None, 15, None),
    (None, 3 * (1 << 30), None, None),
))
def test_yaml_cdc_confirmation_reports_injected_slot_measurements(tmp_path, lag, retained, threshold, warning):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1)
    root = tmp_path / 'orders'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)

    # Invalid observations cannot consume replay or advance the existing confirmation.
    with patch('generalization.source_v2.confirmed_cdc.capture_replay_batch') as capture:
        with pytest.raises(ValueError, match='^invalid_cdc_slot_measurement$'):
            capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan, slot_lag_bytes=-1)
        capture.assert_not_called()
    assert session.checkpoint == 0

    result = capture_replay_batch_from_yaml(
        session, raw, table='orders', plan=plan, limit=1, slot_lag_bytes=lag,
        retained_wal_bytes=retained, retained_wal_threshold_bytes=threshold,
    )
    assert result is not None
    confirmation, token = result
    report = asdict(confirmation)
    assert report['slot_lag_bytes'] == lag and report['retained_wal_bytes'] == retained
    assert report['retained_wal_warning'] == warning
    assert token['seq'] == confirmation.position == 1
    # The YAML report retains the batch counts when adding slot observations.
    assert (confirmation.received_changes, confirmation.applied_changes, confirmation.replay_duplicates) == (1, 1, 0)
    # Telemetry belongs to the report, not the persisted checkpoint or replay contract.
    assert set(json.loads((root / 'checkpoint.json').read_bytes())) == {'name', 'version', 'position', 'binding'}
    with open_raw_container(session._backend, confirmation.name, confirmation.version) as stream:
        assert not {'slot_lag_bytes', 'retained_wal_bytes', 'retained_wal_warning'} & json.load(stream).keys()
    assert OfflineCDC.reopen_local(root).checkpoint == 1

    # Exhaust the real replay, then verify reporting does not create another batch.
    reports: list[LocalCDCNoChangesReport] = []
    finished = capture_replay_batch_from_yaml(
        session, raw, table='orders', plan=plan, report_no_changes=reports.append,
    )
    assert finished is not None and not reports
    final, final_token = finished
    assert final.position > 1 and final.position == final_token['seq']
    pointer = root / 'checkpoint.json'
    saved_pointer = pointer.read_bytes()
    with open_raw_container(session._backend, final.name, final.version) as stream:
        saved_raw = stream.read()
    session = OfflineCDC.reopen_local(root)
    saved_rows = session.rows('orders')
    with (patch.object(LocalBackend, 'ingest_raw') as write,
          patch('generalization.cdc_offline._write_position') as replace_pointer):
        assert capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan) is None
        assert capture_replay_batch_from_yaml(
            session, raw, table='orders', plan=plan, slot_lag_bytes=lag,
            retained_wal_bytes=retained, retained_wal_threshold_bytes=threshold,
            report_no_changes=reports.append,
        ) is None
        write.assert_not_called()
        replace_pointer.assert_not_called()
    assert [asdict(report) for report in reports] == [dict(
        table='orders', position=final.position, slot_lag_bytes=lag,
        retained_wal_bytes=retained, retained_wal_warning=warning,
    )]
    reopened = OfflineCDC.reopen_local(root)
    assert reopened.checkpoint == final.position and reopened.rows('orders') == saved_rows
    assert pointer.read_bytes() == saved_pointer
    with open_raw_container(reopened._backend, final.name, final.version) as stream:
        assert stream.read() == saved_raw

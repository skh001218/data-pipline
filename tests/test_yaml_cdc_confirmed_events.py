"""Exercise both YAML entry points against the same confirmed local CDC history."""
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization import synthetic_source_replay as replay
from generalization.cdc_offline import OfflineCDC
from generalization.paid_event_extraction import TableEvent
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml


def test_yaml_cdc_reopen_projects_order_correction_and_deletion(tmp_path, monkeypatch):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    root = tmp_path / 'orders'
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    plan = replay.build_synthetic_contract_order_replay(T0_us=100, num=2, den=1)
    old_replay = replay.replay_after(plan)
    original_fixture = replay._fixture

    # This test-only source supplies full after-images and a business key distinct from the CDC key.
    target = (('order_id', 'target-order'), ('created_at', '2026-01-01T00:00:01Z'),
              ('paid_at', '2026-01-01T00:00:02Z'), ('cancelled_at', '2026-01-01T00:00:04Z'))
    control = (('order_id', 'control-order'), ('created_at', '2026-01-02T00:00:01Z'),
               ('paid_at', '2026-01-02T00:00:02Z'), ('cancelled_at', '2026-01-02T00:00:04Z'))
    correction = target[:2] + (('paid_at', '2026-01-01T00:00:03Z'),) + target[3:]
    schedule = (
        (0, 'INSERT', 'cdc-target', target, 'replay'),
        (1, 'INSERT', 'cdc-control', control, 'replay'),
        (2, 'UPDATE', 'cdc-target', correction, 'replay'),
        (3, 'DELETE', 'cdc-target', None, 'simulated_change'),
    )

    def fixture(selected):
        # Route just this plan to the test namespace; preserve the real declaration check.
        return ('test-yaml-confirmed-order-events', schedule) if selected is plan else original_fixture(selected)

    def confirm(current, position, limit, token=None):
        result = capture_replay_batch_from_yaml(current, raw, table='orders', plan=plan,
                                                checkpoint=token, limit=limit)
        assert result is not None
        receipt, checkpoint = result
        reopened = OfflineCDC.reopen_local(root)
        assert receipt.position == checkpoint['seq'] == reopened.checkpoint == position
        assert reopened.confirmed_replay_checkpoint() == checkpoint
        return reopened, checkpoint

    def events(current):
        projected = confirmed_table_events_from_yaml(current, raw, table='orders')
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
    with monkeypatch.context() as scoped:
        scoped.setattr(replay, '_CONTRACT_ORDER_ROWS', schedule)
        scoped.setattr(replay, '_fixture', fixture)
        session, token = confirm(session, 2, 2)
        assert token['schedule_sha256'] != old_replay[0]['checkpoint']['schedule_sha256']
        assert events(session) == initial
        control_row = next(row for row in session.rows('orders') if row['key'] == 'cdc-control')
        session, token = confirm(session, 3, 1, token)
        assert events(session) == corrected

        # A refused checkpoint replacement must not expose the staged DELETE, even after reopening.
        pointer = root / 'checkpoint.json'
        prior = pointer.read_bytes()
        with patch('generalization.cdc_offline._write_position', side_effect=OSError('test-pointer-refusal')):
            with pytest.raises(OSError, match='^test-pointer-refusal$'):
                capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan, checkpoint=token)
        assert pointer.read_bytes() == prior and session.checkpoint == 3 and events(session) == corrected
        session = OfflineCDC.reopen_local(root)
        assert session.checkpoint == 3 and events(session) == corrected
        session, _ = confirm(session, 4, 1)
        assert events(session) == unaffected
        assert session.rows('orders') == [control_row]

    # Releasing the test fixture leaves the state-only output and all resume tokens intact.
    assert replay.replay_after(plan) == old_replay
    for index, row in enumerate(old_replay):
        assert replay.replay_after(plan, row['checkpoint']) == old_replay[index + 1:]

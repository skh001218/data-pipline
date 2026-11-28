"""Exercise explicit order replay through confirmed files and the paid projection."""
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import SyntheticReplay, build_synthetic_order_replay, replay_after


def test_order_replay_preserves_paid_time_and_origin_across_cancellation(tmp_path):
    # Use the existing N-05 declaration, not a new payment or cancellation rule.
    spec = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    yaml_block = spec.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    declaration = yaml.safe_load(yaml_block)['tables']['orders']['events_from']
    plan = build_synthetic_order_replay(T0_us=100, num=2, den=1)
    assert [row['due_us'] for row in replay_after(plan)] == [100, 102, 104]
    root = tmp_path / 'orders-replay'
    local = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    paid_time = datetime.fromisoformat('2026-01-01T10:00:00Z')
    event_id = 'synthetic_shop:orders:fixture-order:order_paid'

    def reopen_at(position, origin):
        # Read the projection only through the restored confirmed orders table.
        restored = OfflineCDC.reopen_local(root)
        assert restored.checkpoint == restored.applied_count == position
        assert restored.rows('fixture_state') == []
        events = restored.paid_events('synthetic_shop', declaration)
        assert [(event.event_id, event.event_ts_utc, event.data_origin) for event in events] == [
            (event_id, paid_time, origin),
        ]
        return restored

    assert capture_replay_batch(local, plan, limit=1) is not None
    local = reopen_at(1, 'replay')
    pointer = root / 'checkpoint.json'
    first = pointer.read_bytes()
    with pytest.raises(ValueError, match='^replay_checkpoint_mismatch$'):
        capture_replay_batch(local, SyntheticReplay(T0_us=100, num=2, den=1))
    assert pointer.read_bytes() == first
    local = reopen_at(1, 'replay')

    # The cancellation after-image explicitly retains paid_at: same payment, new row origin.
    assert capture_replay_batch(local, plan, limit=1) is not None
    local = reopen_at(2, 'simulated_change')
    assert local.rows('orders') == [dict(key='fixture-order', status='cancelled',
                                        paid_at='2026-01-01T10:00:00Z', data_origin='simulated_change')]

    # A confirmed row DELETE, unlike that cancellation update, removes the projection.
    assert capture_replay_batch(local, plan) is not None
    local = OfflineCDC.reopen_local(root)
    assert local.checkpoint == local.applied_count == 3
    assert local.rows('orders') == [] and local.paid_events('synthetic_shop', declaration) == ()

"""Verify paid events are derived only from confirmed local CDC rows."""
from copy import deepcopy
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from generalization import cdc_offline
from generalization.paid_event_extraction import project_paid_events
from test_cdc_offline import capture


def test_only_confirmed_order_rows_change_paid_projection(tmp_path, capture, monkeypatch):
    # Bind the existing §18.5 order_paid declaration, not a new fixture rule.
    spec = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    yaml_block = spec.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    declaration = yaml.safe_load(yaml_block)['tables']['orders']['events_from']
    snapshot = [dict(row, paid_at=None) for row in capture['snapshot']['rows']]
    root = tmp_path / 'synthetic-orders'
    local = cdc_offline.OfflineCDC.start_local(
        root, snapshot={'orders': snapshot}, checkpoint=capture['snapshot']['checkpoint'],
    )
    inserted, paid, _, removed, _ = deepcopy(capture['changes'])
    first, corrected_time = '2026-01-01T10:00:00Z', '2026-01-01T10:01:00Z'
    other_time = '2026-01-01T09:59:00Z'
    # Keep the original synthetic payment while the other order enters by replay.
    inserted['data_origin'] = inserted['after']['data_origin'] = 'replay'
    inserted['after']['paid_at'] = other_time
    paid['after']['paid_at'] = first
    corrected = deepcopy(paid)
    corrected['lsn'] = 45
    corrected['data_origin'] = corrected['after']['data_origin'] = 'simulated_change'
    removed['data_origin'] = 'simulated_change'
    corrected['after']['paid_at'] = corrected_time

    def project(session):
        return session.paid_events('synthetic_shop', declaration)

    def values(events):
        return [(event.event_id, event.event_ts_utc, event.action, event.data_origin) for event in events]

    id1, id2 = 'synthetic_shop:orders:o1:order_paid', 'synthetic_shop:orders:o2:order_paid'
    def expected(event_id, timestamp, origin):
        return event_id, datetime.fromisoformat(timestamp), 'order_paid', origin

    assert project(local) == ()
    local.capture_local([inserted, paid])
    assert values(project(local)) == [expected(id1, first, 'synthetic'), expected(id2, other_time, 'replay')]
    local.capture_local([corrected])
    previous = project(local)
    assert values(previous) == [expected(id1, corrected_time, 'simulated_change'), expected(id2, other_time, 'replay')]
    assert local.checkpoint == 45
    pointer = root / 'checkpoint.json'
    previous_pointer = pointer.read_bytes()

    # Unsupported provenance cannot produce an event even with a valid paid_at.
    with pytest.raises(ValueError, match='^synthetic_order_row_required$'):
        project_paid_events('synthetic_shop', declaration, [dict(corrected['after'], data_origin='real')])

    # Refuse only the final replace: the candidate DELETE must never reach projection.
    attempted = []
    def refuse_replace(source, target):
        assert target == pointer and project(local) == previous
        attempted.append(target)
        raise OSError('synthetic checkpoint replace failure')

    with monkeypatch.context() as fault:
        fault.setattr(cdc_offline.os, 'replace', refuse_replace)
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$'):
            local.capture_local([removed])
    assert attempted == [pointer] and pointer.read_bytes() == previous_pointer
    assert (local.checkpoint, project(local)) == (45, previous)
    restored = cdc_offline.OfflineCDC.reopen_local(root)
    assert (restored.checkpoint, project(restored)) == (45, previous)

    # A separately invoked, confirmed DELETE removes only that order's event.
    restored.capture_local([removed])
    reopened = cdc_offline.OfflineCDC.reopen_local(root)
    assert (reopened.checkpoint, values(project(reopened))) == (50, [expected(id2, other_time, 'replay')])

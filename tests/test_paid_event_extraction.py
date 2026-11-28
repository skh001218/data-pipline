"""Reuse the exact #162 CDC fixture; add only explicit synthetic paid_at values."""
from copy import deepcopy
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from generalization.cdc_offline import CDCStorage, OfflineCDC
from generalization.paid_event_extraction import project_paid_events
from test_cdc_offline import capture


ROOT = Path(__file__).resolve().parents[1]


def test_events_from_projects_paid_update_and_delete(capture):
    # Read the approved declaration, not a parallel business definition in the fixture.
    spec = (ROOT / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    config = yaml.safe_load(spec.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0])
    declaration = config['tables']['orders']['events_from']
    snapshot = deepcopy(capture['snapshot']['rows'])
    for row in snapshot:
        row['paid_at'] = None
    checkpoint = capture['snapshot']['checkpoint']
    storage = CDCStorage(snapshot={'orders': snapshot}, checkpoint=checkpoint)
    consumer = OfflineCDC(storage, checkpoint=checkpoint)
    changes = deepcopy(capture['changes'])
    first, moved = '2026-01-01T10:00:00Z', '2026-01-01T10:01:00Z'
    for change in changes:
        if change['after'] is not None:
            change['after']['paid_at'] = first if change['lsn'] == 30 else None
    # The original scenario lacks paid_at and a second pre-delete UPDATE for o1.
    corrected = deepcopy(changes[1])
    corrected['lsn'] = 45
    corrected['after']['paid_at'] = moved
    changes.insert(3, corrected)

    def project():
        return project_paid_events('synthetic_shop', declaration, storage.rows('orders'))

    assert project() == ()
    for change in changes:
        pending = consumer.stage([change])
        consumer.advance(storage.persist(pending))
        if change['lsn'] in (30, 40, 45):
            event, = project()
            assert (event.event_id, event.action, event.data_origin) == (
                'synthetic_shop:orders:o1:order_paid', 'order_paid', 'synthetic')
            assert event.event_ts_utc == datetime.fromisoformat(moved if change['lsn'] == 45 else first)
        else:
            assert project() == ()
    assert storage.applied_count == len(changes)

    # Missing after-image data is not evidence of an unpaid order.
    with pytest.raises(ValueError, match='^paid_event_time_missing$'):
        project_paid_events('synthetic_shop', declaration, capture['snapshot']['rows'])
    with pytest.raises(ValueError, match='^order_paid_declaration_unconfirmed$'):
        project_paid_events('synthetic_shop', {'order_paid': 'payment_other'}, snapshot)

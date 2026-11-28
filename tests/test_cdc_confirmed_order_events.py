"""Exercise the N-05 projection from confirmed and reopened synthetic rows."""
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from generalization import cdc_offline
from generalization.paid_event_extraction import PaidEvent, project_order_events


def test_confirmed_order_events_keep_identity_and_follow_only_confirmed_changes(tmp_path, monkeypatch):
    # Read the exact §18.5 declaration; output expectations below are independent of it.
    spec = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    block = spec.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    declaration = yaml.safe_load(block)['tables']['orders']['events_from']
    root = tmp_path / 'orders'
    local = cdc_offline.OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    source = 'synthetic_shop'
    created, paid, cancelled = (f'2026-01-01T10:00:00.00000{n}Z' for n in (1, 2, 3))
    corrected_time = '2026-01-01T10:00:00.000004+00:00'
    target = dict(key='o1', created_at=created, paid_at=paid, cancelled_at=cancelled,
                  status='new', data_origin='replay')
    control = dict(key='o2', created_at=created, paid_at=None, cancelled_at=None,
                   status='cancelled', data_origin='synthetic')

    def change(lsn, op, key, origin, after):
        return dict(lsn=lsn, table='orders', key=key, op=op, after=after, data_origin=origin)

    def project(session):
        events = session.order_events(source, declaration)
        indexed = {event.event_id: (event.action, event.event_ts_utc, event.data_origin) for event in events}
        assert len(indexed) == len(events)
        return indexed

    def expected(key, action, at, origin):
        return f'{source}:orders:{key}:{action}', (action, datetime.fromisoformat(at), origin)

    assert project(local) == {}
    local.capture_local([change(1, 'INSERT', 'o1', 'replay', target),
                         change(2, 'INSERT', 'o2', 'synthetic', control)])
    local = cdc_offline.OfflineCDC.reopen_local(root)
    assert local.checkpoint == 2
    initial = project(local)
    assert initial == dict([expected('o1', 'order_created', created, 'replay'),
                            expected('o1', 'order_paid', paid, 'replay'),
                            expected('o1', 'order_cancelled', cancelled, 'replay'),
                            expected('o2', 'order_created', created, 'synthetic')])
    assert local.paid_events(source, declaration) == (
        PaidEvent(f'{source}:orders:o1:order_paid', datetime.fromisoformat(paid), data_origin='replay'),
    )

    revised = dict(target, cancelled_at=corrected_time, data_origin='simulated_change')
    local.capture_local([change(3, 'UPDATE', 'o1', 'simulated_change', revised)])
    local = cdc_offline.OfflineCDC.reopen_local(root)
    previous = project(local)
    assert local.checkpoint == 3 and previous.keys() == initial.keys()
    assert previous == dict([expected('o1', 'order_created', created, 'simulated_change'),
                             expected('o1', 'order_paid', paid, 'simulated_change'),
                             expected('o1', 'order_cancelled', corrected_time, 'simulated_change'),
                             expected('o2', 'order_created', created, 'synthetic')])

    # A rejected mapping or incomplete/invalid after-image cannot return a partial projection.
    with pytest.raises(ValueError, match='^order_event_declaration_unconfirmed$'):
        local.order_events(source, dict(declaration, order_cancelled='paid_at'))
    with pytest.raises(ValueError, match='^synthetic_order_row_required$'):
        project_order_events(source, declaration, [target, dict(control, data_origin='real')])
    missing = dict(control)
    del missing['cancelled_at']
    for index, row, error in (
        (0, missing, 'order_event_time_missing'),
        (1, dict(control, cancelled_at='2026-01-01T10:00:00'), 'synthetic_order_event_time_must_be_utc'),
    ):
        invalid_root = tmp_path / f'invalid-{index}'
        invalid = cdc_offline.OfflineCDC.start_local(invalid_root, snapshot={'orders': []}, checkpoint=0)
        invalid.capture_local([change(1, 'INSERT', 'o1', 'replay', target),
                               change(2, 'INSERT', 'o2', 'synthetic', row)])
        invalid = cdc_offline.OfflineCDC.reopen_local(invalid_root)
        with pytest.raises(ValueError, match=f'^{error}$'):
            project(invalid)

    # An unconfirmed DELETE must not change results, even after reopening the file.
    pointer = root / 'checkpoint.json'
    saved_pointer = pointer.read_bytes()
    attempted = []

    def fail_replace(src, dst):
        assert dst == pointer and project(local) == previous
        attempted.append(dst)
        raise OSError('synthetic checkpoint replace failure')

    deletion = change(4, 'DELETE', 'o1', 'simulated_change', None)
    with monkeypatch.context() as fault:
        fault.setattr(cdc_offline.os, 'replace', fail_replace)
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$'):
            local.capture_local([deletion])
    assert attempted == [pointer] and pointer.read_bytes() == saved_pointer
    assert project(local) == previous
    local = cdc_offline.OfflineCDC.reopen_local(root)
    assert local.checkpoint == 3 and project(local) == previous

    local.capture_local([deletion])
    local = cdc_offline.OfflineCDC.reopen_local(root)
    assert local.checkpoint == 4
    assert project(local) == dict([expected('o2', 'order_created', created, 'synthetic')])
    assert local.paid_events(source, declaration) == ()

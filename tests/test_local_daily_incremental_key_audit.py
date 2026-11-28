"""Exercise the daily task boundary with a synthetic supplier and real local recovery."""
from datetime import UTC, date, datetime, timedelta, timezone

import pytest

from generalization.incremental_overlap import KeyComparison
from generalization.incremental_raw_confirmation import LocalDayKeyAudit, SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_incremental_from_yaml
from generalization.source_v2.daily_incremental_key_audit import run_daily_incremental_key_audit


RAW = b"""contract_version: 2
source_id: fixture_daily
connection: {kind: postgres, secret_ref: FIXTURE_UNUSED, read_from: replica_or_cdc}
tables:
  app_events: {role: event_stream, key: event_id, time: created_at, capture: incremental, overlap_minutes: 15}
"""


def test_daily_interval_drives_one_existing_yaml_audit_and_repair(tmp_path):
    start = datetime(1970, 1, 2, tzinfo=UTC)
    end = start + timedelta(days=1)
    day = date(1970, 1, 2)
    midnight = 86_400_000_000
    cut = 2 * midnight + 1
    root = tmp_path / 'capture'
    initial = SyntheticIncrementalCapture(root, watermark_us=0)

    def event(key, time):
        return dict(event_id=key, created_at=time, data_origin='synthetic')

    seen, late = event('seen', midnight + 1), event('late', midnight)
    confirm_incremental_from_yaml(initial, RAW, table='app_events', visible=[
        event('before', midnight - 1), seen, event('after', 2 * midnight),
    ], cut_us=cut)
    capture = SyntheticIncrementalCapture.reopen(root)
    stale = SyntheticIncrementalCapture.reopen(root)
    pointer = root / 'checkpoint.json'
    old = pointer.read_bytes()
    calls = []

    def keys(which):
        assert which == day
        calls.append('keys')
        return inventory

    def notify(alert):
        calls.append('notify')
        assert alert == LocalDayKeyAudit(day, KeyComparison('recovery_required', ('late',)))
        assert pointer.read_bytes() == old

    def reread(which):
        calls.append('reread')
        assert which == day and calls == ['keys', 'notify', 'reread']
        return [seen, late]

    def audit(snapshot=capture, *, left: datetime | None = start,
              right: datetime | None = end, run_after: datetime | None = end):
        return run_daily_incremental_key_audit(
            snapshot, RAW, table='app_events', data_interval_start=left, data_interval_end=right,
            run_after=run_after, source_keys_for_day=keys, notify=notify, reread_day=reread,
        )

    # Invalid/open intervals never reach any supplier or change the checkpoint.
    for left, right, boundary in (
        (None, end, end), (start.replace(tzinfo=None), end, end),
        (start.astimezone(timezone(timedelta(hours=9))), end, end),
        (start + timedelta(seconds=1), end, end), (start, start + timedelta(hours=1), end),
        (start, end, None), (start, end, end - timedelta(microseconds=1)),
    ):
        with pytest.raises(ValueError, match='^daily_incremental_interval_unconfirmed$'):
            audit(left=left, right=right, run_after=boundary)
    assert calls == [] and pointer.read_bytes() == old

    for inventory, status in ((('seen',), 'keys_match'), (None, 'confirmation_required')):
        calls.clear()
        assert audit() == (KeyComparison(status), None)
        assert calls == ['keys'] and pointer.read_bytes() == old

    calls.clear()
    inventory = ('seen', 'late')
    comparison, receipt = audit()
    assert comparison == KeyComparison('keys_match') and receipt is not None
    assert calls == ['keys', 'notify', 'reread']
    saved = pointer.read_bytes()
    restored = SyntheticIncrementalCapture.reopen(root)
    assert restored.watermark_us == cut
    assert [(row.key, row.event_us) for row in restored.confirmed_rows()] == [
        ('after', 2 * midnight), ('before', midnight - 1), ('late', midnight), ('seen', midnight + 1),
    ]

    # A different confirmed version at the same watermark is still stale.
    calls.clear()
    inventory = ('seen',)
    with pytest.raises(ValueError, match='^incremental_recovery_state_changed$'):
        audit(stale)
    assert calls == ['keys'] and pointer.read_bytes() == saved

"""Exercise a single UTC-day key alert, scoped repair and rejection after reread."""
from dataclasses import asdict
from datetime import date
import json

import pytest

from generalization.incremental_overlap import EventRow, KeyComparison
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from lake_io.raw_reader import open_raw_container


def test_daily_key_alert_and_scoped_recovery_preserve_other_days_and_cut(tmp_path):
    root = tmp_path / 'local'
    start = 86_400_000_000
    end = 2 * start
    day = date(1970, 1, 2)
    before = EventRow('before', start - 1, 'preceding day')
    present = EventRow('present', start, 'first instant')
    after = EventRow('after', end, 'next UTC midnight')
    late_a = EventRow('late-a', start + 1, 'late insertion')
    late_b = EventRow('late-b', end - 1, 'last instant')
    cut = end + 1
    local = SyntheticIncrementalCapture(root, watermark_us=0)
    local.confirm((before, present, after), cut_us=cut, overlap_minutes=1)
    pointer = root / 'checkpoint.json'
    initial = pointer.read_bytes()
    inventory = ('present', 'late-a', 'late-b')

    # Alert is a local structured result and changes neither the selected version nor the cut.
    alert = local.audit_local_day(day, inventory)
    assert (alert.day, alert.comparison) == (day, KeyComparison('recovery_required', ('late-a', 'late-b')))
    assert pointer.read_bytes() == initial
    calls = []
    reread_rows = (present, late_a)

    def reread(requested):
        calls.append(requested)
        assert requested == day
        return reread_rows

    decision, rejected = local.recover_local_day(day, inventory, reread_day=reread)
    assert calls == [day] and decision == KeyComparison('recovery_required', ('late-b',))
    assert rejected is None and pointer.read_bytes() == initial
    local = SyntheticIncrementalCapture.reopen(root)
    assert local.watermark_us == cut and local.audit_local_day(day, inventory) == alert

    # An existing key on another day cannot become a duplicate via a scoped repair.
    calls.clear()
    reread_rows = (present, late_a, late_b, EventRow(after.key, start + 2, 'conflict'))
    with pytest.raises(ValueError, match='^conflicting_incremental_key$'):
        local.recover_local_day(day, (*inventory, after.key), reread_day=reread)
    assert calls == [day] and pointer.read_bytes() == initial

    calls.clear()
    reread_rows = (present, late_a, late_b)
    decision, receipt = local.recover_local_day(day, inventory, reread_day=reread)
    assert calls == [day] and decision == KeyComparison('keys_match') and receipt is not None
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.watermark_us == local.watermark_us == cut
    assert reopened.audit_local_day(day, inventory).comparison == KeyComparison('keys_match')
    with open_raw_container(reopened.backend, *receipt) as stored:
        assert json.load(stored) == {
            'prior_watermark_us': cut, 'next_watermark_us': cut,
            'rows': [asdict(row) for row in (after, before, late_a, late_b, present)],
        }

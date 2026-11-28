"""Run a one-shot, date-scoped repair against a fixed synthetic inventory."""
from datetime import date

import pytest

from generalization.incremental_overlap import EventRow, recover_missing_dates
from test_incremental_overlap import _us


def test_late_recovery_rereads_only_confirmed_date_and_rechecks_same_keys():
    affected, unaffected = date(2026, 1, 1), date(2026, 1, 2)
    old = EventRow('existing-affected', _us('2026-01-01T09:00:00'))
    other = EventRow('existing-unaffected', _us('2026-01-02T09:00:00'))
    late_a = EventRow('late-a', _us('2026-01-01T09:54:00'))
    late_b = EventRow('late-b', _us('2026-01-01T09:55:00'))
    saved = _us('2026-01-02T10:00:00')
    prior = (old, other)
    inventory = {old.key: affected, other.key: unaffected, late_a.key: affected, late_b.key: affected}
    calls = []

    def recover(returned, source=inventory):
        calls.clear()

        def reread(day):
            # The unaffected date is observable in the inventory but cannot be read.
            calls.append(day)
            assert day == affected
            return returned

        return recover_missing_dates(prior, source, saved_watermark_us=saved, reread_day=reread)

    partial = recover((old, late_a))
    assert calls == [affected]
    assert partial.comparison.status == 'recovery_required' and partial.comparison.missing == ('late-b',)
    assert partial.candidate_rows is None and partial.saved_watermark_us == saved

    with pytest.raises(ValueError, match='^conflicting_incremental_key$'):
        recover((EventRow(old.key, old.event_us, 'conflict'), late_a, late_b))
    assert calls == [affected]
    with pytest.raises(ValueError, match='^recovery_row_outside_requested_date$'):
        recover((other,))
    assert calls == [affected] and prior == (old, other)

    unexpected = EventRow('unexpected', late_a.event_us)
    mismatch = recover((old, late_a, late_b, unexpected))
    assert calls == [affected]
    assert mismatch.comparison.status == 'recovery_required' and mismatch.comparison.unexpected == ('unexpected',)
    assert mismatch.candidate_rows is None and mismatch.saved_watermark_us == saved

    repaired = recover((old, late_a, late_b))
    assert calls == [affected]
    assert repaired.comparison.status == 'keys_match'
    assert repaired.candidate_rows == (old, other, late_a, late_b)
    assert repaired.saved_watermark_us == saved
    unavailable = recover((), None)
    assert not calls and unavailable.comparison.status == 'confirmation_required'
    assert unavailable.candidate_rows is None and unavailable.saved_watermark_us == saved

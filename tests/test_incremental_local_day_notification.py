"""Verify local notification gates the existing single-day repair path."""
import json
from datetime import date

from generalization.incremental_overlap import EventRow, KeyComparison
from generalization.incremental_raw_confirmation import LocalDayKeyAudit, SyntheticIncrementalCapture
from lake_io.raw_reader import open_raw_container


def test_confirmed_missing_keys_notify_before_reread_and_match_does_neither(tmp_path):
    target, neighbor = date(1970, 1, 2), date(1970, 1, 1)
    midnight = 86_400_000_000
    saved = midnight + 10
    root = tmp_path / 'capture'
    capture = SyntheticIncrementalCapture(root, watermark_us=0)
    before, seen = EventRow('before', midnight - 1, 'previous-day'), EventRow('seen', midnight + 1, 'kept')
    late = EventRow('late', midnight, 'late-at-midnight')
    first = capture.confirm([before, seen], cut_us=saved, overlap_minutes=1)
    capture = SyntheticIncrementalCapture.reopen(root)
    pointer = root / 'checkpoint.json'
    prior_pointer = pointer.read_bytes()
    missing = KeyComparison('recovery_required', ('late',))
    matched = KeyComparison('keys_match')
    calls = []

    def notify(alert):
        assert alert == LocalDayKeyAudit(target, missing)
        assert pointer.read_bytes() == prior_pointer
        calls.append(('notify', alert.day))

    def reread(day):
        assert calls == [('notify', day)] and day == target
        assert pointer.read_bytes() == prior_pointer
        calls.append(('reread', day))
        return [seen, late] if complete else [seen]

    def verified_bytes(session, receipt):
        with open_raw_container(session.backend, *receipt) as stream:
            return stream.read()

    # Neither a matching inventory nor an unavailable inventory proves a missing key.
    for day, keys, expected in ((neighbor, ['before'], matched),
                                (target, None, KeyComparison('confirmation_required'))):
        assert capture.audit_and_recover_local_day(day, keys, notify=notify, reread_day=reread) == (expected, None)
    assert calls == [] and pointer.read_bytes() == prior_pointer

    # A partial reread alerts once but cannot confirm new rows or a different cut.
    prior_raw = verified_bytes(capture, first)
    complete = False
    assert capture.audit_and_recover_local_day(target, iter(['seen', 'late']), notify=notify,
                                               reread_day=reread) == (missing, None)
    assert calls == [('notify', target), ('reread', target)]
    capture = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == saved and pointer.read_bytes() == prior_pointer
    assert verified_bytes(capture, first) == prior_raw

    # A new explicit call can repair; the follow-up match must trigger neither callback.
    calls.clear()
    complete = True
    result, repaired = capture.audit_and_recover_local_day(target, iter(['seen', 'late']), notify=notify,
                                                          reread_day=reread)
    assert result == matched and repaired is not None and repaired != first
    assert calls == [('notify', target), ('reread', target)]
    capture = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == saved
    assert json.loads(pointer.read_bytes()) == {'position': saved, 'version': repaired[1]}
    batch = json.loads(verified_bytes(capture, repaired))
    assert batch['prior_watermark_us'] == batch['next_watermark_us'] == saved
    assert [row['key'] for row in batch['rows']] == ['before', 'late', 'seen']
    assert [row for row in batch['rows'] if row['key'] != 'late'] == json.loads(prior_raw)['rows']
    calls.clear()
    final_pointer = pointer.read_bytes()
    assert capture.audit_and_recover_local_day(target, ['late', 'seen'], notify=notify,
                                               reread_day=reread) == (matched, None)
    assert calls == [] and pointer.read_bytes() == final_pointer

"""Check that scoped late rows survive a local reopen without advancing the cut."""
from dataclasses import asdict
from datetime import date
import json

from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from lake_io.raw_reader import open_raw_container


def test_late_recovery_confirms_only_matching_scope_without_advancing(tmp_path):
    root = tmp_path / 'capture'
    day_us = 86_400_000_000
    affected, unaffected = date(1970, 1, 2), date(1970, 1, 3)
    known = EventRow('known', 2 * day_us, 'keep')
    late = EventRow('late', day_us + 1, 'recovered')
    absent = EventRow('still-missing', day_us + 2, 'not delivered')
    saved = known.event_us + 1
    inventory = {known.key: unaffected, late.key: affected}
    capture = SyntheticIncrementalCapture(root, watermark_us=known.event_us)
    _, before_version = capture.confirm((known,), cut_us=saved, overlap_minutes=1)
    assert late.event_us < saved - 60_000_000  # Beyond normal overlap; only scoped repair can add it.
    calls = []

    def reread(day):
        calls.append(day)
        assert day == affected
        return (late,)

    comparison, receipt = capture.recover_local(inventory, reread_day=reread)
    assert comparison.status == 'keys_match' and receipt is not None and calls == [affected]
    assert receipt[1] != before_version
    restored = SyntheticIncrementalCapture.reopen(root)
    pointer = root / 'checkpoint.json'
    confirmed_pointer = pointer.read_bytes()
    assert json.loads(confirmed_pointer) == {'position': saved, 'version': receipt[1]}
    with open_raw_container(restored.backend, *receipt) as raw:
        assert json.load(raw) == {
            'prior_watermark_us': saved, 'next_watermark_us': saved,
            'rows': [asdict(known), asdict(late)],
        }
    assert capture.watermark_us == restored.watermark_us == saved

    calls.clear()
    incomplete_inventory = inventory | {absent.key: affected}
    comparison, rejected = restored.recover_local(incomplete_inventory, reread_day=reread)
    assert calls == [affected] and comparison.status == 'recovery_required'
    assert comparison.missing == (absent.key,) and rejected is None
    assert pointer.read_bytes() == confirmed_pointer
    reopened = SyntheticIncrementalCapture.reopen(root)
    calls.clear()
    # The live reopened state contains the full inventory, with no reread or rewrite.
    comparison, unchanged = reopened.recover_local(inventory, reread_day=reread)
    assert comparison.status == 'keys_match' and unchanged is None and not calls
    assert reopened.watermark_us == saved and pointer.read_bytes() == confirmed_pointer
    with open_raw_container(reopened.backend, *receipt) as raw:
        assert json.load(raw)['rows'] == [asdict(known), asdict(late)]

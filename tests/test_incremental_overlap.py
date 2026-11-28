"""Use the unchanged #150 oracle and actual #160 replay as independent inputs."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

import pytest

from generalization.incremental_overlap import EventRow, compare_keys, stage_overlap
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after


def _us(value):
    # The preserved scenario uses UTC whole seconds; commit time controls fixture visibility only.
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp()) * 1_000_000


def test_pr150_late_commit_duplicate_and_outside_window():
    fixture = Path(__file__).parent / 'fixtures/p0_capture/incremental.json'
    raw = fixture.read_bytes()
    assert sha256(raw).hexdigest() == 'ec884c1db45721945fc39757cdab8cec61bd65220be66e32a517db085ebaddf5'
    doc = json.loads(raw)
    watermark = _us(doc['initial_checkpoint'])
    prior = ()
    by_key = {row['key']: row for row in doc['rows']}
    for turn in doc['runs']:
        at = _us(turn['at'])
        visible = [row for row in doc['rows'] if _us(row['commit_time']) <= at]
        visible += [by_key[key] for key in turn['extra_delivery_keys']]
        batch = stage_overlap(prior, (EventRow(row['key'], _us(row['event_time'])) for row in visible),
                              watermark_us=watermark, cut_us=at, overlap_minutes=doc['overlap_minutes'])
        assert batch.read_keys == tuple(turn['expected_read'])
        # The pure result is a proposal; this test alone simulates confirmation between batches.
        assert [row.key for row in batch.rows] == [row['key'] for row in turn['expected_rows']]
        prior, watermark = batch.rows, batch.next_watermark_us
    assert compare_keys(prior, None).status == 'confirmation_required'
    keys = [row['key'] for row in doc['rows']]
    decision = compare_keys(prior, keys)
    assert (decision.status, decision.missing) == ('recovery_required', tuple(doc['expected_missing_before_reconciliation']))
    # Explicit reread demonstrates the proposed repair; the comparator never silently inserts anything.
    repair = stage_overlap(prior, [EventRow('04', _us(by_key['04']['event_time']))],
                           watermark_us=watermark, cut_us=watermark, overlap_minutes=26)
    assert [row.key for row in repair.rows] == [row['key'] for row in doc['expected_after_repair']]
    assert compare_keys(repair.rows, keys).status == 'keys_match'
    conflict = doc['conflicting_duplicate']
    with pytest.raises(ValueError, match='^conflicting_incremental_key$'):
        stage_overlap(prior, [EventRow(conflict['key'], _us(conflict['event_time']))],
                      watermark_us=watermark, cut_us=watermark, overlap_minutes=26)


def test_pr160_replay_inserts_repeat_but_cdc_changes_are_refused():
    rows = replay_after(build_synthetic_replay(T0_us=100, num=2, den=1))
    first = stage_overlap((), map(EventRow.from_replay, rows[:2]), watermark_us=100,
                          cut_us=101, overlap_minutes=1)
    repeat = stage_overlap(first.rows, map(EventRow.from_replay, rows[:2]), watermark_us=101,
                           cut_us=102, overlap_minutes=1)
    assert repeat.rows == first.rows and repeat.added_keys == ()
    assert len(repeat.read_keys) == 2
    future = EventRow('future', 150)
    held = stage_overlap(repeat.rows, (future,), watermark_us=102, cut_us=103, overlap_minutes=1)
    assert held.read_keys == () and held.next_watermark_us == 103
    with pytest.raises(ValueError, match='^incremental_requires_replay_insert$'):
        EventRow.from_replay(rows[2])

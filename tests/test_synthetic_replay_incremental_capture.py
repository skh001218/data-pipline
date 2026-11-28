"""Verify overlapping replay INSERT collection uses original event time after reopen."""
import json

import pytest

from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after
from lake_io.raw_reader import open_raw_container


def test_replayed_inserts_use_original_time_across_reopen(tmp_path):
    rows = replay_after(build_synthetic_replay(T0_us=100, num=2, den=1))
    root = tmp_path / 'incremental'
    capture = SyntheticIncrementalCapture(root, watermark_us=0)
    first = capture.confirm_replay_inserts(rows[:1], cut_us=1, overlap_minutes=1)
    restored = SyntheticIncrementalCapture.reopen(root)
    assert restored.watermark_us == 1

    # Independent source oracle: the first two fixture events share original time zero.
    expected = [dict(key=row['key'], event_us=0, value=row['value'], data_origin='replay')
                for row in sorted(rows[:2], key=lambda item: item['key'])]
    assert expected == [
        dict(key='fixture-customer', event_us=0, value='fixture-tier-a', data_origin='replay'),
        dict(key='fixture-order', event_us=0, value='paid', data_origin='replay'),
    ]
    assert [row['op'] for row in rows] == ['INSERT', 'INSERT', 'UPDATE', 'UPDATE', 'INSERT', 'DELETE']
    assert [row['original_us'] for row in rows[:2]] == [0, 0]
    assert [row['due_us'] for row in rows[:2]] == [100, 100]
    with open_raw_container(restored.backend, *first) as raw:
        assert json.load(raw) == dict(prior_watermark_us=0, next_watermark_us=1, rows=expected[1:])

    missing_time = {key: value for key, value in rows[1].items() if key != 'original_us'}
    with pytest.raises(ValueError, match='^invalid_incremental_replay_event_time$'):
        restored.confirm_replay_inserts([missing_time], cut_us=2, overlap_minutes=1)
    assert SyntheticIncrementalCapture.reopen(root).watermark_us == restored.watermark_us == 1

    # The second source view repeats the first key and includes the entire mutation stream.
    final = restored.confirm_replay_inserts(rows, cut_us=2, overlap_minutes=1)
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.watermark_us == 2
    with open_raw_container(reopened.backend, *final) as raw:
        assert json.load(raw) == dict(prior_watermark_us=1, next_watermark_us=2, rows=expected)

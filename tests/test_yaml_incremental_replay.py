"""Compare actual replay rows under two validated YAML overlap windows."""
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.incremental_raw_confirmation import LocalIncrementalRunReport, SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_replay_incremental_from_yaml
from generalization.synthetic_source_replay import build_synthetic_incremental_replay, replay_after
from lake_io.raw_reader import open_raw_container


def test_yaml_replay_reads_original_times_after_reopen(tmp_path):
    # Use the existing YAML grammar and declare the actual replay field names.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    long = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    long = long.replace(b'key: event_id', b'key: key', 1).replace(b'time: created_at', b'time: original_us', 1)
    short = long.replace(b'overlap_minutes: 15', b'overlap_minutes: 5', 1)
    minute = 60_000_000
    start, cut = 30 * minute, 40 * minute
    plan = build_synthetic_incremental_replay(T0_us=80 * minute, num=2, den=1, overlap_fixture=True)
    rows = replay_after(plan)
    assert {row['key']: row['original_us'] for row in rows} == {
        'late': 20 * minute, 'seen': 29 * minute, 'new': 35 * minute,
    }
    assert all(row['due_us'] > cut for row in rows)
    seen = next(row for row in rows if row['key'] == 'seen')
    visible = (*rows, seen)

    def read(capture, receipt):
        with open_raw_container(capture.backend, *receipt) as raw:
            return raw.read()

    starts, results = [], []
    for label, yaml_bytes in (('short', short), ('long', long)):
        root = tmp_path / label
        capture = SyntheticIncrementalCapture(root, watermark_us=start)
        first = capture.confirm_replay_inserts([seen], cut_us=start, overlap_minutes=1)
        capture = SyntheticIncrementalCapture.reopen(root)
        pointer = root / 'checkpoint.json'
        starts.append((pointer.read_bytes(), read(capture, first)))
        # Invalid YAML and a declared wrong clock never invoke the replay collector or iterate rows.
        class NoInput:
            def __iter__(self):
                raise AssertionError('unexpected replay iteration')

        with patch.object(capture, 'confirm_replay_inserts', side_effect=AssertionError('unexpected capture')):
            for invalid, error in ((b'[', 'source_yaml_invalid'),
                                   (long.replace(b'time: original_us', b'time: due_us', 1),
                                    'incremental_replay_declaration_unconfirmed')):
                with pytest.raises(ValueError, match=f'^{error}$'):
                    confirm_replay_incremental_from_yaml(capture, invalid, table='app_events',
                                                         visible=NoInput(), cut_us=cut)
        damaged = {k: v for k, v in rows[0].items() if k != 'original_us'}
        with pytest.raises(ValueError, match='^invalid_incremental_replay_event_time$'):
            confirm_replay_incremental_from_yaml(capture, yaml_bytes, table='app_events',
                                                 visible=[seen, damaged], cut_us=cut)
        reopened = SyntheticIncrementalCapture.reopen(root)
        assert reopened.watermark_us == start
        assert (pointer.read_bytes(), read(reopened, first)) == starts[-1]
        # Replay uses the same overlap counts, with original event time rather than delivery time.
        reports: list[LocalIncrementalRunReport] = []
        receipt = confirm_replay_incremental_from_yaml(
            reopened, yaml_bytes, table='app_events', visible=visible, cut_us=cut, report=reports.append,
        )
        # These endpoints are not the minimum and maximum original times of the replay rows.
        assert reports == [LocalIncrementalRunReport(3, 1, 2, 25 * minute, cut) if label == 'short'
                           else LocalIncrementalRunReport(4, 2, 2, 15 * minute, cut)]
        reopened = SyntheticIncrementalCapture.reopen(root)
        assert reopened.watermark_us == cut
        results.append(json.loads(read(reopened, receipt))['rows'])
    common = [dict(key='new', event_us=35 * minute, value='new', data_origin='replay'),
              dict(key='seen', event_us=29 * minute, value='seen', data_origin='replay')]
    assert starts[0] == starts[1]
    assert results == [common, [dict(key='late', event_us=20 * minute, value='late', data_origin='replay'), *common]]


def test_clocked_scalar_fixture_preserves_incremental_replay_compatibility(tmp_path):
    # The opt-in variant retains #210's replay inputs while leaving the default API unchanged.
    from generalization.synthetic_source_replay import build_synthetic_replay

    legacy_rows = replay_after(build_synthetic_replay(T0_us=100, num=2, den=1))
    rows = replay_after(build_synthetic_incremental_replay(T0_us=100, num=2, den=1))
    assert all('original_us' not in row for row in legacy_rows)
    assert len(rows) == len(legacy_rows)
    assert [r['original_us'] for r in rows] == [0, 0, 4, 6, 8, 10]
    assert rows[0]['checkpoint']['schedule_sha256'] != legacy_rows[0]['checkpoint']['schedule_sha256']
    root = tmp_path / 'compat'
    capture = SyntheticIncrementalCapture(root, watermark_us=0)
    capture.confirm_replay_inserts(rows[:1], cut_us=1, overlap_minutes=1)
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.watermark_us == 1
    receipt = reopened.confirm_replay_inserts(rows, cut_us=2, overlap_minutes=1)
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.watermark_us == 2
    with open_raw_container(reopened.backend, *receipt) as raw:
        assert json.load(raw)['rows'] == [
            dict(key='fixture-customer', event_us=0, value='fixture-tier-a', data_origin='replay'),
            dict(key='fixture-order', event_us=0, value='paid', data_origin='replay'),
        ]

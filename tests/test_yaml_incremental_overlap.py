"""Verify YAML overlap on the existing confirmed incremental file path."""
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_incremental_from_yaml
from lake_io.raw_reader import open_raw_container


def test_yaml_overlap_changes_only_late_rows_and_rejects_before_consumption(tmp_path):
    # Read the real §18.5 declaration; vary only its overlap for the two valid runs.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    short = canonical.replace(b'overlap_minutes: 15', b'overlap_minutes: 5', 1)
    minute = 60_000_000
    initial, cut = 30 * minute, 40 * minute
    repeated = {'event_id': 'seen', 'created_at': 29 * minute, 'due_us': 80 * minute, 'data_origin': 'replay'}
    late = dict(repeated, event_id='late', created_at=20 * minute, due_us=36 * minute)
    new = dict(repeated, event_id='new', created_at=35 * minute)
    visible = (repeated, late, new, new)

    def open_start(root):
        capture = SyntheticIncrementalCapture(root, watermark_us=initial)
        receipt = capture.confirm([EventRow('seen', repeated['created_at'], data_origin='replay')],
                                  cut_us=initial, overlap_minutes=1)
        return SyntheticIncrementalCapture.reopen(root), receipt

    def confirmed_bytes(capture, receipt):
        with open_raw_container(capture.backend, *receipt) as raw:
            return raw.read()

    results, starts = [], []
    for mode, raw in (('short', short), ('long', canonical)):
        root = tmp_path / mode
        capture, start = open_start(root)
        pointer = root / 'checkpoint.json'
        starts.append((pointer.read_bytes(), confirmed_bytes(capture, start)))
        receipt = confirm_incremental_from_yaml(capture, raw, table='app_events', visible=visible, cut_us=cut)
        capture = SyntheticIncrementalCapture.reopen(root)
        assert capture.watermark_us == cut
        batch = json.loads(confirmed_bytes(capture, receipt))
        assert batch['prior_watermark_us'] == initial and batch['next_watermark_us'] == cut
        results.append([(r['key'], r['event_us'], r['data_origin']) for r in batch['rows']])
    expected_common = [('new', 35 * minute, 'replay'), ('seen', 29 * minute, 'replay')]
    assert short != canonical and starts[0] == starts[1]
    assert results == [expected_common, [('late', 20 * minute, 'replay'), *expected_common]]

    # No invalid declaration may even begin reading the input or enter the collector.
    root = tmp_path / 'invalid'
    capture, start = open_start(root)
    before = (root / 'checkpoint.json').read_bytes(), confirmed_bytes(capture, start)
    class NoInput:
        def __iter__(self):
            raise AssertionError('unexpected input iteration')

    invalid = (
        (b'overlap_minutes: 15', b'overlap_minutes: 0'),
        (b'overlap_minutes: 15', b'overlap_minutes: -1'),
        (b'overlap_minutes: 15', b'overlap_minutes: 1.5'),
        (b'overlap_minutes: 15', b'overlap_minutes: true'),
        (b'overlap_minutes: 15', b'overlap_minutes: [15]'),
        (b'overlap_minutes: 15', b'overlap_minutes: 15\n    overlap_minutes: 5'),
        (b'key: event_id', b'key: [event_id, id]'),
        (b'time: created_at', b'# no declared event time'),
        (b'capture: incremental', b'capture: cdc'),
    )
    with patch.object(capture, 'confirm', side_effect=AssertionError('unexpected collection')) as confirm:
        for old, new in invalid:
            bad = canonical.replace(old, new, 1)
            assert bad != canonical
            with pytest.raises(ValueError, match='^(source_(yaml|configuration)_invalid|incremental_declaration_unconfirmed)$'):
                confirm_incremental_from_yaml(capture, bad, table='app_events', visible=NoInput(), cut_us=cut)
        confirm.assert_not_called()
    # Even with valid YAML and a usable due time, a missing event time cannot confirm a batch.
    missing_time = {column: value for column, value in late.items() if column != 'created_at'}
    with pytest.raises(ValueError, match='^invalid_incremental_event$'):
        confirm_incremental_from_yaml(capture, canonical, table='app_events',
                                      visible=[repeated, missing_time], cut_us=cut)
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.watermark_us == initial and capture.watermark_us == initial
    assert ((root / 'checkpoint.json').read_bytes(), confirmed_bytes(reopened, start)) == before == starts[0]

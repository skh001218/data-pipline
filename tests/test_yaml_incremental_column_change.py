"""Verify the shared column guard at both forward YAML incremental entry points."""
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.source_v2.confirmed_cdc import LocalCDCColumnChange, SyntheticCDCColumnCheck
from generalization.source_v2.confirmed_incremental import (
    confirm_incremental_from_yaml,
    confirm_replay_incremental_from_yaml,
)
from generalization.synthetic_source_replay import build_synthetic_incremental_replay, replay_after
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_yaml_incremental_column_guard_preserves_confirmed_data_and_other_table(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    # Add a second synthetic stream declaration for the control store, not for production YAML.
    control = b'  control_events:\n    role: event_stream\n    key: event_id\n    time: created_at\n    capture: incremental\n    overlap_minutes: 15\n'
    canonical = canonical.replace(b'  orders:\n', control + b'  orders:\n', 1)
    replay_yaml = canonical.replace(b'key: event_id', b'key: key', 1).replace(b'time: created_at', b'time: original_us', 1)
    minute = 60_000_000
    first_cut, next_cut = 30 * minute, 40 * minute
    rows = replay_after(build_synthetic_incremental_replay(T0_us=0, num=1, den=1, overlap_fixture=True))
    replay_seen = next(row for row in rows if row['key'] == 'seen')
    plain_seen = dict(event_id='seen', created_at=29 * minute, data_origin='replay')

    class UnreadableRows:
        def __iter__(self):
            raise AssertionError('blocked rows were consumed')

    for name, collect, raw, row, key, clock, value in (
        ('plain', confirm_incremental_from_yaml, canonical, plain_seen, 'event_id', 'created_at', None),
        ('replay', confirm_replay_incremental_from_yaml, replay_yaml, replay_seen, 'key', 'original_us', 'seen'),
    ):
        root = tmp_path / name
        capture = SyntheticIncrementalCapture(root, watermark_us=0)
        columns = {key: 'text', clock: 'bigint', 'status': 'text'}
        added = dict(columns, note='text')
        notices = []

        def record(notice):
            assert capture.watermark_us == 0
            notices.append(notice)

        receipt = collect(capture, raw, table='app_events', visible=[row], cut_us=first_cut,
                          column_check=SyntheticCDCColumnCheck('app_events', columns, added, record))
        assert notices == [LocalCDCColumnChange('app_events', 'columns_added', added=('note',))]
        capture = SyntheticIncrementalCapture.reopen(root)
        pointer = root / 'checkpoint.json'

        def evidence(session):
            with open_raw_container(session.backend, *receipt) as stream:
                return session.watermark_us, pointer.read_bytes(), stream.read()

        saved = evidence(capture)
        assert saved[0] == first_cut and json.loads(saved[2])['rows'] == [
            dict(key='seen', event_us=29 * minute, value=value, data_origin='replay'),
        ]
        expected = (
            ({key: 'text', clock: 'bigint', 'note': 'text'},
             LocalCDCColumnChange('app_events', 'blocked_schema_change', removed=('status',))),
            ({key: 'text', clock: 'bigint', 'note': 'text', 'renamed_status': 'text'},
             LocalCDCColumnChange('app_events', 'blocked_schema_change', added=('renamed_status',), removed=('status',))),
            (added | {clock: 'text'}, LocalCDCColumnChange('app_events', 'blocked_schema_change', type_changed=(clock,))),
            (None, LocalCDCColumnChange('app_events', 'column_metadata_unconfirmed')),
        )
        # The invalid declaration wins over the schema notice; neither path may write or read input.
        with (patch.object(LocalBackend, 'ingest_raw') as write,
              patch('generalization.incremental_raw_confirmation._write_checkpoint') as checkpoint):
            with pytest.raises(ValueError, match='^source_yaml_invalid$'):
                collect(capture, b'[', table='app_events', visible=UnreadableRows(), cut_us=next_cut,
                        column_check=SyntheticCDCColumnCheck('app_events', added, None, notices.append))
            if name == 'replay':
                with pytest.raises(ValueError, match='^incremental_replay_declaration_unconfirmed$'):
                    collect(capture, canonical, table='app_events', visible=UnreadableRows(), cut_us=next_cut,
                            column_check=SyntheticCDCColumnCheck('app_events', added, None, notices.append))
            assert len(notices) == 1
            for current, notice in expected:
                with pytest.raises(ValueError, match=f'^{notice.status}$'):
                    collect(capture, raw, table='app_events', visible=UnreadableRows(), cut_us=next_cut,
                            column_check=SyntheticCDCColumnCheck('app_events', added, current, notices.append))
            write.assert_not_called()
            checkpoint.assert_not_called()
        assert notices[1:] == [notice for _, notice in expected]
        assert evidence(SyntheticIncrementalCapture.reopen(root)) == saved

        control_root = tmp_path / (name + '-control')
        control_capture = SyntheticIncrementalCapture(control_root, watermark_us=0)
        control_columns = {'event_id': 'text', 'created_at': 'bigint'}
        kept = confirm_incremental_from_yaml(
            control_capture, raw, table='control_events', visible=[plain_seen], cut_us=next_cut,
            column_check=SyntheticCDCColumnCheck('control_events', control_columns, control_columns, notices.append),
        )
        control_capture = SyntheticIncrementalCapture.reopen(control_root)
        assert control_capture.watermark_us == next_cut
        with open_raw_container(control_capture.backend, *kept) as stream:
            assert json.load(stream)['rows'] == [dict(key='seen', event_us=29 * minute, value=None, data_origin='replay')]
        assert len(notices) == 1 + len(expected)
        # Both incremental modes pause only the affected stream on a proven change.
        assert [(notice.table, notice.capture_state) for notice in notices] == [
            ('app_events', None),
            ('app_events', 'paused_schema_change'), ('app_events', 'paused_schema_change'),
            ('app_events', 'paused_schema_change'), ('app_events', None),
        ]
        assert evidence(SyntheticIncrementalCapture.reopen(root)) == saved

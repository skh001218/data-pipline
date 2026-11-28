"""Exercise privacy before opening the checkpoint-selected synthetic raw batch."""
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import (
    confirm_incremental_from_yaml,
    confirm_replay_incremental_from_yaml,
    confirmed_incremental_rows_from_yaml,
)
from generalization.synthetic_source_replay import build_synthetic_incremental_replay, replay_after
from lake_io.raw_reader import open_raw_container


def test_app_events_projection_guards_aliases_before_reopen(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    marker = b'    pii: { user_id: hash }\n'
    fixture = canonical.replace(marker, b'', 1)
    assert canonical != fixture
    root = tmp_path / 'plain'
    capture = SyntheticIncrementalCapture(root, watermark_us=0)
    receipt = confirm_incremental_from_yaml(capture, fixture, table='app_events',
        visible=[dict(event_id='fixture-event', created_at=10, data_origin='synthetic')], cut_us=20)
    replay_root = tmp_path / 'replay'
    replay = SyntheticIncrementalCapture(replay_root, watermark_us=0)
    replay_yaml = fixture.replace(b'key: event_id', b'key: key', 1).replace(b'time: created_at', b'time: original_us', 1)
    minute = 60_000_000
    visible = replay_after(build_synthetic_incremental_replay(T0_us=0, num=1, den=1, overlap_fixture=True))
    replay_receipt = confirm_replay_incremental_from_yaml(replay, replay_yaml, table='app_events',
        visible=visible, cut_us=40 * minute)

    def saved(path, current, token):
        # Read the selected raw bytes through the existing verified reader.
        with open_raw_container(current.backend, *token) as stream:
            return current.watermark_us, (path / 'checkpoint.json').read_bytes(), stream.read()

    before = saved(root, capture, receipt), saved(replay_root, replay, replay_receipt)

    def rules(raw, pii):
        return raw.replace(b'    time:', b'    pii: { ' + pii + b' }\n    time:', 1)

    assert confirmed_incremental_rows_from_yaml(root, fixture, table='app_events') == (
        dict(key='fixture-event', event_us=10, data_origin='synthetic'),
    )
    assert confirmed_incremental_rows_from_yaml(root, rules(fixture, b'event_id: drop'), table='app_events') == (
        dict(event_us=10, data_origin='synthetic'),
    )
    assert confirmed_incremental_rows_from_yaml(root, rules(fixture, b'created_at: drop'), table='app_events') == (
        dict(key='fixture-event', data_origin='synthetic'),
    )
    # Replay copies its key into its payload; neither representation may escape after dropping the key.
    assert confirmed_incremental_rows_from_yaml(replay_root, rules(replay_yaml, b'key: drop'), table='app_events') == tuple(
        dict(event_us=offset * minute, data_origin='replay') for offset in (20, 35, 29)
    )
    assert confirmed_incremental_rows_from_yaml(replay_root, rules(replay_yaml, b'value: drop'), table='app_events') == tuple(
        dict(event_us=offset * minute, data_origin='replay') for offset in (20, 35, 29)
    )

    with (patch.object(SyntheticIncrementalCapture, 'reopen', side_effect=AssertionError('unexpected reopen')) as reopen,
          patch('generalization.incremental_raw_confirmation.open_raw_container', side_effect=AssertionError('unexpected raw read')) as read):
        for path, raw, reason in (
            (root, canonical, 'pii_hash_contract_unconfirmed'),
            (replay_root, rules(replay_yaml, b'value: hash'), 'pii_hash_contract_unconfirmed'),
            (root, rules(fixture, b'user_id: drop'), 'incremental_pii_mapping_unconfirmed'),
            (root, fixture.replace(b'time: created_at', b'time: unknown_clock', 1),
             'incremental_pii_mapping_unconfirmed'),
            (root, b'[', 'source_yaml_invalid'),
        ):
            with pytest.raises(ValueError, match=f'^{reason}$'):
                confirmed_incremental_rows_from_yaml(path, raw, table='app_events')
        reopen.assert_not_called()
        read.assert_not_called()

    reopened = SyntheticIncrementalCapture.reopen(root), SyntheticIncrementalCapture.reopen(replay_root)
    assert (saved(root, reopened[0], receipt), saved(replay_root, reopened[1], replay_receipt)) == before
    assert (reopened[0].watermark_us, reopened[1].watermark_us) == (20, 40 * minute)

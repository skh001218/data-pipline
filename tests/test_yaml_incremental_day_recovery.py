"""Verify that YAML validation gates one historical UTC-day repair."""
from datetime import date
import json
from pathlib import Path

import pytest

from generalization.incremental_overlap import KeyComparison
from generalization.incremental_raw_confirmation import LocalDayKeyAudit, SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import (
    audit_and_recover_incremental_day_from_yaml,
    confirm_incremental_from_yaml,
)
from lake_io.raw_reader import open_raw_container


def test_yaml_incremental_recovery_preserves_adjacent_days_and_cut(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    previous, target, following = date(1970, 1, 1), date(1970, 1, 2), date(1970, 1, 3)
    midnight = 86_400_000_000
    cut = 2 * midnight + 1
    root = tmp_path / 'capture'
    capture = SyntheticIncrementalCapture(root, watermark_us=0)

    def event(key, at):
        # Use the literal key and time names from the same YAML declaration for both paths.
        return dict(event_id=key, created_at=at, data_origin='synthetic')

    seen = event('seen', midnight + 1)
    late = event('late', midnight)
    first = confirm_incremental_from_yaml(
        capture, raw, table='app_events',
        visible=[event('before', midnight - 1), seen, event('after', 2 * midnight)], cut_us=cut,
    )
    capture = SyntheticIncrementalCapture.reopen(root)
    pointer = root / 'checkpoint.json'
    saved = pointer.read_bytes()

    def read_confirmed(session, receipt):
        with open_raw_container(session.backend, *receipt) as stream:
            return stream.read()

    prior = read_confirmed(capture, first)
    assert [row['key'] for row in json.loads(prior)['rows']] == ['after', 'before', 'seen']
    assert capture.watermark_us == cut and cut - midnight > 15 * 60_000_000
    calls = []

    def notify(alert):
        assert alert == LocalDayKeyAudit(target, KeyComparison('recovery_required', ('late',)))
        assert pointer.read_bytes() == saved
        calls.append(('notify', alert.day))

    def reread(day):
        assert day == target and calls == [('notify', target)]
        assert pointer.read_bytes() == saved
        calls.append(('reread', day))
        return [seen, late]

    def not_consumed():
        # A bad declaration must fail before even pulling one key from the inventory.
        yield pytest.fail('inventory consumed before YAML validation')

    def recover(config, keys, day=target, table='app_events'):
        return audit_and_recover_incremental_day_from_yaml(
            capture, config, table=table, day=day, source_keys=keys,
            notify=notify, reread_day=reread,
        )

    with pytest.raises(ValueError, match='^source_yaml_invalid$'):
        recover(b'tables: [', not_consumed())
    with pytest.raises(ValueError, match='^incremental_declaration_unconfirmed$'):
        recover(raw, not_consumed(), table='orders')
    assert calls == [] and pointer.read_bytes() == saved
    capture = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == cut and read_confirmed(capture, first) == prior

    assert recover(raw, ('before',), day=previous) == (KeyComparison('keys_match'), None)
    assert recover(raw, ('after',), day=following) == (KeyComparison('keys_match'), None)
    assert calls == []
    comparison, repaired = recover(raw, iter(('seen', 'late')))
    assert comparison == KeyComparison('keys_match') and repaired is not None and repaired != first
    assert calls == [('notify', target), ('reread', target)]

    capture = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == cut
    binding = dict(source_id='shop_demo', table='app_events', key='event_id', time='created_at',
                   pii={'user_id': 'hash'})
    assert json.loads(pointer.read_bytes()) == dict(position=cut, version=repaired[1], binding=binding)
    final = json.loads(read_confirmed(capture, repaired))
    assert final['prior_watermark_us'] == final['next_watermark_us'] == cut
    assert final['binding'] == binding
    assert [row for row in final['rows'] if row['key'] != 'late'] == json.loads(prior)['rows']
    assert [row for row in final['rows'] if row['key'] == 'late'] == [
        dict(key='late', event_us=midnight, value=None, data_origin='synthetic'),
    ]

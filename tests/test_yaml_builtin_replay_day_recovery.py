"""Repair a short YAML overlap miss from the shipped synthetic replay schedule."""
from datetime import date
import json
from pathlib import Path

from generalization.incremental_overlap import KeyComparison
from generalization.incremental_raw_confirmation import LocalDayKeyAudit, SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import (
    audit_and_recover_incremental_day_from_yaml,
    confirm_replay_incremental_from_yaml,
)
from generalization.synthetic_source_replay import build_synthetic_incremental_replay, replay_after
from lake_io.raw_reader import open_raw_container


def test_builtin_replay_yaml_repairs_short_overlap_miss_at_saved_cut(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    # Use the existing replay envelope fields and the same five-minute declaration in both APIs.
    raw = (canonical.replace(b'key: event_id', b'key: key', 1)
           .replace(b'time: created_at', b'time: original_us', 1)
           .replace(b'overlap_minutes: 15', b'overlap_minutes: 5', 1))
    minute = 60_000_000
    first_cut, cut = 30 * minute, 40 * minute
    day = date(1970, 1, 1)
    inventory = ('late', 'new', 'seen')
    original = {'late': 20 * minute, 'new': 35 * minute, 'seen': 29 * minute}
    plan = build_synthetic_incremental_replay(T0_us=80 * minute, num=2, den=1, overlap_fixture=True)
    rows = replay_after(plan)
    by_key = {row['key']: row for row in rows}
    assert len(rows) == len(inventory) and {k: r['original_us'] for k, r in by_key.items()} == original
    assert all(row['due_us'] > cut for row in rows)
    assert original['late'] < first_cut - 5 * minute <= original['seen']
    # Derive full original-row expectations directly from replay, not from either collector.
    expected = [dict(key=row['key'], event_us=row['original_us'], value=row['value'],
                     data_origin=row['data_origin']) for row in (by_key[key] for key in inventory)]
    assert isinstance(expected[0]['value'], str)

    root = tmp_path / 'capture'
    pointer = root / 'checkpoint.json'
    capture = SyntheticIncrementalCapture(root, watermark_us=0)
    # First only seen is visible; the later view includes the old late row and repeats seen.
    confirm_replay_incremental_from_yaml(capture, raw, table='app_events',
                                         visible=[by_key['seen']], cut_us=first_cut)
    capture = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == first_cut
    short_receipt = confirm_replay_incremental_from_yaml(capture, raw, table='app_events', visible=rows, cut_us=cut)
    capture = SyntheticIncrementalCapture.reopen(root)

    def read_confirmed(receipt):
        with open_raw_container(capture.backend, *receipt) as stream:
            return json.load(stream)

    missing = KeyComparison('recovery_required', ('late',))
    assert capture.audit_local_day(day, inventory) == LocalDayKeyAudit(day, missing)
    before = read_confirmed(short_receipt)
    assert before['rows'] == expected[1:]
    assert before['prior_watermark_us'] == first_cut
    assert before['next_watermark_us'] == capture.watermark_us == cut
    saved_pointer = pointer.read_bytes()
    calls = []

    def notify(alert):
        assert alert == LocalDayKeyAudit(day, missing)
        assert pointer.read_bytes() == saved_pointer
        calls.append(('notify', alert.day))

    def reread(requested):
        assert requested == day and calls == [('notify', day)]
        assert pointer.read_bytes() == saved_pointer
        calls.append(('reread', requested))
        # Return the original replay row, not a manually reconstructed recovery row.
        return [by_key['late']]

    comparison, repaired = audit_and_recover_incremental_day_from_yaml(
        capture, raw, table='app_events', day=day, source_keys=iter(inventory),
        notify=notify, reread_day=reread,
    )
    assert comparison == KeyComparison('keys_match') and repaired is not None and repaired != short_receipt
    assert calls == [('notify', day), ('reread', day)]
    capture = SyntheticIncrementalCapture.reopen(root)
    binding = dict(source_id='shop_demo', table='app_events', key='key', time='original_us',
                   pii={'user_id': 'hash'})
    assert json.loads(pointer.read_bytes()) == dict(position=cut, version=repaired[1], binding=binding)
    after = read_confirmed(repaired)
    assert after['prior_watermark_us'] == after['next_watermark_us'] == capture.watermark_us == cut
    assert after['binding'] == binding
    assert after['rows'] == expected
    assert after['rows'][1:] == before['rows']
    assert capture.audit_local_day(day, inventory).comparison == KeyComparison('keys_match')

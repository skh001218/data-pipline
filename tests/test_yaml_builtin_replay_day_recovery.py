"""Repair a short YAML overlap miss from the shipped synthetic replay schedule."""
from contextlib import contextmanager
from datetime import date
import json
from pathlib import Path
from typing import NoReturn
from unittest.mock import patch

import pytest

from generalization import incremental_raw_confirmation as storage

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


@pytest.mark.parametrize('advance_at', ('notify', 'reread', 'readback'))
def test_yaml_day_recovery_does_not_overwrite_another_instances_checkpoint(tmp_path, advance_at):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    raw = (canonical.replace(b'key: event_id', b'key: key', 1)
           .replace(b'time: created_at', b'time: original_us', 1)
           .replace(b'overlap_minutes: 15', b'overlap_minutes: 5', 1))
    minute = 60_000_000
    cut, latest_cut = 40 * minute, 45 * minute
    plan = build_synthetic_incremental_replay(T0_us=80 * minute, num=2, den=1, overlap_fixture=True)
    by_key = {row['key']: row for row in replay_after(plan)}
    root = tmp_path / 'capture'
    initial = SyntheticIncrementalCapture(root, watermark_us=0)
    confirm_replay_incremental_from_yaml(initial, raw, table='app_events',
                                         visible=[by_key['new']], cut_us=cut)
    capture = SyntheticIncrementalCapture.reopen(root)
    external = SyntheticIncrementalCapture.reopen(root)
    latest = dict(by_key['new'], key='latest', value='latest-value', original_us=latest_cut)
    saved_pointer = (root / 'checkpoint.json').read_bytes()
    pointer_after_advance = []
    calls = []

    def advance():
        assert not pointer_after_advance
        confirm_replay_incremental_from_yaml(external, raw, table='app_events', visible=[latest], cut_us=latest_cut)
        pointer_after_advance.append((root / 'checkpoint.json').read_bytes())

    def notify(alert):
        assert alert == LocalDayKeyAudit(date(1970, 1, 1), KeyComparison('recovery_required', ('late',)))
        calls.append('notify')
        if advance_at == 'notify':
            advance()

    def reread(day):
        assert day == date(1970, 1, 1)
        calls.append('reread')
        if advance_at == 'reread':
            advance()
        yield by_key['late']

    @contextmanager
    def readback(backend, name, version):
        with open_raw_container(backend, name, version) as stream:
            yield stream
        # A separate writer advances after the repair candidate is staged and verified.
        if advance_at == 'readback' and backend is capture.backend:
            advance()

    with (patch.object(capture.backend, 'ingest_raw', wraps=capture.backend.ingest_raw) as raw_write,
          patch.object(storage.os, 'replace', wraps=storage.os.replace) as replace,
          patch.object(storage, 'open_raw_container', side_effect=readback)):
        with pytest.raises(ValueError, match='^incremental_recovery_state_changed$'):
            audit_and_recover_incremental_day_from_yaml(
                capture, raw, table='app_events', day=date(1970, 1, 1), source_keys=('new', 'late'),
                notify=notify, reread_day=reread,
            )
        assert raw_write.call_count == (1 if advance_at == 'readback' else 0)
        # The only successful checkpoint replacement belongs to the separate writer.
        assert sum(call.args[1] == root / 'checkpoint.json' for call in replace.call_args_list) == 1
    assert calls == (['notify'] if advance_at == 'notify' else ['notify', 'reread'])
    assert not tuple(root.glob('.checkpoint-*'))
    assert (root / 'checkpoint.json').read_bytes() == pointer_after_advance[0] != saved_pointer
    assert json.loads(pointer_after_advance[0])['binding'] == json.loads(saved_pointer)['binding']
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == cut and reopened.watermark_us == latest_cut
    assert [(r.key, r.event_us, r.value, r.data_origin) for r in reopened.confirmed_rows()] == [
        ('latest', latest_cut, 'latest-value', 'replay'), ('new', 35 * minute, 'new', 'replay'),
    ]


@pytest.mark.parametrize('entry', ('audit', 'recover', 'yaml_audit_and_recover'))
def test_yaml_day_comparison_rejects_stale_read_only_results(tmp_path, entry):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    raw = raw.replace(b'key: event_id', b'key: key', 1).replace(b'time: created_at', b'time: original_us', 1)
    minute = 60_000_000
    day, keys = date(1970, 1, 1), ('new',)
    plan = build_synthetic_incremental_replay(T0_us=80 * minute, num=2, den=1, overlap_fixture=True)
    new = next(row for row in replay_after(plan) if row['key'] == 'new')
    root = tmp_path / 'capture'
    pointer = root / 'checkpoint.json'
    initial = SyntheticIncrementalCapture(root, watermark_us=0)
    confirm_replay_incremental_from_yaml(initial, raw, table='app_events', visible=[new], cut_us=40 * minute)
    stale = SyntheticIncrementalCapture.reopen(root)
    writer = SyntheticIncrementalCapture.reopen(root)
    assert stale.watermark_us == 40 * minute
    assert stale.audit_local_day(day, keys) == LocalDayKeyAudit(day, KeyComparison('keys_match'))

    latest = dict(new, key='latest', value='latest-value', original_us=45 * minute)
    receipt = confirm_replay_incremental_from_yaml(writer, raw, table='app_events', visible=[latest], cut_us=45 * minute)
    saved_pointer = pointer.read_bytes()
    with open_raw_container(writer.backend, *receipt) as stream:
        saved_raw = stream.read()

    # All three read-only returns must fail rather than report a match from the old rows.
    with (patch('generalization.incremental_raw_confirmation.open_raw_container', wraps=open_raw_container) as reader,
          patch.object(stale.backend, 'ingest_raw', wraps=stale.backend.ingest_raw) as raw_write,
          patch.object(storage, '_write_checkpoint', wraps=storage._write_checkpoint) as checkpoint_write):
        def forbidden(_arg: object) -> NoReturn:
            raise AssertionError('stale comparison ran a callback')

        with pytest.raises(ValueError, match='^incremental_recovery_state_changed$'):
            if entry == 'audit':
                stale.audit_local_day(day, keys)
            elif entry == 'recover':
                stale.recover_local_day(day, keys, reread_day=forbidden)
            else:
                audit_and_recover_incremental_day_from_yaml(
                    stale, raw, table='app_events', day=day, source_keys=keys,
                    notify=forbidden, reread_day=forbidden,
                )
        reader.assert_not_called()
        raw_write.assert_not_called()
        checkpoint_write.assert_not_called()
    assert stale.watermark_us == 40 * minute and pointer.read_bytes() == saved_pointer
    restored = SyntheticIncrementalCapture.reopen(root)
    assert restored.watermark_us == 45 * minute
    assert restored.audit_local_day(day, keys) == LocalDayKeyAudit(
        day, KeyComparison('recovery_required', unexpected=('latest',)),
    )
    with open_raw_container(restored.backend, *receipt) as stream:
        assert stream.read() == saved_raw

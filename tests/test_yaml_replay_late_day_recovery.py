"""Verify a targeted UTC-day repair after short-overlap YAML replay capture."""
import json
from datetime import date
from pathlib import Path

from generalization import synthetic_source_replay as replay
from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_replay_incremental_from_yaml
from lake_io.raw_reader import open_raw_container


def test_short_yaml_replay_repairs_only_the_missing_utc_day(tmp_path, monkeypatch):
    # The fixed inventory is independent of both the replay output and the local sink.
    yesterday, target, tomorrow = date(1970, 1, 1), date(1970, 1, 2), date(1970, 1, 3)
    inventory = {yesterday: ('before',), target: ('late', 'seen'), tomorrow: ('after',)}
    minute = 60_000_000
    midnight = 24 * 60 * minute
    prior_cut, cut = midnight + 30 * minute, 2 * midnight + minute
    # Register a test-only scenario with its own namespace; no existing fixture or token changes.
    table = 'fixture_recovery_test'
    schedule = (
        (midnight - 1, 'INSERT', 'before', 'previous-day', 'replay'),
        (midnight, 'INSERT', 'late', 'late-at-midnight', 'replay'),
        (midnight + 29 * minute, 'INSERT', 'seen', 'already-kept', 'replay'),
        (2 * midnight, 'INSERT', 'after', 'next-day-at-midnight', 'replay'),
    )
    monkeypatch.setitem(replay._INCREMENTAL_FIXTURES, table, ('test-yaml-late-utc-day', schedule))
    rows = replay.replay_after(replay.SyntheticReplay(T0_us=3 * midnight, num=2, den=1, table=table))
    assert all(row['due_us'] > cut for row in rows)
    by_key = {row['key']: row for row in rows}
    assert len(by_key) == len(rows) == 4

    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    raw = (raw.replace(b'key: event_id', b'key: key', 1)
           .replace(b'time: created_at', b'time: original_us', 1)
           .replace(b'overlap_minutes: 15', b'overlap_minutes: 5', 1))
    assert b'overlap_minutes: 5' in raw
    root = tmp_path / 'capture'
    pointer = root / 'checkpoint.json'
    capture = SyntheticIncrementalCapture(root, watermark_us=midnight - minute)
    # The late row is only visible in the second source view, already outside the short overlap.
    confirm_replay_incremental_from_yaml(capture, raw, table='app_events',
                                         visible=(by_key['before'], by_key['seen']), cut_us=prior_cut)
    capture = SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == prior_cut
    short_receipt = confirm_replay_incremental_from_yaml(capture, raw, table='app_events', visible=rows, cut_us=cut)
    capture = SyntheticIncrementalCapture.reopen(root)

    def read_confirmed(session, receipt):
        with open_raw_container(session.backend, *receipt) as stream:
            return json.load(stream)

    before = read_confirmed(capture, short_receipt)
    assert [row['key'] for row in before['rows']] == ['after', 'before', 'seen']
    assert before['next_watermark_us'] == capture.watermark_us == cut
    pointer_before = pointer.read_bytes()
    audits = {day: capture.audit_local_day(day, keys) for day, keys in inventory.items()}
    assert {day: (audit.day, audit.comparison.status, audit.comparison.missing, audit.comparison.unexpected)
            for day, audit in audits.items()} == {
                yesterday: (yesterday, 'keys_match', (), ()),
                target: (target, 'recovery_required', ('late',), ()),
                tomorrow: (tomorrow, 'keys_match', (), ()),
            }
    assert pointer.read_bytes() == pointer_before

    calls = []

    def reread_day(day):
        # Supply the independent source inventory for the requested synthetic date only.
        calls.append(day)
        return [EventRow.from_replay(by_key[key]) for key in inventory[day]]

    for day in (yesterday, tomorrow):
        comparison, receipt = capture.recover_local_day(day, inventory[day], reread_day=reread_day)
        assert (comparison.status, comparison.missing, comparison.unexpected, receipt) == ('keys_match', (), (), None)
    assert calls == [] and pointer.read_bytes() == pointer_before
    comparison, repaired = capture.recover_local_day(target, inventory[target], reread_day=reread_day)
    assert (comparison.status, comparison.missing, comparison.unexpected) == ('keys_match', (), ())
    assert repaired is not None and repaired != short_receipt and calls == [target]

    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.watermark_us == cut
    assert json.loads(pointer.read_bytes()) == {'position': cut, 'version': repaired[1]}
    after = read_confirmed(reopened, repaired)
    assert after['prior_watermark_us'] == after['next_watermark_us'] == cut
    assert [row['key'] for row in after['rows']] == ['after', 'before', 'late', 'seen']
    assert [row for row in after['rows'] if row['key'] != 'late'] == before['rows']
    assert next(row for row in after['rows'] if row['key'] == 'late') == {
        'key': 'late', 'event_us': midnight, 'value': 'late-at-midnight', 'data_origin': 'replay',
    }
    for day, keys in inventory.items():
        assert reopened.audit_local_day(day, keys).comparison.status == 'keys_match'

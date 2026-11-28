"""Check YAML order-event replay across a normal interpreter exit without a token handoff."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml


def _project(session, raw):
    # Serialize all projected fields so the parent can compare complete records.
    return sorted([e.event_id, e.event_ts_utc.isoformat(), e.action, e.data_origin]
                  for e in confirmed_table_events_from_yaml(session, raw, table='orders'))


_RUN = """
import hashlib
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, sys.argv[1])
from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_events import confirmed_table_events_from_yaml
from generalization.synthetic_source_replay import build_synthetic_contract_order_replay
from lake_io.raw_reader import open_raw_container

phase = sys.argv[2]
root, yaml_path = map(Path, sys.argv[3:])
raw = yaml_path.read_bytes()
plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)


def state(session):
    # Read the selected immutable history through the verified reader, not a directory scan.
    pointer = (root / 'checkpoint.json').read_bytes()
    record = json.loads(pointer)
    with open_raw_container(session._backend, record['name'], record['version']) as stream:
        payload = stream.read()
    history = json.loads(payload)
    assert record['position'] == session.checkpoint
    events = sorted([e.event_id, e.event_ts_utc.isoformat(), e.action, e.data_origin]
                    for e in confirmed_table_events_from_yaml(session, raw, table='orders'))
    return dict(position=session.checkpoint, applied=session.applied_count, rows=session.rows('orders'),
                events=events, pointer=pointer.hex(), raw_sha256=hashlib.sha256(payload).hexdigest(),
                batches=history['batches'])


if phase == 'confirm':
    session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
    # Confirm the two inserts and correction, then exit normally without exporting a token.
    captured = capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan, limit=3)
    assert captured is not None and captured[0].position == 3
    outcome = dict(corrected=state(OfflineCDC.reopen_local(root)))
else:
    assert phase == 'resume'
    session = OfflineCDC.reopen_local(root)
    before = state(session)
    # No checkpoint argument, token sidecar, or saved sequence is passed into this process.
    captured = capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan)
    assert captured is not None and captured[0].position == 4 and captured[0].replay_duplicates == 0
    session = OfflineCDC.reopen_local(root)
    after = state(session)
    assert capture_replay_batch_from_yaml(session, raw, table='orders', plan=plan) is None
    assert state(session) == state(OfflineCDC.reopen_local(root)) == after
    outcome = dict(before=before, after=after, exhausted=True)

print(json.dumps(dict(pid=os.getpid(), yaml_sha256=hashlib.sha256(raw).hexdigest(), **outcome)))
"""


def test_yaml_order_events_resume_delete_after_normal_process_exit(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    doc = (repo / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    root, yaml_path = tmp_path / 'orders', tmp_path / 'contract.yaml'
    yaml_path.write_bytes(raw)

    def run(phase):
        # Start the fresh isolated interpreter only after the previous one has exited cleanly.
        process = subprocess.run(
            [sys.executable, '-I', '-B', '-c', _RUN, str(repo / 'src'), phase, str(root), str(yaml_path)],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, cwd=tmp_path,
            env={'LANG': 'C.UTF-8'}, timeout=15,
        )
        assert process.returncode == 0, process.stderr
        return json.loads(process.stdout)

    # Use independent complete expectations for the corrected target and unaffected control.
    def expected(day, order, key, paid):
        prefix = f'2026-01-{day}T00:00:'
        row = dict(key=key, order_id=order, created_at=prefix + '01Z', paid_at=prefix + paid + 'Z',
                   cancelled_at=prefix + '04Z', data_origin='replay')
        events = [[f'shop_demo:orders:{order}:{action}', prefix + second + '+00:00', action, 'replay']
                  for action, second in (('order_created', '01'), ('order_paid', paid), ('order_cancelled', '04'))]
        return row, events

    target, target_events = expected('01', 'target-order', 'cdc-target', '03')
    control, control_events = expected('02', 'control-order', 'cdc-control', '02')
    first = run('confirm')
    corrected = first['corrected']
    assert corrected['position'] == corrected['applied'] == 3
    assert corrected['rows'] == [control, target]
    assert corrected['events'] == sorted(control_events + target_events)
    second = run('resume')
    assert len({os.getpid(), first['pid'], second['pid']}) == 3
    assert first['yaml_sha256'] == second['yaml_sha256'] == hashlib.sha256(raw).hexdigest()
    assert second['before'] == corrected and second['exhausted'] is True
    final = second['after']
    assert final['position'] == final['applied'] == 4
    assert final['rows'] == [control] and final['events'] == sorted(control_events)
    assert final['batches'] == corrected['batches'] + [{
        'from_position': 3, 'through_position': 4,
        'changes': [{'lsn': 4, 'op': 'DELETE', 'table': 'orders', 'key': 'cdc-target', 'after': None,
                     'data_origin': 'simulated_change'}],
    }]

    # Independently observe the persisted result after both children have exited.
    reopened = OfflineCDC.reopen_local(root)
    assert reopened.checkpoint == reopened.applied_count == 4
    assert reopened.rows('orders') == [control] and _project(reopened, raw) == sorted(control_events)
    assert (root / 'checkpoint.json').read_bytes().hex() == final['pointer']

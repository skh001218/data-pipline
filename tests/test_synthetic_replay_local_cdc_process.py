"""Exercise tokenless local CDC resumption in a fresh interpreter."""
import json
import os
from pathlib import Path
import subprocess
import sys

from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import open_raw_container


_RESUME = """
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

# The child gets only store paths, not a token, a parent object or stdin.
src, root, legacy_root = map(Path, sys.argv[1:])
sys.path.insert(0, str(src))
from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import open_raw_container

plan = build_synthetic_replay(T0_us=100, num=2, den=1)
wrong_plan = build_synthetic_replay(T0_us=101, num=2, den=1)
checkpoint = root / 'checkpoint.json'
checkpoint_bytes = checkpoint.read_bytes()
record = json.loads(checkpoint_bytes)
backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))


def read_confirmed_raw(backend, record):
    # Verify the original raw version as well as the position file after each refusal.
    with open_raw_container(backend, record['name'], record['version']) as verified:
        return verified.read()


def state(consumer):
    return [consumer.checkpoint, consumer.applied_count, consumer.rows('fixture_state')]


session = OfflineCDC.reopen_local(root)
previous = state(session)
raw_bytes = read_confirmed_raw(backend, record)
# Generate explicit test tokens only for the refusal cases below.
token = replay_after(plan)[previous[0] - 1]['checkpoint']
assert json.loads(raw_bytes)['replay_plan_sha256'] == token['schedule_sha256']
# This token is valid for the alternative plan and matches the stored sequence.
foreign_token = replay_after(wrong_plan)[previous[0] - 1]['checkpoint']
assert foreign_token['seq'] == token['seq']
assert replay_after(wrong_plan, foreign_token)
refusals = []
for planned, offered, expected in (
    (wrong_plan, None, 'replay_checkpoint_mismatch'),
    (wrong_plan, token, 'replay_checkpoint_mismatch'),
    (plan, dict(token, seq=1), 'replay_cdc_position_mismatch'),
    (wrong_plan, foreign_token, 'replay_cdc_plan_mismatch'),
):
    try:
        with patch('generalization.cdc_offline._store_verified_raw',
                   side_effect=AssertionError('mismatched plan attempted a raw write')):
            capture_replay_batch(session, planned, checkpoint=offered)
    except ValueError as exc:
        assert str(exc) == expected
        refusals.append(str(exc))
    else:
        raise AssertionError('mismatched replay was accepted')
    assert checkpoint.read_bytes() == checkpoint_bytes and read_confirmed_raw(backend, record) == raw_bytes
    assert state(session) == state(OfflineCDC.reopen_local(root)) == previous

# A same-position historical store without an attested plan stays unbound.
legacy = OfflineCDC.reopen_local(legacy_root)
legacy_pointer = legacy_root / 'checkpoint.json'
legacy_bytes = legacy_pointer.read_bytes()
legacy_record = json.loads(legacy_bytes)
legacy_backend = LocalBackend(legacy_root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))
legacy_raw = read_confirmed_raw(legacy_backend, legacy_record)
assert 'replay_plan_sha256' not in json.loads(legacy_raw)
# The legacy store has the same values and positions but retains its old origin.
legacy_previous = previous[:2] + [[dict(row, data_origin='synthetic') for row in previous[2]]]
assert state(legacy) == legacy_previous
try:
    with patch('generalization.cdc_offline._store_verified_raw',
               side_effect=AssertionError('unbound plan attempted a raw write')):
        capture_replay_batch(legacy, plan)
except ValueError as exc:
    assert str(exc) == 'replay_cdc_plan_unbound'
    refusals.append(str(exc))
else:
    raise AssertionError('unbound CDC history was retroactively certified')
assert legacy_pointer.read_bytes() == legacy_bytes
assert read_confirmed_raw(legacy_backend, legacy_record) == legacy_raw
assert state(legacy) == state(OfflineCDC.reopen_local(legacy_root)) == legacy_previous

# Resume the UPDATE/UPDATE/INSERT prefix of the suffix, then confirm its DELETE.
insert, next_token = capture_replay_batch(session, plan, limit=3)
before_delete = state(session)
final, end_token = capture_replay_batch(session, plan, checkpoint=next_token)
final_record = json.loads(checkpoint.read_bytes())
final_history = json.loads(read_confirmed_raw(backend, final_record))
assert final_history['replay_plan_sha256'] == token['schedule_sha256']
print(json.dumps(dict(pid=os.getpid(), previous=previous, refusals=refusals,
                      before_delete=before_delete, final=state(session),
                      positions=[previous[0], insert.position, final.position, end_token['seq']])))
"""


def test_replay_resumes_without_token_in_separate_python(tmp_path):
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    events = replay_after(plan)
    assert [row['op'] for row in events[2:]] == ['UPDATE', 'UPDATE', 'INSERT', 'DELETE']
    root = tmp_path / 'cdc'
    session = OfflineCDC.start_local(root, snapshot={'fixture_state': []}, checkpoint=0)
    confirmed_prefix = capture_replay_batch(session, plan, limit=2)
    assert confirmed_prefix is not None
    first, token = confirmed_prefix
    assert first.position == token['seq'] == 2
    # Ordinary CDC writes the pre-binding history format even for these same two rows.
    legacy_root = tmp_path / 'legacy-cdc'
    legacy = OfflineCDC.start_local(legacy_root, snapshot={'fixture_state': []}, checkpoint=0)
    legacy.capture_local([
        dict(lsn=row['seq'], table='fixture_state', key=row['key'], op=row['op'],
             after=dict(key=row['key'], value=row['value'], data_origin='synthetic'),
             data_origin='synthetic')
        for row in events[:2]
    ])

    # Derive expected full state from the producer's operations, not from CDC rows or files.
    def expected_state(through):
        reduced = {}
        for row in events[:through]:
            if row['op'] == 'DELETE':
                del reduced[row['key']]
            else:
                reduced[row['key']] = dict(key=row['key'], value=row['value'], data_origin=row['data_origin'])
        return [events[through - 1]['seq'], through, [reduced[key] for key in sorted(reduced)]]

    src = Path(__file__).resolve().parents[1] / 'src'
    proc = subprocess.run(
        [sys.executable, '-I', '-B', '-c', _RESUME, str(src), str(root), str(legacy_root)],
        stdin=subprocess.DEVNULL, text=True, capture_output=True, cwd=tmp_path,
        env={'LANG': 'C.UTF-8'}, timeout=15,
    )
    assert proc.returncode == 0, proc.stderr
    observed = json.loads(proc.stdout)
    assert observed.pop('pid') != os.getpid()
    assert observed == dict(previous=expected_state(2), before_delete=expected_state(5),
                            final=expected_state(6), positions=[2, 5, 6, 6],
                            refusals=['replay_checkpoint_mismatch', 'replay_checkpoint_mismatch',
                                      'replay_cdc_position_mismatch',
                                      'replay_cdc_plan_mismatch', 'replay_cdc_plan_unbound'])
    reopened = OfflineCDC.reopen_local(root)
    assert [reopened.checkpoint, reopened.applied_count, reopened.rows('fixture_state')] == expected_state(6)
    assert capture_replay_batch(reopened, plan) is None

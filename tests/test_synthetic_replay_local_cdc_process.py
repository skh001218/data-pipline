"""Exercise replay-token file handoff to the existing local CDC in a fresh interpreter."""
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

# Only files supply the token, checkpoint and confirmed rows; no parent objects or stdin.
src, root, token_file = map(Path, sys.argv[1:])
sys.path.insert(0, str(src))
from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import open_raw_container

plan = build_synthetic_replay(T0_us=100, num=2, den=1)
wrong_plan = build_synthetic_replay(T0_us=101, num=2, den=1)
token_bytes = token_file.read_bytes()
token = json.loads(token_bytes)
checkpoint = root / 'checkpoint.json'
checkpoint_bytes = checkpoint.read_bytes()
record = json.loads(checkpoint_bytes)
backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))


def read_confirmed_raw():
    # Verify the original raw version as well as the position file after each refusal.
    with open_raw_container(backend, record['name'], record['version']) as verified:
        return verified.read()


def state(consumer):
    return [consumer.checkpoint, consumer.applied_count, consumer.rows('fixture_state')]


session = OfflineCDC.reopen_local(root)
previous = state(session)
raw_bytes = read_confirmed_raw()
refusals = []
for planned, offered, expected in (
    (wrong_plan, token, 'replay_checkpoint_mismatch'),
    (plan, dict(token, seq=1), 'replay_cdc_position_mismatch'),
):
    try:
        capture_replay_batch(session, planned, checkpoint=offered)
    except ValueError as exc:
        assert str(exc) == expected
        refusals.append(str(exc))
    else:
        raise AssertionError('mismatched replay was accepted')
    assert checkpoint.read_bytes() == checkpoint_bytes and read_confirmed_raw() == raw_bytes
    assert token_file.read_bytes() == token_bytes
    assert state(session) == state(OfflineCDC.reopen_local(root)) == previous

# Resume the UPDATE/UPDATE/INSERT prefix of the suffix, then confirm its DELETE.
insert, next_token = capture_replay_batch(session, plan, checkpoint=token, limit=3)
before_delete = state(session)
final, end_token = capture_replay_batch(session, plan, checkpoint=next_token)
assert token_file.read_bytes() == token_bytes  # The input is a test handoff, not a product token store.
print(json.dumps(dict(pid=os.getpid(), previous=previous, refusals=refusals,
                      before_delete=before_delete, final=state(session),
                      positions=[token['seq'], insert.position, final.position, end_token['seq']])))
"""


def test_file_replay_token_resumes_cdc_in_separate_python(tmp_path):
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    events = replay_after(plan)
    assert [row['op'] for row in events[2:]] == ['UPDATE', 'UPDATE', 'INSERT', 'DELETE']
    root = tmp_path / 'cdc'
    session = OfflineCDC.start_local(root, snapshot={'fixture_state': []}, checkpoint=0)
    confirmed_prefix = capture_replay_batch(session, plan, limit=2)
    assert confirmed_prefix is not None
    first, token = confirmed_prefix
    assert first.position == token['seq'] == 2
    token_file = tmp_path / 'replay-token.json'
    token_file.write_text(json.dumps(token), encoding='utf-8')

    # Derive expected full state from the producer's operations, not from CDC rows or files.
    def expected_state(through):
        reduced = {}
        for row in events[:through]:
            if row['op'] == 'DELETE':
                del reduced[row['key']]
            else:
                reduced[row['key']] = dict(key=row['key'], value=row['value'], data_origin='synthetic')
        return [events[through - 1]['seq'], through, [reduced[key] for key in sorted(reduced)]]

    src = Path(__file__).resolve().parents[1] / 'src'
    proc = subprocess.run(
        [sys.executable, '-I', '-B', '-c', _RESUME, str(src), str(root), str(token_file)],
        stdin=subprocess.DEVNULL, text=True, capture_output=True, cwd=tmp_path,
        env={'LANG': 'C.UTF-8'}, timeout=15,
    )
    assert proc.returncode == 0, proc.stderr
    observed = json.loads(proc.stdout)
    assert observed.pop('pid') != os.getpid()
    assert observed == dict(previous=expected_state(2), before_delete=expected_state(5),
                            final=expected_state(6), positions=[2, 5, 6, 6],
                            refusals=['replay_checkpoint_mismatch', 'replay_cdc_position_mismatch'])
    reopened = OfflineCDC.reopen_local(root)
    assert [reopened.checkpoint, reopened.applied_count, reopened.rows('fixture_state')] == expected_state(6)
    assert json.loads(token_file.read_bytes()) == token

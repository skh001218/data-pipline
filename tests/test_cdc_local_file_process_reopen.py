"""Exercise the existing synthetic CDC local-file boundary in a new interpreter."""
import json
import os
from pathlib import Path
import subprocess
import sys

from lake_io import DatasetPolicy, LocalBackend
from test_cdc_local_file_boundary import _BATCH, _DATASET, _publish, _restore
from test_cdc_offline import capture, full_cdc


_RESUME = """
import json
import os
from pathlib import Path
import sys

# Reuse the #163 test adapters with the pinned source, not a forked parent sink.
src, tests, root = map(Path, sys.argv[1:])
sys.path[:0] = [str(src), str(tests)]
from lake_io import DatasetPolicy, LocalBackend
from test_cdc_local_file_boundary import _BATCH, _DATASET, _publish, _restore

fixture = json.loads((tests / 'fixtures/p0_capture/cdc.json').read_bytes())
backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id=_BATCH))
storage, consumer = _restore(backend, fixture)
restored, applied_before = consumer.checkpoint, storage.applied_count
before_rows = storage.rows('orders')
redelivery_and_new = json.load(sys.stdin)
batch = consumer.stage(redelivery_and_new)
receipt = storage.persist(batch)

# Save confirmed history with only the new suffix so the same restore adapter
# can recover the final state from the original snapshot and verified files.
with backend.reading('resume-prefix', _DATASET, 'changes', verify=True) as (_, files):
    prefix = json.loads(files[0].read_bytes())
new = [change for change in redelivery_and_new if change['lsn'] > restored]
_publish(backend, 'changes', 'resumed-changes', prefix + new)
_publish(backend, 'checkpoint', 'resumed-checkpoint',
         {'position': new[-1]['lsn'], 'changes_version': 'resumed-changes'})
consumer.advance(receipt)
print(json.dumps({'pid': os.getpid(), 'restored': restored, 'before': applied_before,
                  'before_rows': before_rows, 'duplicates': batch.replay_duplicates,
                  'final': consumer.checkpoint, 'applied': storage.applied_count,
                  'rows': storage.rows('orders')}))
"""


def test_cdc_resumes_from_local_files_in_separate_python_process(tmp_path, capture):
    root = tmp_path / 'synthetic-cdc-lake'
    backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id=_BATCH))
    changes = capture['changes']
    _publish(backend, 'changes', 'confirmed-prefix', changes[:2])
    _publish(backend, 'checkpoint', 'confirmed-checkpoint',
             {'position': 30, 'changes_version': 'confirmed-prefix'})

    # Send only the last acknowledged change again, then one UPDATE, DELETE,
    # and INSERT. The previous position and sink state must come from disk.
    visible = changes[1:]
    assert [change['op'] for change in visible[1:]] == ['UPDATE', 'DELETE', 'INSERT']
    tests = Path(__file__).resolve().parent
    proc = subprocess.run(
        [sys.executable, '-I', '-B', '-c', _RESUME, str(tests.parent / 'src'),
         str(tests), str(root)], input=json.dumps(visible), text=True, capture_output=True,
        cwd=tmp_path, env={'LANG': 'C.UTF-8'}, timeout=15, check=True,
    )
    result = json.loads(proc.stdout)
    assert result.pop('pid') != os.getpid()
    # The existing last-change-per-key oracle reads source inputs, not CDC output.
    expected = full_cdc(capture, 60)
    assert result == {'restored': 30, 'before': 2, 'before_rows': full_cdc(capture, 30),
                      'duplicates': 1, 'final': 60, 'applied': 5, 'rows': expected}
    # Independently reopen the child's files to prove the final position was saved.
    saved, resumed = _restore(backend, capture)
    assert (resumed.checkpoint, saved.applied_count, saved.rows('orders')) == (60, 5, expected)

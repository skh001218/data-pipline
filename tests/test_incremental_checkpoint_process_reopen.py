"""Restore a verified raw checkpoint in a distinct interpreter, then collect once."""
import json
import os
from pathlib import Path
import subprocess
import sys

from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from lake_io.raw_reader import open_raw_container


_RESUME = """
import json
import os
from pathlib import Path
import sys

# Isolated Python imports the same pinned source tree, not an installed package.
sys.path.insert(0, sys.argv[1])
from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture

capture = SyntheticIncrementalCapture.reopen(Path(sys.argv[2]))
restored = capture.watermark_us
visible = tuple(EventRow(*row) for row in json.load(sys.stdin))
name, version = capture.confirm(visible, cut_us=180_000_000, overlap_minutes=1)
print(json.dumps({'pid': os.getpid(), 'restored': restored, 'final': capture.watermark_us,
                  'name': name, 'version': version}))
"""


def test_process_reopen_keeps_overlap_once_and_collects_each_new_key(tmp_path):
    root = tmp_path / 'synthetic-incremental'
    capture = SyntheticIncrementalCapture(root, watermark_us=90_000_000)
    # 'retained' is not re-sent: it can reach the final batch only via disk restore.
    retained = ('retained', 50_000_000, 'prior-only')
    duplicate = ('repeated', 110_000_000, 'same-payload')
    _, previous_version = capture.confirm((EventRow(*retained), EventRow(*duplicate)),
                                          cut_us=120_000_000, overlap_minutes=1)
    late, new = ('late', 60_000_000, 'lower-edge'), ('new', 180_000_000, 'upper-edge')
    visible = (duplicate, late, new, ('too-old', 59_999_999, 'excluded'),
               ('too-new', 180_000_001, 'excluded'))
    # The child receives the root and current source rows, not the checkpoint or recovered rows.
    src = Path(__file__).resolve().parents[1] / 'src'
    proc = subprocess.run([sys.executable, '-I', '-B', '-c', _RESUME, str(src), str(root)],
                          input=json.dumps(visible), text=True, capture_output=True,
                          cwd=tmp_path, env={'LANG': 'C.UTF-8'}, timeout=15, check=True)
    receipt = json.loads(proc.stdout)
    assert receipt['pid'] != os.getpid()
    assert (receipt['restored'], receipt['final']) == (120_000_000, 180_000_000)
    assert receipt['version'] != previous_version

    # Read the actual second batch, and compare complete rows with fixture input.
    with open_raw_container(capture.backend, receipt['name'], receipt['version']) as raw:
        assert json.load(raw) == {
            'prior_watermark_us': 120_000_000, 'next_watermark_us': 180_000_000,
            'rows': [{'key': key, 'event_us': moment, 'value': value, 'data_origin': 'synthetic'}
                     for key, moment, value in (late, new, duplicate, retained)],
        }
    assert SyntheticIncrementalCapture.reopen(root).watermark_us == 180_000_000

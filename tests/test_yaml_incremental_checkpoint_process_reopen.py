"""Resume canonical YAML incremental capture after a normal process exit."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from lake_io.raw_reader import open_raw_container


_COLLECT = """
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

# Load the candidate source in an isolated interpreter and reuse the public YAML entry point.
sys.path.insert(0, sys.argv[1])
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_incremental_from_yaml

root, config = map(Path, sys.argv[2:4])
phase = sys.argv[4]
if phase == 'start':
    capture = SyntheticIncrementalCapture(root, watermark_us=0)
else:
    assert phase == 'resume'
    capture = SyntheticIncrementalCapture.reopen(root)
initial = capture.watermark_us
raw = config.read_bytes()
batch = json.load(sys.stdin)
receipt = confirm_incremental_from_yaml(capture, raw, table='app_events',
                                        visible=batch['visible'], cut_us=batch['cut_us'])
print(json.dumps(dict(pid=os.getpid(), yaml_sha256=sha256(raw).hexdigest(),
                      initial=initial, final=capture.watermark_us, receipt=receipt)))
"""


def test_yaml_incremental_reopen_keeps_overlap_once_and_all_new_keys(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    doc = (repo / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    root, config = tmp_path / 'capture', tmp_path / 'contract.yaml'
    config.write_bytes(raw)
    minute = 60_000_000
    first_cut, second_cut = 30 * minute, 40 * minute

    def incoming(key, at):
        return dict(event_id=key, created_at=at, data_origin='replay')

    def child(phase, visible, cut):
        # Supply the current batch only; never pass the first position or receipt to the second child.
        proc = subprocess.run(
            [sys.executable, '-I', '-B', '-c', _COLLECT, str(repo / 'src'), str(root), str(config), phase],
            input=json.dumps(dict(visible=visible, cut_us=cut)), text=True, capture_output=True,
            cwd=tmp_path, env={'LANG': 'C.UTF-8'}, timeout=15,
        )
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)

    binding = dict(source_id='shop_demo', table='app_events', key='event_id', time='created_at',
                   pii={'user_id': 'hash'})

    def confirmed(result, expected_cut):
        # After the writer exits, check the selected version and read its verified raw bytes.
        restored = SyntheticIncrementalCapture.reopen(root)
        name, version = result['receipt']
        assert restored.watermark_us == expected_cut
        assert json.loads((root / 'checkpoint.json').read_bytes()) == dict(position=expected_cut, version=version, binding=binding)
        with open_raw_container(restored.backend, name, version) as stream:
            return json.load(stream)

    def expected(prior, cut, rows):
        # Build expected records independently from named fixture instants, not collector output.
        return dict(prior_watermark_us=prior, next_watermark_us=cut, binding=binding,
                    rows=[dict(key=key, event_us=at, value=None, data_origin='replay') for key, at in rows])

    overlap = incoming('seen', 29 * minute)
    first = child('start', [incoming('prior-only', 10 * minute), overlap], first_cut)
    assert (first['initial'], first['final']) == (0, first_cut)
    assert confirmed(first, first_cut) == expected(0, first_cut, [('prior-only', 10 * minute), ('seen', 29 * minute)])

    # The canonical 15-minute overlap starts at minute 15. The prior-only row is not resent.
    second = child('resume', [overlap, incoming('late', 15 * minute), incoming('new-a', 35 * minute),
                              incoming('new-b', second_cut), incoming('too-old', 15 * minute - 1),
                              incoming('too-new', second_cut + 1)], second_cut)
    assert len({os.getpid(), first['pid'], second['pid']}) == 3
    assert first['yaml_sha256'] == second['yaml_sha256'] == sha256(raw).hexdigest()
    assert (second['initial'], second['final']) == (first_cut, second_cut)
    assert first['receipt'] != second['receipt']
    assert confirmed(second, second_cut) == expected(first_cut, second_cut, [
        ('late', 15 * minute), ('new-a', 35 * minute), ('new-b', second_cut),
        ('prior-only', 10 * minute), ('seen', 29 * minute),
    ])

"""Check offline onset and input non-disclosure through the real elp launcher."""
import json
import os
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def _run(tmp_path, *args):
    # Use the pinned checkout's launcher, without inherited credentials or configuration.
    return subprocess.run(['./scripts/elp', 'onboard', *map(str, args)], cwd=ROOT,
                          capture_output=True, text=True, timeout=10,
                          env={'PATH': str(Path(sys.executable).parent) + os.pathsep + os.defpath,
                               'HOME': str(tmp_path), 'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'})


def test_onboard_distinguishes_config_error_from_unconfirmed_execution(tmp_path):
    doc = (ROOT / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    example = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    config = tmp_path / 'private-path-marker.yaml'

    # The invalid fixture embeds canaries in both a key and a value; neither may be echoed.
    cases = [(example, 3, True, 'execution_prerequisites_unconfirmed'),
             (example + b'\nprivate-key-marker: private-value-marker\n', 2, False, 'invalid_configuration')]
    for raw, code, valid, reason in cases:
        config.write_bytes(raw)
        result = _run(tmp_path, config)
        assert result.returncode == code and result.stderr == ''
        assert json.loads(result.stdout) == {'onboarding_status': 'not_run',
                                             'configuration_valid': valid,
                                             'execution_ready': False, 'reason': reason}


def test_onboard_rejects_nonregular_input_and_hides_bad_operands(tmp_path):
    # A FIFO is never consumed, and parser errors must not echo arbitrary operands.
    fifo = tmp_path / 'private-path-marker'
    os.mkfifo(fifo)
    result = _run(tmp_path, fifo)
    assert result.returncode == 2 and not result.stderr
    assert json.loads(result.stdout) == {'onboarding_status': 'not_run', 'configuration_valid': False,
                                         'execution_ready': False, 'reason': 'config_unreadable'}
    args = _run(tmp_path, fifo, '--private-argument-marker')
    assert (args.returncode, args.stdout, args.stderr) == (2, '', 'elp onboard: invalid_arguments\n')

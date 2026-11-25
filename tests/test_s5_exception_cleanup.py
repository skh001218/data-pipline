"""Offline behavioral regression: synthetic PIDs are doubles, never measured processes.

Load only the candidate with stdlib runpy (never SELF/main). Replace external
provider/preflight/process-identity/Popen boundaries; retain run_parent,
execute_phase, finish_case, stop_owned_broker and wait_owned implementations.
No original packet, workroot, environment, database or native runtime is read.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch


SOURCE = Path(__file__).resolve().parents[1] / 'scripts/run_s5_stream_recovery_001.py'


class SyntheticProcess:
    def __init__(self, pid, events, *, code=0):
        self.pid, self.events, self.code = pid, events, code
        self.returncode = None
        self.stdin = io.BytesIO()
        self.terminations = 0

    def terminate(self):
        self.terminations += 1
        self.events.append(('terminate', self.pid, os.getpid()))

    def wait(self, timeout):
        self.events.append(('wait', self.pid, timeout))
        if hasattr(self, 'on_wait'):
            self.on_wait()
        self.returncode = self.code
        return self.code


class ExceptionCleanupTest(unittest.TestCase):
    def test_parent_failure_cleans_owned_broker_before_hold_and_preserves_primary(self):
        module = runpy.run_path(str(SOURCE), run_name='s5_offline_test_only')
        g = module['run_parent'].__globals__
        events = []
        parent = os.getpid()  # This harness PID, never the original S5 parent.

        def identity(pid):
            return dict(pid=pid, ppid=parent, startticks=12345,
                        cgroup='/synthetic-offline', argv=[b'java', b'kafka.Kafka'])

        # Exercise the real guard before the RED assertion, avoiding vacuous
        # negatives caused merely by the currently absent exception cleanup.
        guard_observations = []
        for refusal in ('gateway_unknown', 'ppid_changed', 'startticks_changed'):
            proc = SyntheticProcess(910001, events)
            saved = identity(proc.pid)
            now = dict(saved)
            if refusal == 'ppid_changed':
                now['ppid'] += 1
            if refusal == 'startticks_changed':
                now['startticks'] += 1
            records = []
            with patch.dict(g, process_identity=lambda pid: now):
                clean = g['stop_owned_broker'](
                    proc, identity=saved, worker_reaped=True,
                    gateway_reaped=refusal != 'gateway_unknown', timeout=30,
                    record=records.append)
            self.assertFalse(clean, refusal)
            self.assertEqual(proc.terminations, 0, refusal)
            self.assertFalse(any(e[:2] == ('wait', proc.pid) for e in events), refusal)
            self.assertEqual(records[-1]['stage'],
                             'broker:preserved' if refusal == 'gateway_unknown' else 'broker:unknown')
            guard_observations.append(refusal)

        # Positive guard control verifies terminate + bounded wait on the
        # unchanged identity under the still-living owning harness parent.
        events.clear()
        control = SyntheticProcess(910002, events)
        with patch.dict(g, process_identity=identity):
            self.assertTrue(g['stop_owned_broker'](
                control, identity=identity(control.pid), worker_reaped=True,
                gateway_reaped=True, timeout=30, record=lambda row: None))
        self.assertEqual(events, [('terminate', control.pid, parent), ('wait', control.pid, 30)])

        with tempfile.TemporaryDirectory(prefix='s5-offline-', dir=SOURCE.parents[1] / 'tests') as directory:
            root = Path(directory)
            events.clear()
            packet = dict(scope=g['SCOPE'], phase_authority=g['PHASE_AUTHORITY'],
                          cases=g['_case_ids']())
            broker = SyntheticProcess(910003, events)
            worker = SyntheticProcess(910004, events, code=2)
            failure = dict(status='HOLD', error_type='CheckpointHoldError',
                           gateway_reaped=True, gateway_exit=0,
                           gateway=dict(g['public_identity'](identity(910005)), ppid=worker.pid),
                           commit_known=False, fault_point=1)

            class Provider:
                def monotonic(self):
                    return 0

                def cli(self, *args):
                    events.append(('synthetic_cli', args[2]))

                def start_broker(self, *args):
                    return broker, identity(broker.pid)

                def launch(self, argv, *, env, cwd, log, pass_fds):
                    # A worker boundary double emits its local failure metadata.
                    result = g['phase_paths'](packet['cases'][0], 'expected_fault')['result']
                    Path(result).write_text(json.dumps(failure), encoding='utf-8')
                    return worker

                def confirm_reaped(self, gateway):
                    if gateway != failure['gateway']:
                        raise AssertionError('unexpected synthetic gateway')
                    events.append(('gateway_confirmed_reaped', gateway['pid']))
                    return True

            boundary = g['NativeBoundary'](packet, 'offline-packet', 'offline-decision', provider=Provider())

            def offline_preflight(self, supplied):
                # run_parent has already checked exact case identifiers. Redirect
                # every filesystem destination before any case is started.
                for case in supplied['cases']:
                    work = str(root / ('case' + str(case['fault_point'])))
                    case.update(work=work, lake=work + '/lake', generation_dir=work + '/checkpoints/g')
                supplied.update(
                    outputs={'result': str(root / 'parent-result.json'),
                             'runtime_log': str(root / 'runtime.jsonl')},
                    cgroup={'path': '/synthetic-offline'}, source_root=str(root),
                    runtime={'java_home': str(root), 'python': 'offline-python'},
                    worker_argv={'1:expected_fault': ['offline-worker']},
                    broker_configs={'1': {'path': supplied['cases'][0]['work'] + '/broker.properties',
                                          'bytes': 'synthetic=true\n',
                                          'sha256': hashlib.sha256(b'synthetic=true\n').hexdigest()}})
                self.authority = dict(packet_sha256='0' * 64, decision_sha256='1' * 64)
                self.runtime = (root / 'runtime.jsonl').open('x', encoding='utf-8')
                recorder = g['jsonl_recorder'](self.runtime)

                def record(row):
                    events.append(('record', dict(row)))
                    recorder(row)

                self.record = record

                def gateway_reap_events():
                    self.record(dict(stage='gateway:spawned', **failure['gateway'], reaped=False))
                    self.record(dict(stage='gateway:after_wait', **failure['gateway'],
                                     exit=0, reaped=True))

                worker.on_wait = gateway_reap_events
                return True

            with patch.object(g['NativeBoundary'], 'preflight', offline_preflight), \
                    patch.dict(g, process_identity=identity), \
                    patch.object(g['subprocess'], 'Popen', side_effect=AssertionError('native Popen forbidden')):
                try:
                    outcome = g['run_parent'](packet, 'offline-packet', 'offline-decision', boundary=boundary)
                    events.append(('run_parent_returned', parent))
                finally:
                    # Local pipe descriptors only; never perform resource cleanup
                    # on behalf of the implementation under test.
                    for owned in boundary.workers.values():
                        for key in ('read_fd', 'write_fd'):
                            try:
                                os.close(owned[key])
                            except OSError:
                                pass
                    if hasattr(boundary, 'runtime') and not boundary.runtime.closed:
                        boundary.runtime.close()

            self.assertEqual(outcome['status'], 'HOLD')
            self.assertEqual(json.loads((root / 'parent-result.json').read_text())['status'], 'HOLD')
            self.assertEqual(worker.returncode, 2, repr(events))
            stages = [e[1]['stage'] for e in events if e[0] == 'record']
            self.assertIn('worker:after_wait', stages)
            problems = []
            if broker.terminations != 1:
                problems.append(f'owned broker graceful terminate count={broker.terminations}, expected 1')
            if ('terminate', broker.pid, parent) not in events:
                problems.append('cleanup missing under original owning harness parent')
            if ('wait', broker.pid, 30) not in events:
                problems.append('owned broker bounded wait missing before parent return')
            if 'broker:exit_checked' not in stages:
                problems.append('broker clean-exit evidence missing before parent HOLD')
            elif stages.index('broker:exit_checked') > stages.index('parent:HOLD'):
                problems.append('broker cleanup occurred after parent HOLD')
            # Root Hold is the original parent primary; child error is separate.
            if outcome['error_type'] != 'Hold':
                problems.append(f'original root Hold replaced by {outcome["error_type"]}')
            print(json.dumps(dict(synthetic_pids=True, measured_processes=False,
                                  guard_refusals_passed=guard_observations,
                                  positive_guard_control=True, outcome=outcome,
                                  broker_terminations=broker.terminations,
                                  events=events, red_findings=problems), ensure_ascii=True))
            self.assertEqual(problems, [], 'original run_parent exception path must clean before its owning parent exits')


if __name__ == '__main__':
    unittest.main()

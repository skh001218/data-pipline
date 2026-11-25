"""Offline boundary contract; run with the pinned Airflow Python -I -B.

The observed value is a COPY of original 013 scheduler-result.json's successful
worker pre_backfill_readonly observation, augmented with current packet/decision
SHA fields. It is a synthetic handoff fixture, never execution authorization or a
fresh PG/service observation. No whole taskrunner orchestration is invoked.
Only verify_cgroup is doubled: no new execution scope exists in this test.
"""
import ast
import copy
import hashlib
import json
import runpy
import sys
import unittest
from pathlib import Path

H = Path('/home/skh/.hermes/profiles/ub370-ube0c')
K = H / 'outputs/stage2-run/kickoff'
ROOT = Path(__file__).resolve().parents[1]
CONTROLLER = ROOT / 'scripts/run_stage3_scheduler_013.py'
PACKET = K / 'S3-stream-scheduler-013-packet.json'
PACKET_SHA = 'ceb5949fc90aa4e561a7fe4cb6f0a75b7d9c462d63053e8c1864726c9ba9077a'
REPRO = K / 'S3-airflow-worker-boundary/parent-Airflow-helper-reproduction.json'
REPORTS = []


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def fixture():
    assert sha(PACKET) == PACKET_SHA
    p = json.loads(PACKET.read_text())
    assert sha(p['controller']) == p['controller_sha256']
    assert sha(p['dag_overlay_path']) == p['dag_overlay_sha256']
    assert str(Path(sys.executable)) == p['airflow_python']
    assert sha(sys.executable) == p['airflow_python_sha256']
    source = Path(p['outputs']['scheduler_result'])
    original = json.loads(source.read_text())
    observed = copy.deepcopy(original['pre_backfill_readonly'])
    assert observed['admission']['PG_memory_settings'] == p['PG_memory_settings']
    # Only candidate source verification metadata changes. Authority files,
    # worker environment, resources, dates, destinations and retry remain 013.
    p['controller'] = str(CONTROLLER)
    p['controller_sha256'] = sha(CONTROLLER)
    p['dag_overlay_path'] = str(ROOT / 'dags/daily_batch.py')
    p['dag_overlay_sha256'] = sha(p['dag_overlay_path'])
    observed['packet_sha256'] = sha(PACKET)
    observed['decision_sha256'] = sha(p['decision_file'])
    return p, observed, {'kind': 'SYNTHETIC_COPY_OF_SUCCESSFUL_WORKER_OBSERVATION',
                         'source': str(source), 'source_sha256': sha(source),
                         'fresh_PG_observation': False, 'execution_authority': False}


def exact_pre_backfill_call():
    tree = ast.parse(CONTROLLER.read_text(), filename=str(CONTROLLER))
    child = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
                 and n.name == 'taskrunner_child')
    calls = [n for n in ast.walk(child) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Name) and n.func.id == 'fresh_admission']
    assert len(calls) == 1, 'expected exactly one real child fresh_admission call'
    call = calls[0]
    backfills = [n for n in ast.walk(child) if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == 'backfill' for t in n.targets)]
    assert len(backfills) == 1 and call.lineno < backfills[0].lineno
    # Require adjacency at the statement level, so an unrelated call cannot pass.
    blocks = [n for n in ast.walk(child) if hasattr(n, 'body') and isinstance(n.body, list)]
    assert any(any(isinstance(stmt, ast.Expr) and stmt.value is call
                       and i + 1 < len(block.body) and block.body[i + 1] is backfills[0]
                       for i, stmt in enumerate(block.body)) for block in blocks)
    return compile(ast.Expression(body=call), str(CONTROLLER), 'eval'), ast.unparse(call)


class OfflineBoundary:
    def __init__(self, ns, p):
        self.ns, self.p = ns, p
        self.active = False
        self.calls, self.errors, self.imports, self.denied = [], [], [], []

    def audit(self, event, args):
        if not self.active:
            return
        if event in ('subprocess.Popen', 'os.system', 'os.posix_spawn', 'os.exec',
                     'socket.connect', 'socket.bind', 'socket.getaddrinfo'):
            self.denied.append(event)
            raise RuntimeError('OFFLINE_EXTERNAL_EFFECT_DENIED')
        if event == 'import':
            name = args[0]
            if name.split('.')[0] in {'psycopg', 'psycopg2', 'duckdb', 'pyarrow', 'dbt'}:
                self.imports.append(name.split('.')[0])
                # Allow the real missing-module failure to occur, as in the
                # pinned parent reproduction. Any installed PG driver execution
                # is denied below, before it can access PG.
        if event == 'exec':
            filename = args[0].co_filename
            if filename.endswith('/tests/conftest.py'):
                raise RuntimeError('OFFLINE_SETTINGS_EXEC_DENIED')
            if any('/' + name + '/' in filename for name in ('psycopg', 'psycopg2')):
                raise RuntimeError('OFFLINE_PG_EXEC_DENIED')
        if event == 'open':
            raw, mode, flags = args
            if (isinstance(mode, str) and any(c in mode for c in 'wax+')) or (
                    isinstance(flags, int) and flags & (1 | 2 | 64 | 512 | 1024)):
                raise RuntimeError('OFFLINE_WRITE_DENIED')
            if isinstance(raw, (str, bytes)):
                raw = raw.decode() if isinstance(raw, bytes) else raw
                path = Path(raw)
                if any(part.startswith('.env') for part in path.parts):
                    frame, permitted = sys._getframe(1), False
                    while frame:
                        if (frame.f_code.co_name == 'template_hash_only'
                                and frame.f_code.co_filename == str(CONTROLLER)
                                and (raw == '.env.example' or
                                     path == Path(self.p['source_archive']) / '.env.example')):
                            permitted = True
                        frame = frame.f_back
                    if not permitted:
                        raise RuntimeError('OFFLINE_SECRET_OPEN_DENIED')
                if path == Path(self.p['lake_root']) or Path(self.p['lake_root']) in path.parents:
                    raise RuntimeError('OFFLINE_LAKE_OPEN_DENIED')

    def trace(self, frame, event, arg):
        if event == 'call' and frame.f_code.co_name in {
                'fresh_admission', 'resource_budget', 'calculate_execution_budget',
                'load_helpers', 'pg_metadata', 'generate_bundle'}:
            self.calls.append(frame.f_code.co_name)
        if event == 'exception' and frame.f_code.co_name == 'generate_bundle':
            kind, error, _ = arg
            module = getattr(error, 'name', None)
            self.errors.append({'boundary': 'generate_bundle', 'error_type': kind.__name__,
                                'module': module if module == 'psycopg' else 'OTHER_OR_UNAVAILABLE'})
        return self.trace

    def invoke(self, code, observed):
        self.active = True
        sys.settrace(self.trace)
        try:
            return eval(code, self.ns, {'p': self.p, 'observed': observed})
        finally:
            sys.settrace(None)
            self.active = False


class AdmissionBoundary(unittest.TestCase):
    def setUp(self):
        self.p, self.observed, self.provenance = fixture()
        self.ns = runpy.run_path(str(CONTROLLER))
        self.code, self.expression = exact_pre_backfill_call()
        self.caps = []
        # Function globals from runpy are the actual function namespace.
        self.globals = self.ns['fresh_admission'].__globals__
        self.globals['verify_cgroup'] = lambda bound: self.caps.append(copy.deepcopy(bound))
        self.guard = OfflineBoundary(self.ns, self.p)
        sys.addaudithook(self.guard.audit)

    def test_successful_worker_admission_reaches_original_budget(self):
        report = {'case': 'successful_worker_admission', 'interpreter': sys.executable,
                  'controller_sha256': sha(CONTROLLER), 'expression': self.expression,
                  'fixture': self.provenance, 'actual_Airflow_interpreter': True,
                  'actual_cgroup_scope_started': False, 'cgroup_check': 'EXTERNAL_DOUBLE',
                  'original_native_exception_recovered': False}
        failure = None
        try:
            budget = self.guard.invoke(self.code, self.observed)
        except self.ns['Hold'] as error:
            failure = error
            report.update(self.ns['hold_record'](error))
        finally:
            report.update(calls=self.guard.calls, observed_fixed_errors=self.guard.errors,
                          engine_import_attempts=self.guard.imports, denied_effects=self.guard.denied,
                          cgroup_caps_observed=self.caps)
            REPORTS.append(report)
        if failure is not None:
            parent = json.loads(REPRO.read_text())
            self.assertEqual(failure.reason_code, parent['outer_reason_code'])
            self.assertEqual(failure.stage, 'generate_bundle')
            self.assertIn({'boundary': 'generate_bundle', 'error_type': 'ModuleNotFoundError',
                           'module': 'psycopg'}, self.guard.errors)
            self.fail('RED: UNEXPECTED_GENERATE_BUNDLE; offline ModuleNotFoundError module=psycopg')
        self.assertIn('fresh_admission', self.guard.calls)
        self.assertIn('calculate_execution_budget', self.guard.calls)
        self.assertFalse(set(self.guard.calls) & {'load_helpers', 'pg_metadata', 'generate_bundle'})
        self.assertEqual(self.guard.imports, [])
        self.assertEqual(self.guard.denied, [])
        self.assertEqual(self.caps, [self.p['enforcement']])
        self.assertGreaterEqual(budget['cap_bytes'], self.p['enforcement']['cap_bytes'])
        self.assertEqual(budget['swap_max_bytes'], 0)
        self.assertIs(budget['oom_group'], True)
        report['status'] = 'PASS'

    def assert_validator_hold_reaches_decode(self, observed):
        with self.assertRaises(self.ns['Hold']) as caught:
            self.guard.invoke(self.code, observed)
        error = caught.exception
        self.assertNotEqual(error.reason_code, 'UNEXPECTED_GENERATE_BUNDLE')
        self.assertNotEqual(error.reason_code, 'READONLY_PROTOCOL_INVALID')
        self.assertFalse(error.reason_code.startswith('UNEXPECTED_'))
        self.assertRegex(error.reason_code, r'^[A-Z][A-Z0-9_]+$')
        record = self.ns['hold_record'](error)
        # The validator's exact fixed HOLD must survive decoding, not become a
        # generic protocol error or leak exception/SQL/secret text.
        self.assertEqual(self.ns['decode_readonly'](1, json.dumps(record)), record)
        self.assertEqual(set(record), {'status', 'reason_code', 'stage', 'retry'})
        self.assertIs(record['retry'], False)
        self.assertEqual(self.caps, [])
        self.assertFalse(set(self.guard.calls) & {'load_helpers', 'pg_metadata', 'generate_bundle'})
        self.assertEqual(self.guard.imports, [])
        self.assertEqual(self.guard.denied, [])

    def test_child_packet_sha_mismatch_is_fixed_hold(self):
        observed = copy.deepcopy(self.observed)
        observed['packet_sha256'] = '0' * 64
        self.assert_validator_hold_reaches_decode(observed)

    def test_tampered_admission_pg_memory_is_fixed_hold(self):
        observed = copy.deepcopy(self.observed)
        observed['admission']['PG_memory_settings'][0][1] = '65537'
        self.assert_validator_hold_reaches_decode(observed)


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.loadTestsFromName(
        sys.argv[1], AdmissionBoundary) if len(sys.argv) == 2 else unittest.defaultTestLoader.loadTestsFromTestCase(AdmissionBoundary)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    for report in REPORTS:
        print('BOUNDARY_REPORT=' + json.dumps(report, sort_keys=True), flush=True)
    sys.exit(0 if result.wasSuccessful() else 1)

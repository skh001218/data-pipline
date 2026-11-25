"""실제 worker except AST만 실행하는 합성 오프라인 계약 시험. Native 증거가 아니다."""
import ast
import copy
import hashlib
import json
from pathlib import Path
import types
import unittest

RUNNER = Path(__file__).resolve().parents[1] / 'scripts/run_s5_stream_recovery_001.py'
SYNTHETIC_SHA = 'a' * 64
SYNTHETIC_NS = 123456789
SECRET = 'SYNTHETIC_SECRET_SENTINEL'
OBSERVATIONS = {}


def isolated_code():
    # 권한 검사나 실제 worker를 호출하지 않고 원본 except 본문 전체를 보존한다.
    tree = ast.parse(RUNNER.read_text(encoding='utf-8'))
    worker = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'worker_entry')
    handlers = [h for n in ast.walk(worker) if isinstance(n, ast.Try) for h in n.handlers
                if isinstance(h.type, ast.Name) and h.type.id == 'BaseException' and h.name == 'exc']
    assert len(handlers) == 1
    wrapper = ast.parse('def offline(primary):\n    try:\n        raise primary\n    except BaseException as exc:\n        pass\n')
    wrapper.body[0].body[0].handlers[0].body = copy.deepcopy(handlers[0].body)
    ast.fix_missing_locations(wrapper)
    # 진단 함수가 생기면 필요한 순수 보조 정의만 선택한다. runner import는 하지 않는다.
    definitions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    selected = set()
    pending = ['checkpoint_failure_diagnostic']
    while pending:
        name = pending.pop()
        if name in selected or name not in definitions:
            continue
        selected.add(name)
        pending.extend(n.id for n in ast.walk(definitions[name]) if isinstance(n, ast.Name))
    nodes = [copy.deepcopy(n) for n in tree.body
             if isinstance(n, ast.FunctionDef) and n.name in selected]
    # 고정 허용목록 등 리터럴 상수만 가져온다. 경로·환경·실제 sha 읽기는 제외한다.
    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            try:
                ast.literal_eval(node.value)
            except (ValueError, TypeError):
                continue
            nodes.insert(0, copy.deepcopy(node))
    namespace = {'re': __import__('re'), 'time': types.SimpleNamespace(monotonic_ns=lambda: SYNTHETIC_NS),
                 'sha256': lambda unused: SYNTHETIC_SHA, 'runner_sha256': SYNTHETIC_SHA,
                 'observed_at_monotonic_ns': SYNTHETIC_NS}
    exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])), '<synthetic-diagnostic-definitions>', 'exec'), namespace)
    namespace['SELF'] = '<synthetic-runner-source>'
    namespace['packet'] = {'pins': {namespace['SELF']: SYNTHETIC_SHA}}
    exec(compile(wrapper, '<offline-real-worker-except>', 'exec'), namespace)
    return namespace


def checkpoint_exception():
    # 함수명은 runner가 참조하는 기존 공개 API다. 본문·경로·시각은 모두 합성값이다.
    namespace = {'__name__': 'ingest.stream_checkpoint_io'}
    fixture = '''class CheckpointHoldError(RuntimeError):
    pass

def _hold(ok):
    if not ok:
        raise CheckpointHoldError("SYNTHETIC_SECRET_SENTINEL body")

def observe_checkpoint_files():
    secret_local = "SYNTHETIC_SECRET_SENTINEL locals"
    try:
        raise PermissionError("SYNTHETIC_SECRET_SENTINEL io")
    except PermissionError:
        _hold(False)
'''
    exec(compile(fixture, '/synthetic/SYNTHETIC_SECRET_SENTINEL/checkpoint.py', 'exec'), namespace)
    caller = {'__name__': 'run_s5_stream_recovery_001', 'observe': namespace['observe_checkpoint_files']}
    exec(compile('def physical_checkpoint():\n    observe()\n', '<synthetic-runner>', 'exec'), caller)
    try:
        caller['physical_checkpoint']()
    except namespace['CheckpointHoldError'] as primary:
        return primary
    raise AssertionError('합성 predicate가 거부하지 않음')


def exercise(namespace, primary, *, gateway_unknown, fail_diagnostic_record=False):
    records, writes, failures = [], [], []

    def record(value):
        # 진단 기록에만 실패를 주입한다. 기존 HOLD 기록 자체는 보존한다.
        if fail_diagnostic_record and ('diagnostic' in value or 'checkpoint' in value.get('stage', '').lower()
                                       or any(isinstance(v, dict) and v.get('reason_code') == 'CHECKPOINT_FAILURE_OBSERVED'
                                              for v in value.values())):
            failures.append('synthetic diagnostic record failure')
            raise OSError('synthetic recorder unavailable')
        records.append(value)

    provider = types.SimpleNamespace(write_json=lambda path, value: writes.append(value))
    namespace.update(record=record, p=provider, provider=provider, gateway_unknown=gateway_unknown,
                     phase='expected_fault', case={'fault_point': 1},
                     phase_paths=lambda case, phase: {'result': '<synthetic-memory-result>'})
    try:
        namespace['offline'](primary)
    except BaseException as caught:
        assert caught is primary, '원 primary 예외 객체가 교체됨'
    else:
        raise AssertionError('원 예외가 다시 발생하지 않음')
    assert len(writes) == 1
    result = writes[0]
    assert result['status'] == 'HOLD' and result['commit_known'] is False
    assert result['gateway_reaped'] is (not gateway_unknown)
    assert result['fault_point'] == 1 and result['error_type'] == type(primary).__name__
    assert any(r.get('stage') == 'worker:HOLD' and r['gateway_unknown'] is gateway_unknown for r in records)
    serialized = json.dumps({'runtime': records, 'result': result})
    assert SECRET not in serialized
    assert '/synthetic/' not in serialized
    return records, result, failures


def diagnostics(value):
    if isinstance(value, dict):
        if value.get('reason_code') == 'CHECKPOINT_FAILURE_OBSERVED':
            return [value]
        return [d for v in value.values() for d in diagnostics(v)]
    if isinstance(value, list):
        return [d for v in value for d in diagnostics(v)]
    return []


class CheckpointFailureDiagnosticContract(unittest.TestCase):
    def test_real_worker_except_fixed_diagnostic_and_controls(self):
        ns = isolated_code()
        primary = checkpoint_exception()
        ordinary = ValueError(SECRET)
        helper = ns.get('checkpoint_failure_diagnostic')
        if helper is not None:
            self.assertIsNone(helper(ordinary, phase='expected_fault', runner_sha256=SYNTHETIC_SHA,
                                     observed_at_monotonic_ns=SYNTHETIC_NS))
        # 동일 시험 안에서 일반 오류 분기와 양쪽 회수 상태를 먼저 확인한다.
        ordinary_records, ordinary_result, _ = exercise(ns, ordinary, gateway_unknown=False)
        self.assertEqual(diagnostics([ordinary_records, ordinary_result]), [])
        records, result, _ = exercise(ns, primary, gateway_unknown=True)
        _, _, injected = exercise(ns, primary, gateway_unknown=True, fail_diagnostic_record=True)
        runtime_diags, result_diags = diagnostics(records), diagnostics(result)
        OBSERVATIONS.update(source='synthetic fixture + actual worker_entry except AST',
                            purpose='next-observation diagnostic contract; not original-cause reconstruction',
                            time='synthetic monotonic_ns=123456789', native_evidence=False,
                            runner_sha256=hashlib.sha256(RUNNER.read_bytes()).hexdigest(),
                            baseline_runtime=records, baseline_HOLD_result=result,
                            primary_identity_preserved=True, reap_state_preserved=True,
                            ordinary_branch_preserved=True,
                            diagnostic_record_failure_injected=bool(injected),
                            runtime_diagnostic_count=len(runtime_diags), result_diagnostic_count=len(result_diags))
        # 기존 baseline은 이 지점에서 RED: 두 출력 모두 클래스명만 남고 진단이 없다.
        self.assertEqual((len(runtime_diags), len(result_diags)), (1, 1),
                         'BASELINE_RED: runtime와 HOLD result에 고정 checkpoint 진단이 없음')
        self.assertEqual(runtime_diags[0], result_diags[0])
        diag = runtime_diags[0]
        self.assertEqual(set(diag), {'reason_code', 'error_type', 'origin_module', 'origin_function',
                                    'origin_line', 'caller_boundary', 'caller_line', 'underlying_error_type',
                                    'phase', 'runner_sha256', 'observed_at_monotonic_ns'})
        self.assertEqual(diag['error_type'], 'CheckpointHoldError')
        self.assertIn(diag['origin_module'], ('checkpoint_io', 'stream_checkpoint_io'))
        self.assertEqual(diag['origin_function'], 'observe_checkpoint_files')
        self.assertEqual(diag['origin_line'], 13)
        self.assertEqual(diag['caller_boundary'], 'physical_checkpoint')
        self.assertEqual(diag['caller_line'], 2)
        self.assertEqual(diag['underlying_error_type'], 'PermissionError')
        self.assertEqual(diag['phase'], 'expected_fault')
        self.assertEqual(diag['runner_sha256'], SYNTHETIC_SHA)
        self.assertIs(type(diag['observed_at_monotonic_ns']), int)
        self.assertEqual(diag['observed_at_monotonic_ns'], SYNTHETIC_NS)
        self.assertTrue(injected, '진단 record 실패 주입 경로가 실행되지 않음')


if __name__ == '__main__':
    unittest.main()

"""새 단일 실행 경계의 최소 검증. Spark/PG/서비스를 호출하지 않는다."""
import importlib.util
from pathlib import Path
import pytest

DRIVER = Path(__file__).resolve().parents[1] / 'scripts/run_s4_connect_native_001.py'


def load():
    # 실행기 import 자체는 상태 변경이나 native 호출이 없어야 한다.
    assert DRIVER.is_file(), 'single-case execution boundary is not implemented'
    spec = importlib.util.spec_from_file_location('once_driver', DRIVER)
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def test_exact_authority_before_native():
    m = load()
    p = {'unit': 'u', 'enforcement': {'cap_bytes': 1}, 'driver_argv': ['p'], 'destinations': {'work': 'w'}}
    d = dict(allow=True, packet_sha256='a', runner_sha256='b', max_parent_attempts=1,
             fresh_resource_inputs_checked=True, exclusive_heavy_workload=True, **p)
    assert m.authorize(p, d, 'a', 'b') is None


def test_absent_or_changed_authority_never_enters_native():
    m = load()
    p = {'unit': 'u', 'enforcement': {'cap_bytes': 1}, 'driver_argv': ['p'], 'destinations': {'work': 'w'}}
    with pytest.raises(m.Hold):
        m.authorize(p, {'allow': False}, 'a', 'b')


def test_native_success_needs_single_case_and_confirmed_reap():
    m = load()
    assert m.case_status(0, 1, 1, 0, 0, True) == 'CASE_PASS_PARENT_UNIT_RECOVERY_REQUIRED'
    assert m.case_status(0, 1, 1, 0, 0, False) == 'HOLD'
    assert m.case_status(0, 1, 0, 0, 1, True) == 'HOLD'
    assert m.case_status(2, 0, 0, 0, 0, False) == 'HOLD'


def test_existing_279_jar_manifest_reaches_scope_gate(tmp_path, monkeypatch):
    # 실제 main의 자원기동 전 prefix를 실행해 기존 path→SHA manifest 연결을 검증한다.
    import ast
    import json
    from types import SimpleNamespace
    m = load()
    jars_path = m.K / 'S4-PR98-native-preparation/runtime-jar-pins.json'
    jars = json.loads(jars_path.read_text()); seen = []
    real_digest = m.digest
    def digest(path):
        if str(path) in jars:
            seen.append(str(path)); return jars[str(path)]
        return real_digest(path)
    plan = tmp_path/'plan.json'; decision = tmp_path/'decision.json'; intent = tmp_path/'intent.json'
    p = dict(unit='u', enforcement={'cap_bytes': 1}, driver_argv=['p'],
             destinations={'launch_intent': str(intent)}, case=m.NODE, pins={},
             jars_manifest=str(jars_path), parent_command='command')
    plan.write_text(json.dumps(p))
    decision.write_text(json.dumps(dict(allow=True, packet_sha256=real_digest(plan),
        runner_sha256=real_digest(DRIVER), max_parent_attempts=1, fresh_resource_inputs_checked=True,
        exclusive_heavy_workload=True, unit=p['unit'], enforcement=p['enforcement'],
        driver_argv=p['driver_argv'], destinations=p['destinations'])))
    intent.write_text(json.dumps(dict(packet_sha256=real_digest(plan),
        decision_sha256=real_digest(decision), command='command')))
    monkeypatch.setattr(m, 'PLAN', plan); monkeypatch.setattr(m, 'DECISION', decision)
    monkeypatch.setattr(m, 'digest', digest)
    monkeypatch.setattr(m, 'sys', SimpleNamespace(argv=[str(DRIVER),str(plan),str(decision)],orig_argv=['p']))
    monkeypatch.setattr(m, 'os', SimpleNamespace(umask=lambda _: None))
    fn = next(n for n in ast.parse(DRIVER.read_text()).body if isinstance(n, ast.FunctionDef) and n.name=='main')
    index = next(i for i,n in enumerate(fn.body) if isinstance(n,ast.Assign)
                 and any(isinstance(x,ast.Name) and x.id=='group' for x in n.targets))
    exec(compile(ast.Module(body=fn.body[:index],type_ignores=[]),'<actual-native-driver-prefix>','exec'),vars(m))
    assert len(seen) == len(jars) == 279

"""자원 API 의존성 연결만 검사한다. 프로세스·PG·Kafka 기동은 없다."""
import copy
import hashlib
import json
from pathlib import Path
import shlex
import sys
import types
import pytest

ROOT = Path(__file__).resolve().parents[1]


def load_runner():
    """검사한 실행기 source bytes를 그대로 실행해 캐시를 사용하지 않는다."""
    path = ROOT / 'scripts/run_s5_stream_recovery_001.py'
    module = types.ModuleType('resourcefix_test_runner')
    module.__file__ = str(path)
    sys.modules[module.__name__] = module
    exec(compile(path.read_bytes(), str(path), 'exec'), module.__dict__)
    return module


def template(module):
    """원 패킷을 수정하지 않고 새 경로·정책·현재 source 핀만 연결한다."""
    original = module.K / 'S5-RECOVERY-native-001-packet.json'
    old = json.loads(original.read_text())
    oldroot = str(Path(old['self']).parents[1])
    def relocate(v):
        if isinstance(v, dict):
            return {relocate(k): relocate(x) for k, x in v.items()}
        if isinstance(v, list):
            return [relocate(x) for x in v]
        if isinstance(v, str):
            return v.replace(oldroot, str(ROOT)).replace(str(original), module.FINAL_PACKET).replace(old['decision_path'], module.FINAL_DECISION)
        return v
    packet = relocate(old)
    policy = module.K / 'policies/PR68-stage3_resource_guard-782396c2fa13488d21167659dcc943ee668772161608889633fcf61cc9b743b6.py'
    packet['resource_guard'] = str(policy)
    packet['pins'][str(policy)] = hashlib.sha256(policy.read_bytes()).hexdigest()
    for path in [Path(module.SELF), Path(__file__)]:
        packet['pins'][str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    return packet


def test_actual_pinned_budget_api_call():
    """동일한 핀 bytes의 공개 API를 실제 호출한다. 메모리 값은 합성이다."""
    module = load_runner()
    packet = template(module)
    budget = module.resource_admission(packet, memory={'MemAvailable': 16*1024**3, 'MemTotal': 32*1024**3})
    assert budget['cap_bytes'] == 6*1024**3
    assert budget['pg_growth_bytes'] == 1024**3
    assert budget['swap_max_bytes'] == 0 and budget['oom_group'] is True
    assert packet['caps']['joint_bytes'] == 5*1024**3


def test_public_prepare_rejects_pinned_source_without_budget_api(monkeypatch):
    """잘못된 옛 정책도 SHA는 맞을 수 있다. 공개 준비 단계에서 거부한다."""
    module = load_runner()
    packet = template(module)
    packet['resource_guard'] = str(ROOT / 'src/ingest/stage3_resource_guard.py')
    read_json = module.read_json
    monkeypatch.setattr(module, 'read_json', lambda path: copy.deepcopy(packet) if str(path) == module.FINAL_PACKET else read_json(path))
    with pytest.raises(module.Hold, match='resource budget API missing'):
        module.prepare_check(module.FINAL_PACKET)

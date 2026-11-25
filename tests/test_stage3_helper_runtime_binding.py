"""원 권한을 발급하지 않고 실제 helper의 소스·런타임 연결만 검증한다."""
import copy
import hashlib
import json
from pathlib import Path
import runpy
import sys
from contextlib import contextmanager

import pytest

ROOT = Path(__file__).resolve().parents[1]
CONTROLLER = ROOT / 'scripts/run_stage3_scheduler_011.py'
BINDING = ROOT / 'helper-runtime-binding.json'
RECOVERY = Path('/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff/S3-011-parent-prelaunch-HOLD-recovery.json')


def sha(path):
    # 공개 메타데이터와 실행파일만 읽고 환경 설정 파일은 읽지 않는다.
    path = Path(path)
    assert not any(part.startswith('.env') for part in path.parts)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def candidate():
    baseline = json.loads((ROOT / 'BASELINE.json').read_text())
    p = json.loads(Path(baseline['packet']).read_text())
    original = copy.deepcopy(p)
    controller = runpy.run_path(str(CONTROLLER))
    previous = p['destinations']['controller']
    p['controller_sha256'] = sha(CONTROLLER)
    p['destinations']['controller'] = str(CONTROLLER)
    for key in ('execution_argv', 'airflow_argv'):
        p[key] = [str(CONTROLLER) if value == previous else value for value in p[key]]
    p['dag_overlay_path'] = str(ROOT / 'dags/daily_batch.py')
    p['dag_overlay_sha256'] = sha(p['dag_overlay_path'])
    p['helper_runtime_binding'] = str(BINDING)
    p['helper_runtime_binding_sha256'] = sha(BINDING)
    assert (p['binding'], p['binding_sha256']) == (original['binding'], original['binding_sha256'])
    assert p['source_files'] == 305
    return controller, p


@contextmanager
def metadata_only(p):
    """관측만 수행하며 실제 verify/hash 함수는 교체하지 않는다."""
    active = True
    observed = {'verify_calls': 0, 'verify_returns': 0, 'builder_returns': 0, 'hash_paths': set()}
    guard = str(Path(p['guard_helper']))
    template = Path(p['source_archive']) / '.env.example'
    loader = json.loads(Path(p['binding']).read_text())['external_settings_loader']['path']

    def audit(event, args):
        if not active:
            return
        if event in ('subprocess.Popen', 'os.system', 'os.posix_spawn', 'socket.connect', 'socket.bind'):
            raise AssertionError('메타데이터 테스트에서 실제 프로세스/네트워크 호출 금지')
        if event == 'open' and isinstance(args[0], (str, bytes)):
            path = Path(args[0].decode() if isinstance(args[0], bytes) else args[0])
            if any(part.startswith('.env') for part in path.parts):
                # template는 실제 controller의 좁은 해시 전용 API 안에서만 연다.
                frame = sys._getframe(1)
                allowed = False
                while frame:
                    if (frame.f_code.co_filename == str(CONTROLLER)
                            and frame.f_code.co_name == 'template_hash_only'
                            and (path == template or str(path) == '.env.example')):
                        allowed = True
                    frame = frame.f_back
                if not allowed:
                    raise AssertionError('원004 template raw open 차단: runtime binding/template digest 연결 미구현')
        if event == 'exec' and args[0].co_filename == loader:
            raise AssertionError('설정 loader 실행 금지(바이트 해시만 허용)')

    # 실제 controller 파일/API를 관측하며 해시 구현을 교체하지 않는다.
    def profile(frame, event, arg):
        if not active:
            return
        filename, name = frame.f_code.co_filename, frame.f_code.co_name
        if event == 'call' and filename == guard and name == 'verify_source':
            observed['verify_calls'] += 1
        if event == 'return' and filename == guard and name == 'verify_source' and isinstance(arg, Path):
            observed['verify_returns'] += 1
        if event == 'return' and filename == guard and name == 'generate_bundle' and isinstance(arg, tuple):
            observed['builder_returns'] += 1
        if event == 'call' and name == 'digest':
            value = frame.f_locals.get('path', frame.f_locals.get('p'))
            if isinstance(value, (str, Path)):
                observed['hash_paths'].add(str(value))
        if event == 'call' and name in ('pg_metadata', 'lake_state', 'execute_once', 'taskrunner_child', 'exact_authority', 'legacy_exact_authority'):
            raise AssertionError(f'실기동/PG/lake/권한 API 호출 금지: {name}')

    # audit hook은 제거 API가 없으므로 종료 후 즉시 비활성화한다.
    sys.addaudithook(audit)
    previous_profile = sys.getprofile()
    sys.setprofile(profile)
    try:
        yield observed
    finally:
        active = False
        sys.setprofile(previous_profile)


def test_actual_prepare_and_load_helpers(monkeypatch):
    controller, p = candidate()
    monkeypatch.syspath_prepend(str(Path(p['source_archive']) / 'src'))
    recovery = json.loads(RECOVERY.read_text())
    missing = [row['path'] for row in recovery['missing_legacy_environment_executable_references']]
    assert len(missing) == 3 and all(not Path(path).exists() for path in missing)
    print('기존 baseline의 부재 legacy 3경로:', json.dumps(missing, ensure_ascii=False))
    with metadata_only(p) as observed:
        prepared = controller['prepare_check'](p)
        assert prepared['status'] == 'PREPARED_NOT_AUTHORIZED'
        assert prepared['actual_execution'] is False
        try:
            helper, root = controller['load_helpers'](p)
        except Exception as error:
            pytest.fail(f'정상 runtime 연결 RED: 원 baseline legacy 3경로 부재={missing}; '
                        f'실제 prepare_check 이후 load_helpers/004 verify_source 실패: {error!r}')
        assert root == Path(p['source_archive'])
        assert helper['verify_source'].__code__.co_filename == p['guard_helper']
        assert observed['verify_calls'] == observed['verify_returns'] == 1
        assert observed['builder_returns'] == 1
        runtime = json.loads(BINDING.read_text())
        assert set(runtime['environment_executables']) <= observed['hash_paths']
        assert runtime['external_settings_loader']['path'] in observed['hash_paths']
        assert str(root / 'src/ingest/publish_scope.py') in observed['hash_paths']
        assert helper['verify_source'].__globals__['BINDING'] == BINDING


def test_rebound_missing_runtime_is_rejected(tmp_path, monkeypatch):
    controller, p = candidate()
    monkeypatch.syspath_prepend(str(Path(p['source_archive']) / 'src'))
    # 정상 연결이 먼저 통과해야 다른 baseline 실패를 negative 성공으로 오인하지 않는다.
    with metadata_only(p):
        assert controller['prepare_check'](p)['status'] == 'PREPARED_NOT_AUTHORIZED'
        controller['load_helpers'](p)
    changed = json.loads(BINDING.read_text())
    selected_dbt = str(Path(p['worker_python']).parent / 'dbt')
    missing = str(tmp_path / 'missing-selected-dbt')
    assert not Path(missing).exists()
    changed['environment_executables'][missing] = changed['environment_executables'].pop(selected_dbt)
    changed['runtime_roles']['dbt'] = missing
    owned_binding = tmp_path / 'runtime-binding.json'
    owned_binding.write_text(json.dumps(changed, ensure_ascii=False))
    bad = copy.deepcopy(p)
    bad['helper_runtime_binding'] = str(owned_binding)
    bad['helper_runtime_binding_sha256'] = sha(owned_binding)
    # JSON 자체 핀은 재결속되어 정확하다. 경로/실파일 검증으로 거부해야 한다.
    assert bad['helper_runtime_binding_sha256'] == sha(owned_binding)
    for api in ('prepare_check', 'load_helpers'):
        with metadata_only(bad):
            with pytest.raises(Exception) as caught:
                controller[api](bad)
        error = caught.value
        assert isinstance(error, controller['Hold']), repr(error)
        reason = error.reason_code
        assert 'RUNTIME' in reason, reason
        assert 'SHA256' not in reason and 'BINDING_PIN_MISMATCH' not in reason, reason

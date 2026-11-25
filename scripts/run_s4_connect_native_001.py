"""부모의 정확 결정 뒤에만 기존 S4 단일 native case를 실행한다.

기존 native8 부모 recipe의 핀/강제 cgroup/pytest Capture/EOF 회수만
재사용한다. 전체 300초 관측은 기존 terminal/process_manage가 담당하며,
관측 timeout에는 다음 작업을 막고 증거를 보존한다. kill/retry는 없다.
"""
from pathlib import Path
from datetime import datetime, timezone
import hashlib
import json
import os
import sys
import xml.etree.ElementTree as ET

H = Path('/home/skh/.hermes/profiles/ub370-ube0c')
K = H / 'outputs/stage2-run/kickoff'
PLAN = K / 'S4-CONNECT-native-001-execution-plan.json'
DECISION = H.parent / 'detective/outputs/stage4/S4-CONNECT-native-001-decision.json'
SELF = Path(__file__).resolve()
CASE = SELF.parents[1] / 'tests/test_spark_fixture_pipeline_native_overlay.py'
NODE = str(CASE) + '::test_native_single_fixture_public_default_pipeline'


class Hold(RuntimeError):
    """불명 권한/자원/회수는 보존하며 다음 기동을 금지한다."""


def digest(path):
    """공개 코드/runtime 핀만 작은 버퍼로 해시한다. 환경 파일은 읽지 않는다."""
    path = Path(path)
    if any(p.startswith('.env') or 'credential' in p.lower() for p in path.parts):
        raise Hold('SECRET_PATH_REJECTED')
    value = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(65536), b''):
            value.update(block)
    return value.hexdigest()


def authorize(p, d, packet_sha, runner_sha):
    """기존 정확 단회 결정의 내용과 이 단일 계획/driver 핀을 대조한다."""
    if (d.get('allow') is not True or d.get('packet_sha256') != packet_sha
            or d.get('runner_sha256') != runner_sha
            or type(d.get('max_parent_attempts')) is not int or d['max_parent_attempts'] != 1
            or d.get('fresh_resource_inputs_checked') is not True
            or d.get('exclusive_heavy_workload') is not True):
        raise Hold('EXACT_DECISION_REQUIRED')
    if any(d.get(key) != p[key] for key in ('unit', 'enforcement', 'driver_argv', 'destinations')):
        raise Hold('EXACT_DECISION_MISMATCH')


def case_status(code, executed, passed, failed, skipped, reaped):
    """단일 case와 회수가 성공해도 unit 부재의 부모 확인 전 최종 PASS는 아니다."""
    return ('CASE_PASS_PARENT_UNIT_RECOVERY_REQUIRED'
            if code == 0 and executed == passed == 1 and failed == skipped == 0 and reaped
            else 'HOLD')


def save_new(path, value):
    """소유 결과를 배타 생성하며 실패/기존 게시본은 덮어쓰지 않는다."""
    with Path(path).open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush(); os.fsync(stream.fileno())


def group_of(pid):
    """argv/env 없이 실제 PID의 unified cgroup만 확인한다."""
    rows = (Path('/proc') / str(pid) / 'cgroup').read_text().splitlines()
    return next(row.split(':', 2)[2] for row in rows if row.startswith('0::'))


def members(group):
    """이 단일 소유 cgroup의 실제 구성원만 읽고 다른 서비스는 조회하지 않는다."""
    rows = []
    cg = Path('/sys/fs/cgroup') / group.lstrip('/')
    for pid in (cg / 'cgroup.procs').read_text().split():
        try:
            path = Path('/proc') / pid
            actual = group_of(pid)
            if actual != group: raise Hold('CHILD_CGROUP_MISMATCH')
            rows.append({'pid': int(pid), 'uid': path.stat().st_uid,
                         'executable_name': (path/'exe').resolve().name, 'same_cgroup': True})
        except FileNotFoundError:
            # 이미 회수된 PID를 새 실제 PID나 관측 성공으로 만들지 않는다.
            continue
    return rows


def main():
    """새 결정→핀/자원→배타 소유→기존 단일 fixture→회수 순서만 실행한다."""
    os.umask(0o077)
    if sys.argv[1:] != [str(PLAN), str(DECISION)]: raise Hold('FIXED_ENTRYPOINT_REQUIRED')
    if PLAN.is_symlink() or DECISION.is_symlink(): raise Hold('AUTHORITY_SYMLINK')
    p = json.loads(PLAN.read_text()); d = json.loads(DECISION.read_text())
    authorize(p, d, digest(PLAN), digest(SELF))
    if sys.orig_argv != p['driver_argv'] or p['case'] != NODE:
        raise Hold('EXACT_ARGV_OR_SINGLE_NODE_REQUIRED')
    intent = json.loads(Path(p['destinations']['launch_intent']).read_text())
    if (intent.get('packet_sha256') != digest(PLAN)
            or intent.get('decision_sha256') != digest(DECISION)
            or intent.get('command') != p['parent_command']):
        raise Hold('PARENT_DISPATCH_INTENT_REQUIRED')
    for path, pin in p['pins'].items():
        if digest(path) != pin: raise Hold('SOURCE_RUNTIME_PIN_MISMATCH')
    # 279 jar 목록도 보존하며 실행 때 각 실제 바이트를 다시 확인한다.
    jar_doc = json.loads(Path(p['jars_manifest']).read_text())
    if not isinstance(jar_doc, dict) or len(jar_doc) != 279:
        raise Hold('JAR_INVENTORY_MISMATCH')
    for path, pin in jar_doc.items():
        if digest(path) != pin: raise Hold('JAR_PIN_MISMATCH')
    group = group_of(os.getpid())
    if not group.endswith('/' + p['unit'] + '.scope'): raise Hold('EXACT_SCOPE_REQUIRED')
    cg = Path('/sys/fs/cgroup') / group.lstrip('/')
    caps = {n: (cg/n).read_text().strip() for n in ('memory.max', 'memory.swap.max', 'memory.oom.group')}
    bound = p['enforcement']['cap_bytes']
    if caps != {'memory.max': str(bound), 'memory.swap.max': '0', 'memory.oom.group': '1'}:
        raise Hold('ENFORCED_CGROUP_MISMATCH')
    mem = {k: int(v.split()[0])*1024 for k,v in
           (line.split(':',1) for line in Path('/proc/meminfo').read_text().splitlines())
           if k in ('MemAvailable','MemTotal')}
    inputs = dict(p['resource_inputs'], mem_available_bytes=mem['MemAvailable'], mem_total_bytes=mem['MemTotal'])
    scope = {'__name__': 's4_fixed_pr68', '__file__': p['resource_policy']}
    exec(compile(Path(p['resource_policy']).read_bytes(),p['resource_policy'],'exec'), scope)
    budget = scope['calculate_execution_budget'](**inputs)
    if budget['cap_bytes'] < bound or mem['MemAvailable'] < 3*1024**3:
        raise Hold('FRESH_BUDGET_BELOW_BOUND')
    work = Path(p['destinations']['work'])
    if (not work.is_absolute() or not work.is_relative_to(H/'cache/scratch')
            or any(x.is_symlink() for x in (work,*work.parents))):
        raise Hold('OWNED_SCRATCH_REQUIRED')
    work.mkdir(mode=0o700, exist_ok=False)
    save_new(work/'claim.json', {'packet_sha256': digest(PLAN), 'decision_sha256': digest(DECISION),
                              'pid': os.getpid(), 'uid': os.getuid(), 'cgroup': group, 'automatic_retry': False})
    # 原 recipe의 임시 파일/warehouse/worker 환경을 소유 root로만 한정한다.
    os.environ.clear(); os.environ.update(p['environment'])
    (work/'home').mkdir(mode=0o700)
    os.chdir(p['candidate_source'])
    sys.path[:0] = [str(Path(p['candidate_source'])/'src'), str(Path(p['candidate_source'])/'tests')]
    import pytest
    engine = {}; process_holder = []
    class Capture:
        @pytest.hookimpl(hookwrapper=True)
        def pytest_fixture_setup(self, fixturedef, request):
            outcome = yield
            if fixturedef.argname == 'connect_native_spark' and outcome.excinfo is None:
                session = outcome.get_result(); process = session.sparkContext._gateway.proc
                if group_of(process.pid) != group: raise Hold('GATEWAY_CGROUP_MISMATCH')
                process_holder.append(process)
                engine.update(spark=session.version,
                              java=session.sparkContext._jvm.java.lang.System.getProperty('java.version'),
                              gateway_pid=process.pid, gateway_same_cgroup=True)
        @pytest.hookimpl(hookwrapper=True)
        def pytest_runtest_call(self, item):
            yield
            engine['observed_same_scope_members'] = members(group)
    junit = work/'junit.xml'; base = work/'pytest'
    if base.exists() or base.is_symlink(): raise Hold('FRESH_PYTEST_BASETEMP_REQUIRED')
    rc = int(pytest.main(['--noconftest','-p','no:cacheprovider','-q','-x','--tb=short',
                         '--basetemp',str(base),'--junitxml='+str(junit),NODE], plugins=[Capture()]))
    # 기존 fixture가 stop→stdin EOF→wait(30)을 담당한다. 확인 안 된 회수를 PASS로 만들지 않는다.
    reaped = bool(process_holder and process_holder[0].poll() == 0 and engine.get('gateway_same_cgroup'))
    cases = ET.parse(junit).getroot().findall('.//testcase') if junit.exists() else []
    passed = sum(not any(c.find(k) is not None for k in ('failure','error','skipped')) for c in cases)
    failed = sum(any(c.find(k) is not None for k in ('failure','error')) for c in cases)
    skipped = sum(c.find('skipped') is not None for c in cases)
    status = case_status(rc,len(cases),passed,failed,skipped,reaped)
    report = {'UTC':datetime.now(timezone.utc).isoformat(),'status':status,'pytest_exit':rc,
              'executed':len(cases),'passed':passed,'failed':failed,'skipped':skipped,
              'engine':engine,'gateway_reaped':reaped,'cgroup':group,'actual_caps':caps,
              'fresh_memory_budget':budget,'PG_connections':0,'realdata':False,
              'automatic_retry':False,'evidence_preserved':str(work),
              'parent_unit_absence_still_required':True}
    save_new(work/'result.json',report); print(json.dumps(report))
    return 0 if status != 'HOLD' else 2


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (Hold, OSError, KeyError, ValueError) as error:
        # 비밀 가능 값/예외 repr 없이 고정 실패와 타입만 보존한다.
        print(json.dumps({'status':'HOLD','reason':'NATIVE_BOUNDARY_FAILED','error_type':type(error).__name__}))
        raise SystemExit(2)

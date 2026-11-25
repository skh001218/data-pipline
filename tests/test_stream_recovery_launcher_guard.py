"""정확 조상 launcher/별개 작업/identity 불명 세 fixture만 검사한다."""
from pathlib import Path
import copy,json,os,shlex,sys,types
import pytest
ROOT=Path(__file__).resolve().parents[1]


def fixture():
    path=ROOT/'scripts/run_s5_stream_recovery_001.py'
    m=types.ModuleType('launcher_guard_fixture');m.__file__=str(path);sys.modules[m.__name__]=m
    exec(compile(path.read_bytes(),str(path),'exec'),m.__dict__)
    p=json.loads((m.K/'S5-RECOVERY-native-001-resourcefix-packet.json').read_text())
    oldroot=str(Path(p['self']).parents[1])
    def move(x):
        if isinstance(x,dict):return {move(k):move(v) for k,v in x.items()}
        if isinstance(x,list):return [move(v) for v in x]
        if isinstance(x,str):return x.replace(oldroot,str(ROOT))
        return x
    p=move(p)
    def identity(pid,ppid,ticks,argv):
        return dict(pid=pid,ppid=ppid,startticks=ticks,uid=os.getuid(),cgroup=p['cgroup']['path'],argv=[os.fsencode(x) for x in argv])
    ids={10:identity(10,20,100,p['parent_argv']),20:identity(20,30,90,p['systemd_launcher']),30:identity(30,40,80,['/bin/bash','-lc',p['command']]),40:identity(40,1,70,['/usr/bin/unrelated-parent'])}
    class Entry:
        def __init__(self,pid):self.name=str(pid)
        def __truediv__(self,part):assert part=='cmdline';return self
        def read_bytes(self):return b'\0'.join(ids[int(self.name)]['argv'])+b'\0'
    return m,p,ids,Entry


def test_exact_launcher_chain_passes_without_exempting_all_parents():
    m,p,ids,Entry=fixture();events=[]
    allowed=m.scan_related_processes(p,driver_pid=10,identity_reader=lambda pid:copy.deepcopy(ids[pid]),proc_entries=[Entry(n) for n in ids],record=events.append)
    assert allowed==[20,30]
    assert {e['pid'] for e in events if e['ownership']=='owned'}=={20,30}
    assert all(set(e)=={'reason_code','stage','pid','ownership'} for e in events)


def test_separate_same_driver_remains_rejected_without_command_leak():
    m,p,ids,Entry=fixture();events=[]
    # 이전 고정본의 별개 driver도 동일 case와 충돌하므로 계속 거부해야 한다.
    original=json.loads((m.K/'S5-RECOVERY-native-001-resourcefix-packet.json').read_text())
    ids[50]=dict(ids[10],pid=50,ppid=1,argv=[os.fsencode(x) for x in original['parent_argv']]+[b'SECRET=password-value'])
    with pytest.raises(m.PreflightHold) as error:
        m.scan_related_processes(p,driver_pid=10,identity_reader=lambda pid:copy.deepcopy(ids[pid]),proc_entries=[Entry(n) for n in ids],record=events.append)
    assert error.value.reason_code=='RELATED_PROCESS'
    assert events[-1]==dict(reason_code='RELATED_PROCESS',stage='related_process_scan',pid=50,ownership='unowned')
    assert 'SECRET' not in json.dumps(events) and 'password-value' not in str(error.value)


def test_unknown_identity_remains_rejected_with_sanitized_evidence(tmp_path):
    m,p,ids,Entry=fixture();events=[]
    def reader(pid):
        if pid==20:raise PermissionError('SECRET=password-value /private/path')
        return copy.deepcopy(ids[pid])
    with pytest.raises(m.PreflightHold) as error:
        m.scan_related_processes(p,driver_pid=10,identity_reader=reader,proc_entries=[Entry(n) for n in ids],record=events.append)
    assert error.value.reason_code=='PROCESS_IDENTITY_UNKNOWN'
    assert events[-1]==dict(reason_code='PROCESS_IDENTITY_UNKNOWN',stage='related_process_scan',pid=20,ownership='unknown')
    assert 'SECRET' not in json.dumps(events) and '/private/path' not in str(error.value)
    # 실제 고정 로그 writer를 사용해 root claim 이전 실패 기록도 검증한다.
    boundary=m.NativeBoundary(p,provider=types.SimpleNamespace(preflight_stage='related_process_scan'))
    log=tmp_path/'failure.jsonl';boundary.failure_stream=log.open('x',encoding='utf8')
    boundary.record_preflight_failure(error.value)
    persisted=json.loads(log.read_text())
    assert persisted['reason_code']=='PROCESS_IDENTITY_UNKNOWN' and persisted['pid']==20
    assert persisted['stage']=='related_process_scan' and persisted['ownership']=='unknown'
    assert set(persisted)=={'at_us','reason_code','stage','pid','ownership'}
    assert 'SECRET' not in log.read_text() and '/private/path' not in log.read_text()
    assert boundary.failure_stream.closed

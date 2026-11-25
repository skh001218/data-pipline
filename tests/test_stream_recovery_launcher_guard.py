"""정확 조상 launcher/별개 작업/identity 불명 세 fixture만 검사한다."""
from pathlib import Path
import copy,hashlib,json,os,sys,types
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
    m,p,ids,Entry=fixture()
    def accepted():
        events=[]
        allowed=m.scan_related_processes(p,driver_pid=10,identity_reader=lambda pid:copy.deepcopy(ids[pid]),proc_entries=[Entry(n) for n in ids],record=events.append)
        assert allowed==[20,30]
        assert {e['pid'] for e in events if e['ownership']=='owned'}=={20,30}
        assert all(set(e)=={'reason_code','stage','pid','ownership'} for e in events)
        assert all(not e.get('mismatch_fields') for e in events)
    # 기존 canonical 체인은 해시 없이도 정확한 command 전체 일치로 허용한다.
    accepted()
    # 부모 RED와 같은 현재 terminal 모양을 합성한다. 실제 PATH는 읽지 않는다.
    prefix='set +m; for __hermes_p in /usr/bin /bin; do case ":$PATH:" in *":$__hermes_p:"*) ;; *) PATH="${PATH:+$PATH:}$__hermes_p" ;; esac; done; unset __hermes_p; export PATH\n'
    argv=[b'/bin/bash',b'-lic',os.fsencode(prefix+p['command'])]
    ids[30]['argv']=argv
    ids[30]['cgroup']='/user.slice/user-1000.slice/user@1000.service/app.slice/hermes-worker-fixture.scope'
    # 전체 argv를 각 항목 NUL 구분 및 마지막 NUL 종료까지 포함하여 결속한다.
    p['launcher_shell_argv_sha256']=hashlib.sha256(b'\0'.join(argv)+b'\0').hexdigest()
    accepted()
    for digest in (None,'0'*64):
        if digest is None:p.pop('launcher_shell_argv_sha256')
        else:p['launcher_shell_argv_sha256']=digest
        events=[]
        with pytest.raises(m.PreflightHold) as error:
            m.scan_related_processes(p,driver_pid=10,identity_reader=lambda pid:copy.deepcopy(ids[pid]),proc_entries=[Entry(n) for n in ids],record=events.append)
        assert error.value.reason_code=='RELATED_PROCESS'
        assert error.value.pid==30 and error.value.ownership=='unowned'
        assert events[-1]==dict(reason_code='RELATED_PROCESS',stage='related_process_scan',pid=30,ownership='unowned',mismatch_fields=['argv'])
        assert error.value.mismatch_fields==('argv',)


def assert_private_evidence(p,events,error):
    # 출력·예외에는 고정 코드와 허용 필드명만 남고 원문 값은 없어야 한다.
    evidence=json.dumps(events)+str(error)+repr(error)
    forbidden=('SECRET','password-value','/private/path','RAW_EXCEPTION',
               'ENV_TOKEN_VALUE',p['command'],*p['parent_argv'],*p['systemd_launcher'])
    assert all(value not in evidence for value in forbidden if value)


def assert_persisted_failure(m,p,error,event,path):
    # 실제 writer까지 필드명만 전파되고 독점 실패 스트림이 닫히는지 확인한다.
    boundary=m.NativeBoundary(p,provider=types.SimpleNamespace(preflight_stage='related_process_scan'))
    boundary.failure_stream=path.open('x',encoding='utf8')
    boundary.record_preflight_failure(error)
    persisted=json.loads(path.read_text())
    assert {k:v for k,v in persisted.items() if k!='at_us'}==event
    assert set(persisted)==set(event)|{'at_us'}
    assert_private_evidence(p,[persisted],error)
    assert boundary.failure_stream.closed
    assert boundary.provider.failure_record is None


def test_separate_same_driver_remains_rejected_without_command_leak(tmp_path):
    m,p,ids,Entry=fixture();events=[]
    # 이전 고정본의 별개 driver도 동일 case와 충돌하므로 계속 거부해야 한다.
    original=json.loads((m.K/'S5-RECOVERY-native-001-resourcefix-packet.json').read_text())
    ids[50]=dict(ids[10],pid=50,ppid=1,argv=[os.fsencode(x) for x in original['parent_argv']]+[b'SECRET=password-value ENV_TOKEN_VALUE /private/path'])
    with pytest.raises(m.PreflightHold) as error:
        m.scan_related_processes(p,driver_pid=10,identity_reader=lambda pid:copy.deepcopy(ids[pid]),proc_entries=[Entry(n) for n in ids],record=events.append)
    assert error.value.reason_code=='RELATED_PROCESS'
    expected=dict(reason_code='RELATED_PROCESS',stage='related_process_scan',pid=50,ownership='unowned',mismatch_fields=['ancestor_chain'])
    assert events[-1]==expected
    assert error.value.mismatch_fields==('ancestor_chain',)
    assert_private_evidence(p,events,error.value)
    assert_persisted_failure(m,p,error.value,expected,tmp_path/'separate.jsonl')


def test_unknown_identity_remains_rejected_with_sanitized_evidence(tmp_path):
    # 읽기 불명과 재관측 신원 변경을 같은 작은 case에서 보수적으로 거부한다.
    for mode in ('unknown','changed'):
        m,p,ids,Entry=fixture();events=[];reads={}
        def reader(pid):
            reads[pid]=reads.get(pid,0)+1
            if pid==20 and mode=='unknown':
                raise PermissionError('RAW_EXCEPTION SECRET=password-value ENV_TOKEN_VALUE /private/path')
            value=copy.deepcopy(ids[pid])
            if pid==20 and mode=='changed' and reads[pid]>1:
                value['cgroup']='/private/path/SECRET=password-value/ENV_TOKEN_VALUE'
            return value
        with pytest.raises(m.PreflightHold) as error:
            m.scan_related_processes(p,driver_pid=10,identity_reader=reader,proc_entries=[Entry(n) for n in ids],record=events.append)
        reason='PROCESS_IDENTITY_UNKNOWN' if mode=='unknown' else 'PROCESS_IDENTITY_CHANGED'
        fields=['identity_read'] if mode=='unknown' else ['cgroup']
        expected=dict(reason_code=reason,stage='related_process_scan',pid=20,ownership='unknown',mismatch_fields=fields)
        assert error.value.reason_code==reason
        assert error.value.mismatch_fields==tuple(fields)
        assert events[-1]==expected
        assert_private_evidence(p,events,error.value)
        assert_persisted_failure(m,p,error.value,expected,tmp_path/(mode+'.jsonl'))

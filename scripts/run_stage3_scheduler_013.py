"""새 정확 승인 때만 실제 scheduler의 D4 한정 backfill을 한 번 실행하고 게시·소유 프로세스를 회수한다."""
import argparse,json,os,runpy,subprocess,sys,time,hashlib,socket,signal,secrets,urllib.request
from pathlib import Path
from datetime import date,datetime,timezone
H=Path('/home/skh/.hermes/profiles/ub370-ube0c');K=H/'outputs/stage2-run/kickoff'
PACKET=K/'S3-stream-scheduler-013-packet.json'
DECISION=Path('/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff/S3-stream-scheduler-013-decision.json')
INTENT=K/'S3-stream-scheduler-013-launch-intent.json';CLAIM=K/'S3-stream-scheduler-013-claim.json';RESULT=K/'S3-stream-scheduler-013-result.json'
RUN_OUTPUT=H/'outputs/stage3-run/stage3-d20191004-007';OWN_CLAIM=False
CONTROLLER=Path(__file__).resolve()
DAY_RUN_ID='stage3-d20191004-007'
NEW_HOME=H/'paseo-team/dev-lead/stage3-airflow-runtime/stream-scheduler-d4-013-home'

def safe_bytes(p):
    # 준비 경로에서도 .env 및 이를 가리키는 링크를 읽지 않는다.
    path=Path(p)
    if any(part.startswith('.env') for item in (path,path.resolve()) for part in item.parts):
        raise Hold('SECRET_PATH_REJECTED','source')
    return path.read_bytes()

def digest(p):return hashlib.sha256(safe_bytes(p)).hexdigest()
def stamp():return datetime.now(timezone.utc).isoformat()
def save_new(path,value):
    with Path(path).open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2);f.flush();os.fsync(f.fileno())

def load_helpers(p):
    """기존004의소스파일 검증·PG/C1 guard를 정확 해시로 재사용한다."""
    if digest(p['guard_helper'])!=p['guard_helper_sha256']:raise legacy_hold('load_helpers', 'guard helper pin mismatch')
    for path,pin in [(p['binding'],p['binding_sha256']),(p['SQL_bundle'],p['SQL_bundle_sha256']),(p['input_definitions'],p['input_definitions_sha256']),(p['lake_baseline'],p['lake_baseline_sha256']),(p['memory_handoff'],p['memory_handoff_sha256']),(p['stream_handoff'],p['stream_handoff_sha256']),(p['Git_delivery'],p['Git_delivery_sha256']),(p['day_order_evidence'],p['day_order_evidence_sha256'])]:
        if digest(path)!=pin:raise legacy_hold('load_helpers', 'integration binding mismatch')
    runtime_path,_=guarded('helper_runtime',validate_helper_runtime_binding,p)
    # 원004 함수는 그대로 호출하고 검증된 실행환경과 보호된 해시 경계만 연결한다.
    helper=runpy.run_path(p['guard_helper'])
    globals_=helper['verify_source'].__globals__
    globals_['BINDING']=runtime_path
    def helper_digest(path):
        # 정확한 공개 template만 원 binding의 좁은 허용 경계에서 실해시를 구한다.
        if Path(path)==Path(p['source_archive'])/'.env.example':
            return template_hash_only(Path(p['source_archive']),'.env.example',TEMPLATE_SHA,p['binding'],p['binding_sha256'])['sha256']
        return digest(path)
    globals_['digest']=helper_digest
    root=guarded('verify_source',helper['verify_source'])
    binding=json.loads(Path(p['binding']).read_text())
    if root!=Path(p['source_archive']) or len(binding['file_sha256'])!=p['source_files']:raise legacy_hold('load_helpers', 'source inventory identity mismatch')
    if binding['source_composition']['overlay_manifest_sha256']!=p['stream_handoff_sha256']:raise legacy_hold('load_helpers', 'memory overlay provenance changed')
    # SQL은 실제builder에서 새run 역할명 템플릿으로 생성만 하며 실행하지 않는다.
    g=helper['generate_bundle'].__globals__;work,source,day=g['WORK'],g['SOURCE'],g['DAY']
    try:
        g['WORK']='t2_TEMPLATE_WORK';g['SOURCE']='t2_TEMPLATE_SOURCE';g['DAY']=date(2019,10,4);bundle,_=guarded('generate_bundle',helper['generate_bundle'],root)
    finally:g['WORK']=work;g['SOURCE']=source;g['DAY']=day
    if bundle!=json.loads(Path(p['SQL_bundle']).read_text()):raise legacy_hold('load_helpers', 'generated SQL/typedparams changed')
    return helper,root

def legacy_exact_authority(p):
    """기존 관측 허가는 통합일 COMMIT/게시를 허용하지 않는다."""
    d=json.loads(DECISION.read_text());i=json.loads(INTENT.read_text())
    expected={'approved':True,'launches':1,'packet_sha256':digest(PACKET),'execution_argv':p['execution_argv'],'worker_argv':p['worker_argv'],'allow_day_publication':True,'day_run_id':p['day_run_id'],'processed_date':'2019-10-04','range_end_date':'2019-10-31','equivalence_prior_run':None,'allow_actual_scheduler':True,'ordinary_schedule_disabled':True,'backfill_from':'2019-10-04','backfill_to':'2019-10-04','reprocess_behavior':'failed','bootstrap_empty_metadata_only':True,'SQL_bundle_sha256':p['SQL_bundle_sha256']}
    if (d.get('approved') is not True or d.get('allow_day_publication') is not True
            or d.get('allow_actual_scheduler') is not True or d.get('ordinary_schedule_disabled') is not True or d.get('bootstrap_empty_metadata_only') is not True or type(d.get('launches')) is not int or any(k not in d or d[k]!=v for k,v in expected.items())):raise legacy_hold('exact_authority', 'new exact integratedday authority required')
    if i.get('packet_sha256')!=digest(PACKET) or i.get('decision_sha256')!=digest(DECISION) or i.get('execution_argv')!=p['execution_argv']:raise legacy_hold('exact_authority', 'exclusive integratedday intent required')
    if digest(__file__)!=p['controller_sha256']:raise legacy_hold('exact_authority', 'controller pin mismatch')

def lake_state(p):
    """D4 미게시 baseline과 완료한 D2의 공개 메타데이터를 함께 보존한다."""
    from dataclasses import asdict
    from lake_io import LocalBackend,DatasetPolicy
    from lake_io.bronze_runs import active_bronze_run
    b=LocalBackend(Path(p['lake_root']),policy=DatasetPolicy('real'));part='event_date=2019-10-04';run=active_bronze_run(b,p['source_file_id'])
    if run is None:raise legacy_hold('lake_state', 'activebronze missing')
    return json.loads(json.dumps({'active_bronze':asdict(run),'selected_bronze':asdict(next(o for o in run.outputs if o.dataset=='bronze_real' and o.partition==part)),'active_silver':{n:(asdict(m) if (m:=b.manifest(n,part)) is not None else None) for n in ['silver_events','quarantine_silver']},'versions':{n:b.list_versions(n,part) for n in ['silver_events','quarantine_silver']},'completed_D2_D3_silver':{day:{n:asdict(b.manifest(n,'event_date='+day)) for n in ['silver_events','quarantine_silver']} for day in ['2019-10-02','2019-10-03']},'file_payloads_read':0}))



def assert_day_order(p):
    """공개 성공receipt와 현재 registry의 동일성으로 D1~D3 게시 순서를 결속한다. 행 전수검사는 하지 않는다."""
    if digest(p['day_order_evidence'])!=p['day_order_evidence_sha256']:raise legacy_hold('assert_day_order', 'day order evidence pin mismatch')
    evidence=json.loads(Path(p['day_order_evidence']).read_text())
    specs=evidence['completed_days'];layout=p['expected_registered_layout']
    if [s['day'] for s in specs]!=['2019-10-01','2019-10-02','2019-10-03'] or evidence['expected_registered_layout']!=layout:raise legacy_hold('assert_day_order', 'completed day sequence/layout mismatch')
    for index,spec in enumerate(specs):
        if digest(spec['path'])!=spec['sha256']:raise legacy_hold('assert_day_order', 'ordered receipt pin mismatch')
        r=json.loads(Path(spec['path']).read_text());pub=r['publication'];sr=r['silver']['receipt']
        if r['status']!='published' or r['run_id']!=spec['run_id'] or r['processed_date']!=spec['day'] or pub['status']!='published' or r['silver']['status']!='published':raise legacy_hold('assert_day_order', 'previous DW day unpublished')
        if sr['run_id']!=spec['run_id'] or sr['day']!=spec['day'] or sr['bronze_run_id']!=p['bronze_run'] or sr['source_file_id']!=p['source_file_id']:raise legacy_hold('assert_day_order', 'ordered receipt input mismatch')
        if index==0:
            relations={n:oid for tables in pub['target_relation_oids'].values() for n,oid in tables.items() if n!='stage2_schema_registry'}
            if pub['target_schema_oids']!=layout['schema_oids'] or relations!=layout['relations'] or any(v!=spec['run_id'] for v in layout['registry_birth_runs'].values()):raise legacy_hold('assert_day_order', 'D1 registry birth/layout mismatch')
        else:
            saved=p['retained_previous'][index-1]
            if pub['previous_identity_confirmed'] is not True or pub['previous_schema']!=saved['name'] or pub['previous_schema_oid']!=saved['oid']:raise legacy_hold('assert_day_order', 'ordered publication identity mismatch')
    return {'completed_days':[s['day'] for s in specs],'receipt_pins_validated':True,'current_registry_required':True,'event_table_scan':False}

def observe_retained_service(unit):
    """고정 속성과 정확한 UID/unit 경계만 읽으며 불확실한 관측은 닫힌 상태로 반환한다."""
    result=dict(state={},cgroup_exists=False,member_pids=[],kernel_bounds={},
                ownership_valid=False,observation_complete=False)
    units=('elp-stage3-local-ui-001.scope','elp-stage3-backfill-C1-v2-api-001.service',
           'elp-stage3-contextfix-v5-api-001.service')
    if unit not in units:return result
    properties=('LoadState','ActiveState','SubState','ControlGroup','MainPID','MemoryMax','MemorySwapMax')
    uid=os.getuid()
    expected=f'/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/{unit}'
    root=Path('/sys/fs/cgroup')/expected.lstrip('/')
    try:
        observed=subprocess.run(['systemctl','--user','show',unit,'--property='+','.join(properties)],
                                capture_output=True,text=True,timeout=5)
        rows=[line.split('=',1) for line in observed.stdout.splitlines()]
        if any(len(row)!=2 for row in rows):return result
        state=dict(rows);result['state']=state
        # scope에는 MainPID 속성이 없을 수 있지만 나머지 고정 속성 누락은 허용하지 않는다.
        if (observed.returncode!=0 or len(state)!=len(rows)
                or set(state)-set(properties) or set(properties)-{'MainPID'}-set(state)):
            return result
        state.setdefault('MainPID','')
        if state['ControlGroup'] not in ('',expected):return result
        if state['MainPID'] and not state['MainPID'].isascii():return result
        if state['MainPID'] and not state['MainPID'].isdigit():return result
        try:
            root.stat()
        except FileNotFoundError:
            pass
        else:
            result['cgroup_exists']=True
            if not root.is_dir() or root.is_symlink():return result
            result['kernel_bounds']={name:(root/name).read_text().strip()
                                     for name in ('memory.max','memory.swap.max')}

        def member_path(process):
            # 환경변수·argv를 읽지 않고 unified cgroup 한 행의 정확한 component만 대조한다.
            lines=(process/'cgroup').read_text().splitlines()
            if len(lines)!=1 or not lines[0].startswith('0::/'):
                raise ValueError('invalid unified cgroup')
            path=lines[0][3:]
            # 무관한 namespace 경로는 정규화 없이 비회원으로 돌려보낸다.
            if unit not in path.split('/'):return path
            # 정확한 target component가 있을 때만 원 경로의 canonical 형태를 강제한다.
            if any(part in ('','.','..') for part in path.split('/')[1:]):
                raise ValueError('invalid cgroup path')
            return path

        def owned_live(process):
            rows=[line.split()[1:] for line in (process/'status').read_text().splitlines()
                  if line.startswith('Uid:')]
            if len(rows)!=1 or len(rows[0])!=4 or any(int(value)!=uid for value in rows[0]):
                return False
            # zombie/dead 회원은 살아 있는 소유 PID의 증거로 인정하지 않는다.
            fields=(process/'stat').read_text().rsplit(')',1)
            return len(fields)==2 and fields[1].split()[0] not in ('Z','X','x')

        members=[];ownership=True
        for process in Path('/proc').iterdir():
            if not process.name.isdigit():continue
            path=member_path(process)
            if unit not in path.split('/'):continue
            members.append(int(process.name))
            if path!=expected or not owned_live(process):ownership=False
        result['member_pids']=sorted(members)
        # /proc와 실제 cgroup.procs가 같은 회원을 보고 있어야 하며 경합·소멸은 부재가 아니다.
        if result['cgroup_exists']:
            raw=(root/'cgroup.procs').read_text().split()
            if any(not value.isascii() or not value.isdigit() or int(value)<=0 for value in raw):return result
            kernel_members=[int(value) for value in raw]
            if len(kernel_members)!=len(set(kernel_members)) or set(kernel_members)!=set(members):return result
        elif members:
            return result
        for pid in members:
            process=Path('/proc')/str(pid)
            if member_path(process)!=expected or not owned_live(process):return result
        # 관측 중 경로가 생성·제거되거나 커널 상한이 바뀌면 확정 관측으로 반환하지 않는다.
        try:
            root.stat();still_exists=True
        except FileNotFoundError:
            still_exists=False
        if still_exists!=result['cgroup_exists']:return result
        if still_exists:
            if {name:(root/name).read_text().strip() for name in result['kernel_bounds']}!=result['kernel_bounds']:
                return result
            if (root/'cgroup.procs').read_text().split()!=raw:return result
        result['ownership_valid']=ownership
        result['observation_complete']=True
    except (OSError,ValueError,IndexError,subprocess.SubprocessError):
        # 권한 오류·사라진 PID·timeout의 원문이나 비밀 데이터는 반환하지 않는다.
        pass
    return result


def check_retained_services(helper):
    """UI의 확정 부재만 허용하고 활성 retained 서비스의 실제 상한·소유권을 보존한다."""
    services={}
    for unit in helper['SERVICES']:
        try:
            observed=observe_retained_service(unit)
            state=observed['state']
            if observed['observation_complete'] is not True:
                raise ValueError('incomplete observation')
            absent=(unit=='elp-stage3-local-ui-001.scope'
                    and state['LoadState']=='not-found' and state['ActiveState']=='inactive'
                    and state['SubState']=='dead' and state['ControlGroup']==''
                    and state.get('MainPID','') in ('','0',0)
                    and observed['cgroup_exists'] is False and observed['member_pids']==[])
            if not absent:
                members=observed['member_pids'];main=state.get('MainPID','')
                if (state['LoadState']!='loaded' or state['ActiveState']!='active'
                        or state['SubState']!='running'
                        or not state['ControlGroup'] or state['ControlGroup'].split('/')[-1]!=unit
                        or state['MemoryMax']!='1073741824' or state['MemorySwapMax']!='0'
                        or observed['cgroup_exists'] is not True
                        or not isinstance(members,list) or not members
                        or any(type(pid) is not int or pid<=0 for pid in members)
                        or len(members)!=len(set(members))
                        or observed['kernel_bounds']!={'memory.max':'1073741824','memory.swap.max':'0'}
                        or observed['ownership_valid'] is not True):
                    raise ValueError('retained bounds invalid')
                # service는 MainPID가 반드시 회원이어야 하며 scope만 빈 MainPID를 허용한다.
                if main not in ('','0',0):
                    if (type(main) not in (str,int) or not str(main).isascii()
                            or not str(main).isdigit() or int(main) not in members):
                        raise ValueError('main PID mismatch')
                elif not unit.endswith('.scope'):
                    raise ValueError('missing main PID')
            services[unit]=state
        except Exception:
            raise Hold('RETAINED_SERVICE_OBSERVATION_INVALID','prospective_admission') from None
    return services


def prospective_admission(cursor, p, helper):
    """004의 보호 조건은 유지하고 새 예산 숫자식만 정본 PR68 API로 대체한다."""
    from ingest.stage3_resource_guard import check_execution_resources
    if check_execution_resources()['status']!='ok': raise RuntimeError('resource guard HOLD')
    if digest(p['planning_C1']['path'])!=p['planning_C1']['sha256']: raise RuntimeError('C1 pin mismatch')
    cursor.execute('SELECT name,setting,unit FROM pg_settings WHERE name=ANY(%s) ORDER BY name',(['shared_buffers','work_mem','maintenance_work_mem','max_connections'],))
    settings=cursor.fetchall()
    if json.loads(json.dumps(settings))!=p['PG_memory_settings']: raise RuntimeError('PG memory settings changed')
    values={name:(int(value),unit) for name,value,unit in settings}
    if values['work_mem'][1]!='kB' or values['maintenance_work_mem'][1]!='kB': raise RuntimeError('unknown memory units')
    memory={}
    for line in Path('/proc/meminfo').read_text().splitlines():
        if line.startswith(('MemAvailable:','MemTotal:')):
            key,value,unit=line.split()
            if unit!='kB':raise Hold('RESOURCE_MEMORY_UNIT','prospective_admission')
            memory[key.rstrip(':')]=int(value)*1024
    if memory['MemAvailable']<3*1024**3:
        raise Hold('RESOURCE_AVAILABLE_BELOW_FLOOR','prospective_admission')
    services=check_retained_services(helper)
    # retained 서비스 사용량은 이미 MemAvailable에 반영되어 있어 다시 가산하지 않는다.
    inputs=dict(mem_available_bytes=memory['MemAvailable'],mem_total_bytes=memory['MemTotal'],pg_connections=4,
                work_mem_bytes=values['work_mem'][0]*1024,maintenance_work_mem_bytes=values['maintenance_work_mem'][0]*1024,
                separate_service_caps=[],installation_only=False)
    budget=resource_budget(p,inputs,fresh=True)
    stat=os.statvfs(H)
    if stat.f_bavail*stat.f_frsize<10737418240: raise RuntimeError('disk floor HOLD')
    bound=bound_enforcement(p)
    return {'services':services,'client_cap':bound['cap_bytes'],'N_connections':4,'PG_memory_settings':settings,
            'R_pg':budget['pg_growth_bytes'],'bound_enforcement':bound,'actual_resource_budget':budget,
            'resource_inputs':inputs,'MemAvailable':memory['MemAvailable'],'MemTotal':memory['MemTotal']}

def pg_metadata(p,helper,*,after=False,receipt=None):
    """기존PG 식별자와 실패보존8schema를 확인하고 게시 후에는 새prev와 소유scratch 부재도 확인한다."""
    from ingest.stage2_day_run import _settings
    from ingest.pg_incremental_publish import read_registered_layout
    from psycopg import connect
    with connect(**_settings(),options='-c default_transaction_read_only=on -c statement_timeout=5000 -c lock_timeout=1000') as c:
        with c.cursor() as q:
            # 원004 helper를 수정하지 않고 보호 조건을 보존한 prospective 경로만 사용한다.
            a=guarded('helper_admission',prospective_admission,q,p,helper);guarded('statistics_target',helper['check_statistics_target'],q,p)
            if read_registered_layout(q,expected_owner=c.info.user)!=p['expected_registered_layout']:raise legacy_hold('pg_metadata', 'registered layout changed')
            if guarded('relation_snapshot',helper['relation_snapshot'],q,p)!=json.loads(Path(p['input_definitions']).read_text()):raise legacy_hold('pg_metadata', 'preservedsource definitions changed')
            names=sorted(p['preserved_failed_namespaces'])
            q.execute("SELECT nspname,oid,obj_description(oid,'pg_namespace'),nspowner=(SELECT oid FROM pg_roles WHERE rolname=current_user) FROM pg_namespace WHERE nspname=ANY(%s) ORDER BY nspname",(names,))
            if q.fetchall()!=[(n,p['preserved_failed_namespaces'][n],'elp-stage2-owned',True) for n in names]:raise legacy_hold('pg_metadata', 'failednamespace preservation changed')
            q.execute("SELECT n.nspname,c.relname,c.oid,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=ANY(%s) ORDER BY n.nspname,c.relname",(names,))
            if json.loads(json.dumps(q.fetchall()))!=p['preserved_failed_relations']:raise legacy_hold('pg_metadata', 'failedrelations changed')
            q.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND state IN ('active','idle in transaction')")
            if q.fetchone()!=(0,):raise legacy_hold('pg_metadata', 'otheractive PG transaction')
            if after:
                q.execute('SELECT oid FROM pg_namespace WHERE nspname=ANY(%s)',([e['name'] for e in receipt['temporary_schemas']],))
                if q.fetchall():raise legacy_hold('pg_metadata', 'new temporaryschemas remain')
                q.execute("SELECT oid,nspowner=(SELECT oid FROM pg_roles WHERE rolname=current_user),obj_description(oid,'pg_namespace') FROM pg_namespace WHERE nspname=%s",(p['previous_schema'],))
                if q.fetchone()!=(receipt['publication']['previous_schema_oid'],True,'elp-stage2-owned'):raise legacy_hold('pg_metadata', 'new retainedprev identity mismatch')
            else:
                q.execute('SELECT oid FROM pg_namespace WHERE nspname=%s',(p['previous_schema'],))
                if q.fetchone() is not None:raise legacy_hold('pg_metadata', 'previousschema collision')
            for saved in p['retained_previous']:
                q.execute("SELECT oid,nspowner=(SELECT oid FROM pg_roles WHERE rolname=current_user),obj_description(oid,'pg_namespace') FROM pg_namespace WHERE nspname=%s",(saved['name'],))
                if q.fetchone()!=(saved['oid'],True,'elp-stage2-owned'):raise legacy_hold('pg_metadata', 'completed previous changed')
            return a

def preflight(p,helper):
    """새run 충돌·공개baseline·동시실행·최신예산을 데이터 처리 전에 확인한다."""
    helper['no_other_data_process']()
    for process in Path('/proc').iterdir():
        if not process.name.isdigit() or int(process.name)==os.getpid():continue
        try:argv=(process/'cmdline').read_bytes().split(b'\0')
        except (FileNotFoundError,ProcessLookupError,PermissionError):continue
        if any(str(K/name).encode() in argv for name in ['run-stage3-integrated-day-005.py','run-stage3-airflow-day-006.py','run-stage3-scheduler-day-007.py','run-stage3-scheduler-bootstrap-008.py','run-stage3-memory-scheduler-009.py','run-stage3-stream-scheduler-010.py',Path(__file__).name]) or str(CONTROLLER).encode() in argv:raise legacy_hold('preflight', 'another integratedday process')
    if RUN_OUTPUT.exists() or Path(p['airflow_home']).exists():raise legacy_hold('preflight', 'dayoutput/metadata collision')
    # 소모된007은 불변 실패근거로만 참조하며 출력/허가를 채택하지 않는다.
    if digest(p['prior_007_failure'])!=p['prior_007_failure_sha256']:raise legacy_hold('preflight', 'prior007 failure changed')
    prior=json.loads(Path(p['prior_007_failure']).read_text())
    if prior['metadata_counts']!={'dag_run':0,'task_instance':0,'backfill':0} or prior['native_worker_started'] is not False or (H/'outputs/stage3-run/stage3-d20191004-001').exists():raise legacy_hold('preflight', 'prior007 unresolved or dataattempt exists')
    # OOM정본·불명확임시객체는보존한다. 실패한008을재개하거나receipt를덮어쓰지않는다.
    if digest(p['prior_008_OOM'])!=p['prior_008_OOM_sha256']:raise legacy_hold('preflight', 'prior008 OOM evidence changed')
    oom=json.loads(Path(p['prior_008_OOM']).read_text())
    if oom['original_launcher']['exit']!=-9 or oom['retry'] is not False:raise legacy_hold('preflight', 'prior008 unresolved')
    if digest(p['prior_009_OOM'])!=p['prior_009_OOM_sha256']:raise legacy_hold('preflight', 'prior009 OOM evidence changed')
    prior9=json.loads(Path(p['prior_009_OOM']).read_text())
    if prior9['status']!='HOLD_OOM_ALLOWANCE_CONSUMED' or prior9['original_launcher']['exit']!=-9 or prior9['original_launcher']['attempts']!=1 or prior9['retry'] is not False:raise legacy_hold('preflight', 'prior009 unresolved')
    assert_day_order(p)
    if any(digest(x['path'])!=x['sha256'] for x in p['completed_receipts']):raise legacy_hold('preflight', 'completed receipt changed')
    with socket.socket() as probe:
        if probe.connect_ex(('127.0.0.1',p['ephemeral_API_port']))==0:raise legacy_hold('preflight', 'ephemeralAPI port occupied')
    if digest(Path(p['airflow_python']).resolve())!=p['airflow_python_sha256']:raise legacy_hold('preflight', 'Airflow interpreter changed')
    if lake_state(p)!=json.loads(Path(p['lake_baseline']).read_text()):raise legacy_hold('preflight', 'public input/publication baseline changed')
    return pg_metadata(p,helper)

def check_receipt(r,p):
    """D4 첫 게시의 보존식과 고정 dbt/게시/정리 성공을 확인한다."""
    if (r.get('run_id')!=p['day_run_id'] or r.get('status')!='published' or r.get('processed_date')!='2019-10-04' or r.get('range_end_date')!='2019-10-31'):raise legacy_hold('check_receipt', 'D4receipt notsuccessful')
    s=r['silver'];data=s['receipt'];c=data['counts']
    if (s['status']!='published' or c['input']!=1417190 or c['input']!=c['silver']+c['quarantine']+c['retransmission'] or c['retransmission']!=0 or r['copy_rows']!=c['silver']):raise legacy_hold('check_receipt', 'D4 conservation failed')
    if data['quality_gate']['status']!='passed' or data['run_id']!=p['day_run_id'] or data['bronze_run_id']!='stage1-oct-full-001' or data['source_file_id']!=p['source_file_id']:raise legacy_hold('check_receipt', 'D4 quality/identity failed')
    if any(data['datasets'][n]['status']!='published' or data['datasets'][n]['verified'] is not True for n in ['silver_events','quarantine_silver']):raise legacy_hold('check_receipt', 'D4 datasetpublication failed')
    if r['cleanup']['status']!='removed' or len(r['temporary_schemas'])!=4:raise legacy_hold('check_receipt', 'D4 cleanup incomplete')
    if r['previous_schema']!=p['previous_schema'] or r['publication']['status']!='published' or r['publication'].get('post_commit_error_type') or r['publication']['previous_identity_confirmed'] is not True:raise legacy_hold('check_receipt', 'D4 publication incomplete')
    if any(r['dbt'][c]['passed'] is not True for c in ['run','test']):raise legacy_hold('check_receipt', 'D4 dbt gate failed')
    # BOOL 게이트만으로 수락하지 않고 원 자식 종료와 필수14모델/85시험을 연결한다.
    if r['candidate_event_rows']!=c['silver']:raise legacy_hold('check_receipt', 'D4 candidate rows mismatch')
    for command,n in [('run',14),('test',85)]:
        e=r['dbt'][command]
        if e['summary']!={'PASS':n,'WARN':0,'ERROR':0,'SKIP':0,'NO-OP':0,'TOTAL':n} or e['child_reaped'] is not True or e['observed_returncode']!=0:raise legacy_hold('check_receipt', 'D4 dbt original result incomplete')



def postflight(p,helper,r):
    check_receipt(r,p);metadata=pg_metadata(p,helper,after=True,receipt=r);now=lake_state(p);before=json.loads(Path(p['lake_baseline']).read_text())
    if now['active_bronze']!=before['active_bronze'] or now['completed_D2_D3_silver']!=before['completed_D2_D3_silver']:raise legacy_hold('postflight', 'bronze/completed D2 baseline changed')
    for n,m in now['active_silver'].items():
        if m!=r['silver']['receipt']['datasets'][n]['manifest'] or m['version']!=p['day_run_id'] or not set(before['versions'][n])<=set(now['versions'][n]):raise legacy_hold('postflight', 'silverreadback/priorretention mismatch')
    return {'PG_readback':metadata,'oldfailed8schemas_preserved':True,'newtemporary4schemas_absent':True,'newprevious_retained':True,'silveractive_and_oldversions_preserved':True}

def execute_once(p,helper,root):
    """실제 AF runtime 자식 한 개만 기다린다. 실패/미확정 시 재시도하지 않는다."""
    runtime_env=guarded('worker_runtime',worker_runtime_environment,p)
    start=stamp();home=Path(p['airflow_home']);home.mkdir(mode=0o700)
    env=os.environ.copy()
    for name in list(env):
        if name.startswith('AIRFLOW__') or name in ('AIRFLOW_HOME','AIRFLOW_CONFIG','PYTHONPATH','PYTHONHOME'):env.pop(name)
    env.update(AIRFLOW_HOME=str(home),AIRFLOW_CONFIG=str(home/'airflow.cfg'),AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='sqlite:///'+str(home/'airflow.db'),AIRFLOW__CORE__LOAD_EXAMPLES='False',AIRFLOW__API__HOST='127.0.0.1',ELP_STAGE3_DAILY_INPUTS_JSON=json.dumps(p['daily_inputs']),PYTHONDONTWRITEBYTECODE='1',TMPDIR=str(H/'cache/scratch'))
    env.update(runtime_env)
    env.update(AIRFLOW__CORE__EXECUTOR='LocalExecutor',AIRFLOW__CORE__PARALLELISM='1',AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG='1',AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES='1',AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE='False',AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK='False',AIRFLOW__CORE__EXECUTION_API_SERVER_URL='http://127.0.0.1:'+str(p['ephemeral_API_port'])+'/execution/',AIRFLOW__API__BASE_URL='http://127.0.0.1:'+str(p['ephemeral_API_port']),AIRFLOW__API_AUTH__JWT_SECRET=secrets.token_urlsafe(48),AIRFLOW__API__SECRET_KEY=secrets.token_urlsafe(48))
    with (home/'taskrunner.private.log').open('xb') as log:
        child=subprocess.Popen(p['airflow_argv'],env=env,stdout=log,stderr=subprocess.STDOUT);rc=child.wait()
    report={'start_UTC':start,'end_UTC':stamp(),'airflow_child_PID':child.pid,'child_reaped':True,'worker_exit_code':rc,'day_run_id':p['day_run_id'],'status':'hold','retry':False}
    rp=RUN_OUTPUT/'receipt.json'
    if rp.exists():report['receipt_sha256']=digest(rp)
    if rc!=0:
        # readonly 자식 → scheduler 결과 → 최상위 결과까지 고정 사유를 유지한다.
        failure=Hold('SCHEDULER_CHILD_FAILED','execute_once')
        try:
            path=home/'013-terminal-hold.json'
            if not path.exists():path=home/'scheduler-result.json'
            task=json.loads(path.read_text())
            decoded=decode_readonly(1,json.dumps(task))
            failure=Hold(decoded['reason_code'],decoded['stage'])
        except Exception:pass
        report.update(hold_record(failure))
    if rc==0:
        task=json.loads((home/'scheduler-result.json').read_text())
        if task['dagrun_state']!='success' or task['run_type']!='backfill' or task['processed_date']!='2019-10-04' or task['ordinary_schedule_disabled'] is not True or task['owned_components_reaped'] is not True or task['tasks']!=[{'task_id':'run_day','state':'success','try_number':1}]:raise legacy_hold('execute_once', 'realTaskRunner failed')
        r=json.loads(rp.read_text());report['readback']=postflight(p,helper,r);report['Scheduler']=task;report['status']='published_via_scheduler_and_confirmed'
    return report



def assert_empty_bootstrap(counts):
    """failed 호환옵션은 기존실행이 전혀 없는 첫구간에서만 허용하며 재실행 권한으로 쓰지 않는다."""
    expected={'dag_run':0,'task_instance':0,'backfill':0}
    if counts!=expected or any(type(v) is not int for v in counts.values()):raise legacy_hold('assert_empty_bootstrap', 'bootstrap metadata must be exactly empty')

def taskrunner_child(p):
    """실제 scheduler를 통해 명시 D4 backfill 1건만 처리하고 소유 프로세스를 회수한다."""
    exact_authority(p);validate_claim(p)
    # Airflow 설정 import 및 모든 자식 생성 전에 같은 핀을 재확인해 전달한다.
    os.environ.update(guarded('worker_runtime',worker_runtime_environment,p))
    os.environ.pop('PYTHONHOME',None)
    claim=json.loads(CLAIM.read_text())
    save_new(Path(p['airflow_home'])/'013-scheduler-owner.json',{'pid':os.getpid(),'parent_pid':os.getppid(),'packet_sha256':digest(PACKET)})
    if claim['pid']!=os.getppid() or claim['packet_sha256']!=digest(PACKET):raise legacy_hold('taskrunner_child', 'missingliveparent')
    if digest(p['cgroup_guard_controller'])!=p['cgroup_guard_sha256']:raise legacy_hold('taskrunner_child', 'cgroupguard changed')
    enforce_budget(p)
    if not Path('/proc/self/cgroup').read_text().strip().endswith('/elp-stage3-stream-scheduler-013.scope'):raise legacy_hold('taskrunner_child', 'wrong scheduler cgroup')
    root=Path(p['source_archive']);binding=json.loads(safe_bytes(p['binding']))
    if (digest(p['binding'])!=p['binding_sha256'] or len(binding['file_sha256'])!=p['source_files']
            or any(inventory_digest(p,root,n,v)!=v for n,v in binding['file_sha256'].items())):raise legacy_hold('taskrunner_child', 'scheduler source changed')
    import importlib.metadata as metadata
    if any(metadata.version(n)!=v for n,v in p['airflow_versions'].items()):raise legacy_hold('taskrunner_child', 'AFversion changed')
    from airflow.configuration import conf
    if conf.getboolean('scheduler','use_job_schedule') is not False:raise legacy_hold('taskrunner_child', 'ordinaryschedule must be disabled')
    home=Path(p['airflow_home']);children=[];logs=[];child_roles=[]
    def command(args,name):
        log=(home/name).open('xb');logs.append(log)
        c=subprocess.Popen([sys.executable,'-I','-B','-m','airflow',*args],stdout=log,stderr=subprocess.STDOUT);children.append(c);child_roles.append(name);return c
    init=command(['db','migrate'],'metadata-init.private.log')
    if init.wait()!=0:raise legacy_hold('taskrunner_child', 'metadata migration failed')
    from airflow.models.dag import DagModel
    from airflow.models.dagrun import DagRun
    from airflow.models.serialized_dag import SerializedDagModel
    from airflow.utils.session import create_session
    from sqlalchemy import select,func
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.backfill import Backfill,_validate_backfill_params,ReprocessBehavior
    def runs():
        with create_session() as s:
            result=[]
            for dr in s.scalars(select(DagRun).order_by(DagRun.logical_date)):
                tasks=[{'task_id':t.task_id,'state':str(t.state),'try_number':t.try_number} for t in dr.get_task_instances(session=s)]
                result.append({'dag_id':dr.dag_id,'state':str(dr.state),'type':str(dr.run_type),'start':dr.data_interval_start.isoformat(),'end':dr.data_interval_end.isoformat(),'backfill_id':dr.backfill_id,'tasks':tasks})
            return result
    def exact(rows):
        return len(rows)==1 and rows[0]['dag_id']=='daily_batch' and rows[0]['type']=='backfill' and rows[0]['start']=='2019-10-04T00:00:00+00:00' and rows[0]['end']=='2019-10-05T00:00:00+00:00' and rows[0]['backfill_id'] is not None
    def empty_metadata():
        # 新規HOMEでも作成直後とbackfill直前に全履歴を検査し、既存失敗/成功DRの採用を拒否する。
        with create_session() as s:
            counts={name:s.scalar(select(func.count()).select_from(model)) for name,model in [('dag_run',DagRun),('task_instance',TaskInstance),('backfill',Backfill)]}
        assert_empty_bootstrap(counts)
    api=processor=scheduler=None;result={'status':'hold','ordinary_schedule_disabled':True}
    try:
        empty_metadata()
        api=command(['api-server','--host','127.0.0.1','--port',str(p['ephemeral_API_port']),'--workers','1'],'api.private.log')
        deadline=time.monotonic()+90
        while True:
            try:
                with urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://127.0.0.1:'+str(p['ephemeral_API_port'])+'/',timeout=2) as r:
                    if r.status==200:break
            except OSError:pass
            if api.poll() is not None or time.monotonic()>deadline:raise legacy_hold('taskrunner_child', 'ephemeral API startup failed')
            time.sleep(1)
        # HTTP200을 소유 증거로 쓰지 않는다. loopback LISTEN 소켓이 새 API PID에 속해야 한다.
        listening={line.split()[9] for line in Path('/proc/net/tcp').read_text().splitlines()[1:] if line.split()[1]=='0100007F:'+format(p['ephemeral_API_port'],'04X') and line.split()[3]=='0A'}
        owned={os.readlink(fd)[8:-1] for fd in Path('/proc',str(api.pid),'fd').iterdir() if os.readlink(fd).startswith('socket:[')} if api.poll() is None else set()
        if len(listening)!=1 or not listening<=owned:raise legacy_hold('taskrunner_child', 'API loopback socket owner mismatch')
        processor=command(['dag-processor'],'processor.private.log');deadline=time.monotonic()+120
        while True:
            with create_session() as s:
                found=s.get(DagModel,'daily_batch');serialized=s.scalar(SerializedDagModel.latest_item_select_object('daily_batch'))
                ready=found is not None and not found.has_import_errors and serialized is not None
            if ready:break
            if processor.poll() is not None or time.monotonic()>deadline:raise legacy_hold('taskrunner_child', 'DAG registration failed')
            time.sleep(1)
        # 일반 스케줄 생성은 끈 채 CLI가 D4 한 건만 생성하도록 한다. 기존 날짜 성공행을 조작하지 않는다.
        args=p['backfill_argv']
        if args[args.index('--reprocess-behavior')+1]!='failed' or '--run-backwards' in args:raise legacy_hold('taskrunner_child', 'bootstrap mode/direction mismatch')
        with create_session() as s:
            sd=s.scalar(SerializedDagModel.latest_item_select_object('daily_batch')).dag
            if not any(task.depends_on_past for task in sd.tasks):raise legacy_hold('taskrunner_child', 'past dependency must remain enabled')
            when=datetime(2019,10,4,tzinfo=timezone.utc)
            _validate_backfill_params(sd,False,when,when,ReprocessBehavior.FAILED,{'daily_inputs':p['daily_inputs']})
        # 최초create 호출 바로 직전에 전체metadata가 아직0인지 다시 확인한다.
        readonly=subprocess.run([p['worker_python'],'-I','-B',__file__,'--metadata-only'],capture_output=True,text=True)
        # 원예외/SQL/stdout 전체를 복사하지 않고 자식의 고정 사유만 보존한다.
        observed=decode_readonly(readonly.returncode, readonly.stdout)
        if readonly.returncode!=0:
            failure=Hold(observed['reason_code'],observed['stage'])
            write_hold(home,failure)
            raise failure
        result['pre_backfill_readonly']=observed
        empty_metadata()
        fresh_admission(p, validate_worker_readonly_admission(p, observed))
        backfill=command(args,'backfill.private.log')
        if backfill.wait()!=0:raise legacy_hold('taskrunner_child', 'singlebackfill creation failed')
        if not exact(runs()):raise legacy_hold('taskrunner_child', 'backfill range mismatch before scheduler')
        with create_session() as s:
            model=s.get(DagModel,'daily_batch');model.is_paused=False;s.commit()
        scheduler=command(['scheduler','--skip-serve-logs'],'scheduler.private.log')
        while True:
            rows=runs()
            if not exact(rows):raise legacy_hold('taskrunner_child', 'unexpected scheduled date')
            row=rows[0]
            if row['state'] in ('success','failed'):break
            if any(t['try_number']>1 or t['state']=='up_for_retry' for t in row['tasks']):raise legacy_hold('taskrunner_child', 'retry forbidden')
            if any(c.poll() is not None for c in (api,processor,scheduler)):raise legacy_hold('taskrunner_child', 'AF component exited')
            time.sleep(1)
        result.update(dagrun_state=row['state'],run_type=row['type'],processed_date='2019-10-04',tasks=row['tasks'],native_worker=True,scheduler_daemon=True,monthcatchup=False,scheduled_runs=rows)
    except BaseException as error:
        # 정리 경로가 실행되기 전에 정확한 실패 사유를 소유 결과에 결속한다.
        failure=error if isinstance(error,Hold) else Hold('UNEXPECTED_SCHEDULER','scheduler')
        result.update(hold_record(failure))
        write_hold(home,failure)
        # 후속 정리 실패가 발생해도 최초 실패의 별도 증거는 덮어쓰지 않는다.
        save_new(home/'013-terminal-hold.json',hold_record(failure))
        raise
    finally:
        with create_session() as s:
            model=s.get(DagModel,'daily_batch')
            if model is not None:model.is_paused=True;s.commit()
        # 실행 중인 태스크를 강제 종료하지 않는다. 소유 구성요소에만 정상 종료를 요청한다.
        while any(t['state'] in ('running','queued','restarting','deferred') for row in runs() for t in row['tasks']):time.sleep(1)
        for c in (scheduler,processor,api):
            if c is not None and c.poll() is None:c.send_signal(signal.SIGTERM)
            if c is not None:c.wait()
        for log in logs:log.close()
        result['owned_components_reaped']=True;result['component_exits']=[{'role':role,'PID':c.pid,'exit':c.returncode} for role,c in zip(child_roles,children)];save_new(home/'scheduler-result.json',result)
    return 0 if result.get('dagrun_state')=='success' and result.get('tasks')==[{'task_id':'run_day','state':'success','try_number':1}] else 1





LEGACY_REASONS = {('load_helpers', 'guard helper pin mismatch'): 'S3_011_LOAD_HELPERS_001',
 ('load_helpers', 'source inventory identity mismatch'): 'S3_011_LOAD_HELPERS_002',
 ('load_helpers', 'memory overlay provenance changed'): 'S3_011_LOAD_HELPERS_003',
 ('load_helpers', 'generated SQL/typedparams changed'): 'S3_011_LOAD_HELPERS_004',
 ('load_helpers', 'integration binding mismatch'): 'S3_011_LOAD_HELPERS_005',
 ('exact_authority', 'new exact integratedday authority required'): 'S3_011_EXACT_AUTHORITY_006',
 ('exact_authority', 'exclusive integratedday intent required'): 'S3_011_EXACT_AUTHORITY_007',
 ('exact_authority', 'controller pin mismatch'): 'S3_011_EXACT_AUTHORITY_008',
 ('lake_state', 'activebronze missing'): 'S3_011_LAKE_STATE_009',
 ('assert_day_order', 'day order evidence pin mismatch'): 'S3_011_ASSERT_DAY_ORDER_010',
 ('assert_day_order', 'completed day sequence/layout mismatch'): 'S3_011_ASSERT_DAY_ORDER_011',
 ('assert_day_order', 'ordered receipt pin mismatch'): 'S3_011_ASSERT_DAY_ORDER_012',
 ('assert_day_order', 'previous DW day unpublished'): 'S3_011_ASSERT_DAY_ORDER_013',
 ('assert_day_order', 'ordered receipt input mismatch'): 'S3_011_ASSERT_DAY_ORDER_014',
 ('assert_day_order', 'D1 registry birth/layout mismatch'): 'S3_011_ASSERT_DAY_ORDER_015',
 ('assert_day_order', 'ordered publication identity mismatch'): 'S3_011_ASSERT_DAY_ORDER_016',
 ('pg_metadata', 'integratedday C1 budget HOLD'): 'S3_011_PG_METADATA_017',
 ('pg_metadata', 'registered layout changed'): 'S3_011_PG_METADATA_018',
 ('pg_metadata', 'preservedsource definitions changed'): 'S3_011_PG_METADATA_019',
 ('pg_metadata', 'failednamespace preservation changed'): 'S3_011_PG_METADATA_020',
 ('pg_metadata', 'failedrelations changed'): 'S3_011_PG_METADATA_021',
 ('pg_metadata', 'otheractive PG transaction'): 'S3_011_PG_METADATA_022',
 ('pg_metadata', 'new temporaryschemas remain'): 'S3_011_PG_METADATA_023',
 ('pg_metadata', 'new retainedprev identity mismatch'): 'S3_011_PG_METADATA_024',
 ('pg_metadata', 'previousschema collision'): 'S3_011_PG_METADATA_025',
 ('pg_metadata', 'completed previous changed'): 'S3_011_PG_METADATA_026',
 ('preflight', 'dayoutput/metadata collision'): 'S3_011_PREFLIGHT_027',
 ('preflight', 'prior007 failure changed'): 'S3_011_PREFLIGHT_028',
 ('preflight', 'prior007 unresolved or dataattempt exists'): 'S3_011_PREFLIGHT_029',
 ('preflight', 'prior008 OOM evidence changed'): 'S3_011_PREFLIGHT_030',
 ('preflight', 'prior008 unresolved'): 'S3_011_PREFLIGHT_031',
 ('preflight', 'prior009 OOM evidence changed'): 'S3_011_PREFLIGHT_032',
 ('preflight', 'prior009 unresolved'): 'S3_011_PREFLIGHT_033',
 ('preflight', 'completed receipt changed'): 'S3_011_PREFLIGHT_034',
 ('preflight', 'Airflow interpreter changed'): 'S3_011_PREFLIGHT_035',
 ('preflight', 'public input/publication baseline changed'): 'S3_011_PREFLIGHT_036',
 ('preflight', 'another integratedday process'): 'S3_011_PREFLIGHT_037',
 ('preflight', 'ephemeralAPI port occupied'): 'S3_011_PREFLIGHT_038',
 ('check_receipt', 'D4receipt notsuccessful'): 'S3_011_CHECK_RECEIPT_039',
 ('check_receipt', 'D4 conservation failed'): 'S3_011_CHECK_RECEIPT_040',
 ('check_receipt', 'D4 quality/identity failed'): 'S3_011_CHECK_RECEIPT_041',
 ('check_receipt', 'D4 datasetpublication failed'): 'S3_011_CHECK_RECEIPT_042',
 ('check_receipt', 'D4 cleanup incomplete'): 'S3_011_CHECK_RECEIPT_043',
 ('check_receipt', 'D4 publication incomplete'): 'S3_011_CHECK_RECEIPT_044',
 ('check_receipt', 'D4 dbt gate failed'): 'S3_011_CHECK_RECEIPT_045',
 ('check_receipt', 'D4 candidate rows mismatch'): 'S3_011_CHECK_RECEIPT_046',
 ('check_receipt', 'D4 dbt original result incomplete'): 'S3_011_CHECK_RECEIPT_047',
 ('postflight', 'bronze/completed D2 baseline changed'): 'S3_011_POSTFLIGHT_048',
 ('postflight', 'silverreadback/priorretention mismatch'): 'S3_011_POSTFLIGHT_049',
 ('execute_once', 'realTaskRunner failed'): 'S3_011_EXECUTE_ONCE_050',
 ('assert_empty_bootstrap', 'bootstrap metadata must be exactly empty'): 'S3_011_ASSERT_EMPTY_BOOTSTRAP_051',
 ('taskrunner_child', 'missingliveparent'): 'S3_011_TASKRUNNER_CHILD_052',
 ('taskrunner_child', 'cgroupguard changed'): 'S3_011_TASKRUNNER_CHILD_053',
 ('taskrunner_child', 'wrong scheduler cgroup'): 'S3_011_TASKRUNNER_CHILD_054',
 ('taskrunner_child', 'scheduler source changed'): 'S3_011_TASKRUNNER_CHILD_055',
 ('taskrunner_child', 'AFversion changed'): 'S3_011_TASKRUNNER_CHILD_056',
 ('taskrunner_child', 'ordinaryschedule must be disabled'): 'S3_011_TASKRUNNER_CHILD_057',
 ('taskrunner_child', 'metadata migration failed'): 'S3_011_TASKRUNNER_CHILD_058',
 ('taskrunner_child', 'API loopback socket owner mismatch'): 'S3_011_TASKRUNNER_CHILD_059',
 ('taskrunner_child', 'bootstrap mode/direction mismatch'): 'S3_011_TASKRUNNER_CHILD_060',
 ('taskrunner_child', 'pre-backfill readonly guard failed'): 'S3_011_TASKRUNNER_CHILD_061',
 ('taskrunner_child', 'singlebackfill creation failed'): 'S3_011_TASKRUNNER_CHILD_062',
 ('taskrunner_child', 'backfill range mismatch before scheduler'): 'S3_011_TASKRUNNER_CHILD_063',
 ('taskrunner_child', 'ephemeral API startup failed'): 'S3_011_TASKRUNNER_CHILD_064',
 ('taskrunner_child', 'DAG registration failed'): 'S3_011_TASKRUNNER_CHILD_065',
 ('taskrunner_child', 'past dependency must remain enabled'): 'S3_011_TASKRUNNER_CHILD_066',
 ('taskrunner_child', 'unexpected scheduled date'): 'S3_011_TASKRUNNER_CHILD_067',
 ('taskrunner_child', 'retry forbidden'): 'S3_011_TASKRUNNER_CHILD_068',
 ('taskrunner_child', 'AF component exited'): 'S3_011_TASKRUNNER_CHILD_069'}

POLICY_SHA='782396c2fa13488d21167659dcc943ee668772161608889633fcf61cc9b743b6'
POLICY_PATH=K/('policies/PR68-stage3_resource_guard-'+POLICY_SHA+'.py')

class Hold(RuntimeError):
    """외부 문자열을 공개하지 않는 고정 실패 식별자다."""
    def __init__(self, reason_code, stage):
        self.reason_code=reason_code;self.stage=stage
        super().__init__(reason_code)

def legacy_hold(stage, message):
    return Hold(LEGACY_REASONS[(stage,message)],stage)

def hold_record(error):
    return {'status':'HOLD','reason_code':error.reason_code,'stage':error.stage,'retry':False}

def write_hold(home,error):
    """새 소유 HOME 안에서 배타 생성하며 원예외나 명령은 기록하지 않는다."""
    home=Path(home)
    if home.is_symlink() or not home.is_dir():raise Hold('OWNED_LOG_HOME_INVALID','logging')
    save_new(home/('011-hold-'+secrets.token_hex(12)+'.json'),hold_record(error))

def guarded(stage, function, *args, **kwargs):
    """기존 술어 실패는 그대로 전달하고 예상외 실패는 단계만 보존한다."""
    try:return function(*args,**kwargs)
    except Hold:raise
    except Exception:raise Hold('UNEXPECTED_'+stage.upper(),stage) from None

def bound_enforcement(p):
    """새 packet의 상한만 엄격히 받으며 과거 고정 상한을 대입하지 않는다."""
    bound=p.get('enforcement')
    if (not isinstance(bound,dict) or set(bound)!={'cap_bytes','swap_max_bytes','oom_group'}
            or type(bound['cap_bytes']) is not int or not 0<bound['cap_bytes']<=8*1024**3
            or bound['cap_bytes']%(1024**3)!=0
            or type(bound['swap_max_bytes']) is not int or bound['swap_max_bytes']!=0
            or bound['oom_group'] is not True):
        raise Hold('RESOURCE_BOUND_INVALID','resource')
    return dict(bound)

def resource_budget(p, inputs, *, fresh=False):
    """PR68 정본 바이트만 compile/exec하며 공개 계산 API 부재를 거부한다."""
    bound=bound_enforcement(p)
    if p.get('resource_policy_sha256')!=POLICY_SHA:raise Hold('RESOURCE_PIN_MISMATCH','resource')
    raw=safe_bytes(p['resource_policy'])
    if hashlib.sha256(raw).hexdigest()!=POLICY_SHA:raise Hold('RESOURCE_PIN_MISMATCH','resource')
    namespace={'__name__':'stage3_011_pinned_resource','__file__':p['resource_policy']}
    exec(compile(raw,p['resource_policy'],'exec'),namespace)
    api=namespace.get('calculate_execution_budget')
    if not callable(api):raise Hold('RESOURCE_API_MISSING','resource')
    required={'mem_available_bytes','mem_total_bytes','pg_connections','work_mem_bytes','maintenance_work_mem_bytes','separate_service_caps','installation_only'}
    if not isinstance(inputs,dict) or set(inputs)!=required or inputs['pg_connections']!=4 or inputs['installation_only'] is not False or inputs['separate_service_caps']!=[]:
        raise Hold('RESOURCE_INPUT_CONTRACT','resource')
    budget=guarded('resource_api',api,**inputs)
    # 최초 계산은 완전 일치, 직전 계산은 하락만 거부한다. 실제 반환값은 보존한다.
    actual=bound_enforcement({'enforcement':{k:budget.get(k) for k in bound}})
    if fresh:
        if actual['cap_bytes']<bound['cap_bytes']:
            raise Hold('RESOURCE_FRESH_BELOW_BOUND','resource')
    elif actual!=bound:
        raise Hold('RESOURCE_BOUND_MISMATCH','resource')
    return budget

def destinations(p):
    """010의 권한·출력·빈 claim을 새 실행으로 해석하지 않는다."""
    return {'controller':str(CONTROLLER),'packet':str(PACKET),'decision':str(DECISION),
            'intent':str(INTENT),'claim':str(CLAIM),'result':str(RESULT),
            'airflow_home':str(NEW_HOME),'run_output':str(RUN_OUTPUT),'day_run_id':DAY_RUN_ID}

def validate_bindings(p):
    guarded('worker_runtime',worker_runtime_environment,p)
    expected=destinations(p)
    if p.get('destinations')!=expected or p.get('day_run_id')!=DAY_RUN_ID or p.get('airflow_home')!=str(NEW_HOME):
        raise Hold('DESTINATION_BINDING_MISMATCH','binding')
    if p.get('controller_sha256')!=digest(CONTROLLER):raise Hold('CONTROLLER_PIN_MISMATCH','binding')
    if p.get('resource_policy')!=str(POLICY_PATH):raise Hold('RESOURCE_SOURCE_PATH_MISMATCH','binding')
    row={'lake_root':p['lake_root'],'output_dir':str(RUN_OUTPUT),'run_id':DAY_RUN_ID,'range_end_date':'2019-10-31'}
    if p.get('daily_inputs')!={'2019-10-04':row}:raise Hold('DAILY_INPUT_BINDING_MISMATCH','binding')
    worker=['--lake-root',p['lake_root'],'--output-dir',str(RUN_OUTPUT),'--run-id',DAY_RUN_ID,'--processed-date','2019-10-04','--range-end-date','2019-10-31']
    bound=bound_enforcement(p)
    execution=['systemd-run','--user','--scope','--unit=elp-stage3-stream-scheduler-013','-p',f"MemoryMax={bound['cap_bytes']}",'-p','MemorySwapMax=0','-p','OOMPolicy=kill',p['worker_python'],'-I','-B',str(CONTROLLER)]
    airflow=[p['airflow_python'],'-I','-B',str(CONTROLLER),'--scheduler']
    backfill=['backfill','create','--dag-id','daily_batch','--from-date','2019-10-04T00:00:00+00:00','--to-date','2019-10-04T00:00:00+00:00','--max-active-runs','1','--reprocess-behavior','failed','--run-on-latest-version','--dag-run-conf',json.dumps({'daily_inputs':p['daily_inputs']},separators=(',',':'))]
    if p.get('worker_argv')!=worker or p.get('execution_argv')!=execution or p.get('airflow_argv')!=airflow or p.get('backfill_argv')!=backfill:
        raise Hold('ARGV_BINDING_MISMATCH','binding')
    if p.get('retry_enabled') is not False:raise Hold('RETRY_MUST_REMAIN_DISABLED','binding')
    return expected

TEMPLATE_ROOT=H/'paseo-team/dev-lead/stage3-streaming-fixed/repo'
RUNTIME_INVENTORY=K/'S3-011-binding-preparation/runtime-candidates-r2-complete.json'
RUNTIME_INVENTORY_SHA='da209213ff699f3d4df79945596f94260e0d053107c582f8194ac8c04db5d65f'
DAG_OVERLAY=CONTROLLER.parents[1]/'dags/daily_batch.py'

def validate_dag_overlay(p):
    """새 후보의 정확 DAG만 허용하며 원본305 inventory는 대체하지 않는다."""
    if p.get('dag_overlay_path')!=str(DAG_OVERLAY) or DAG_OVERLAY.is_symlink():
        raise Hold('DAG_OVERLAY_PATH_MISMATCH','binding')
    raw=safe_bytes(DAG_OVERLAY)
    if p.get('dag_overlay_sha256')!=hashlib.sha256(raw).hexdigest():
        raise Hold('DAG_OVERLAY_PIN_MISMATCH','binding')
    compile(raw,str(DAG_OVERLAY),'exec')
    return DAG_OVERLAY.parent

def worker_runtime_environment(p):
    """기존 선택 메타데이터의 binary/cfg/entrypoint 핀으로만 공개 환경을 만든다."""
    overlay=validate_dag_overlay(p)
    if p.get('source_archive')!=str(TEMPLATE_ROOT):
        raise Hold('WORKER_SOURCE_ROOT_MISMATCH','binding')
    raw=safe_bytes(RUNTIME_INVENTORY)
    if hashlib.sha256(raw).hexdigest()!=RUNTIME_INVENTORY_SHA:
        raise Hold('WORKER_RUNTIME_INVENTORY_MISMATCH','binding')
    selected=next(r for r in json.loads(raw)['candidates'] if r['name']=='stage3-incremental-candidate')
    worker=Path(selected['python_path'])
    if (p.get('worker_python')!=str(worker) or not worker.is_absolute()
            or not worker.is_file() or not worker.stat().st_mode & 0o111
            or str(worker.resolve())!=selected['resolved_binary']
            or digest(worker)!=selected['binary_sha256']
            or digest(Path(selected['venv_path'])/'pyvenv.cfg')!=selected['pyvenv_cfg_sha256']
            or selected['metadata_compatibility']!='LOCK_CLOSURE_MATCH_STATIC_ONLY'
            or selected['missing_or_different']
            or not selected['entrypoint_file_pins']
            or any(row['present'] is not True or digest(row['path'])!=row['sha256'] for row in selected['entrypoint_file_pins'])):
        raise Hold('WORKER_RUNTIME_PIN_MISMATCH','binding')
    if not (TEMPLATE_ROOT/'src').is_dir():raise Hold('WORKER_SOURCE_ROOT_MISSING','binding')
    return {'ELP_STAGE3_WORKER_PYTHON':str(worker),
            'ELP_STAGE3_WORKER_SOURCE_ROOT':str(TEMPLATE_ROOT),
            'AIRFLOW__CORE__DAGS_FOLDER':str(overlay)}


def validate_helper_runtime_binding(p):
    """원 소스·메타데이터와 legacy 이력을 보존하고 실제 선택 실행파일 세 핀을 검사한다."""
    path=p.get('helper_runtime_binding');pin=p.get('helper_runtime_binding_sha256')
    if not isinstance(path,str) or not path or not isinstance(pin,str) or not pin:
        raise Hold('HELPER_RUNTIME_METADATA_REQUIRED','binding')
    runtime_path=Path(path)
    if not runtime_path.is_absolute() or not runtime_path.is_file():
        raise Hold('HELPER_RUNTIME_PATH_INVALID','binding')
    raw=safe_bytes(runtime_path)
    if hashlib.sha256(raw).hexdigest()!=pin:
        raise Hold('HELPER_RUNTIME_BINDING_PIN_MISMATCH','binding')
    original_raw=safe_bytes(p['binding'])
    if hashlib.sha256(original_raw).hexdigest()!=p['binding_sha256']:
        raise Hold('HELPER_RUNTIME_ORIGINAL_PIN_MISMATCH','binding')
    original=json.loads(original_raw);binding=json.loads(raw)
    # 실행파일 표 외 모든 기존 필드는 완전 일치해야 하며 새 수식/메타데이터는 받지 않는다.
    if (not isinstance(binding,dict)
            or set(binding)!=set(original)|{'legacy_environment_executables','runtime_roles'}
            or any(binding.get(key)!=value for key,value in original.items() if key!='environment_executables')
            or binding.get('legacy_environment_executables')!=original['environment_executables']):
        raise Hold('HELPER_RUNTIME_PROVENANCE_MISMATCH','binding')
    guarded('worker_runtime',worker_runtime_environment,p)
    worker=Path(p['worker_python'])
    roles={'interpreter':str(worker.resolve()),'worker_python':str(worker),'dbt':str(worker.parent/'dbt')}
    executables=binding.get('environment_executables')
    if (binding.get('runtime_roles')!=roles or not isinstance(executables,dict)
            or set(executables)!=set(roles.values()) or len(executables)!=3):
        raise Hold('HELPER_RUNTIME_SELECTION_MISMATCH','binding')
    # JSON 자체 해시가 맞아도 부재·비실행파일·실바이트 변조는 모두 거부한다.
    for executable,expected in executables.items():
        selected=Path(executable)
        if (not selected.is_file() or not selected.stat().st_mode & 0o111
                or digest(selected)!=expected):
            raise Hold('HELPER_RUNTIME_EXECUTABLE_MISMATCH','binding')
    return runtime_path,binding

TEMPLATE_SHA='28115cb411d3b8a4c24bf3ed7c1535678a54eae2d2f634323c4c8b61e7d74f21'
TEMPLATE_BINDING=K/'S3-stream-scheduler-010-runtime-binding.json'
TEMPLATE_BINDING_SHA='fea67e712473692bd37adc4f422d5fca3b92cde2a724e3fd254c0351ee54d186'
TEMPLATE_SCOPE_PATH=K/'S3-011-template-hash-scope.json'

def template_hash_only(root,relative,pin,binding_path,binding_pin):
    """승인된 공개 template 하나만 기존 핀과 비교하고 바이트는 반환하지 않는다."""
    import stat
    expected={'status':'COORDINATOR_NARROW_TEMPLATE_HASH_ONLY','trusted_root':str(TEMPLATE_ROOT),
              'relative_path':'.env.example','template_sha256':TEMPLATE_SHA,
              'original_binding':str(TEMPLATE_BINDING),'original_binding_sha256':TEMPLATE_BINDING_SHA}
    if (str(root)!=str(TEMPLATE_ROOT) or relative!='.env.example' or pin!=TEMPLATE_SHA
            or str(binding_path)!=str(TEMPLATE_BINDING) or binding_pin!=TEMPLATE_BINDING_SHA):
        raise Hold('TEMPLATE_PATH_OR_PIN_REJECTED','template_hash')
    scope=json.loads(safe_bytes(TEMPLATE_SCOPE_PATH))
    if any(scope.get(key)!=value for key,value in expected.items()):
        raise Hold('TEMPLATE_SCOPE_MISMATCH','template_hash')
    raw_binding=safe_bytes(binding_path)
    if hashlib.sha256(raw_binding).hexdigest()!=TEMPLATE_BINDING_SHA:
        raise Hold('TEMPLATE_BINDING_MISMATCH','template_hash')
    if json.loads(raw_binding)['file_sha256'].get(relative)!=TEMPLATE_SHA:
        raise Hold('TEMPLATE_BINDING_MISMATCH','template_hash')
    directory=file_fd=None
    try:
        # 루트부터 각 디렉터리를 nofollow FD로 열어 부모/최종 링크와 경로 탈출을 거부한다.
        directory=os.open('/',os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        for part in TEMPLATE_ROOT.parts[1:]:
            if part in ('','..','.'):raise Hold('TEMPLATE_PATH_OR_PIN_REJECTED','template_hash')
            next_fd=os.open(part,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=directory)
            os.close(directory);directory=next_fd
        file_fd=os.open(relative,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
        if not stat.S_ISREG(os.fstat(file_fd).st_mode):
            raise Hold('TEMPLATE_NOT_REGULAR','template_hash')
        digestor=hashlib.sha256()
        while True:
            chunk=os.read(file_fd,65536)
            if not chunk:break
            digestor.update(chunk)
        observed=digestor.hexdigest()
    except OSError:
        raise Hold('TEMPLATE_PATH_NOT_REGULAR_OR_LINK','template_hash') from None
    finally:
        if file_fd is not None:os.close(file_fd)
        if directory is not None:os.close(directory)
    if observed!=TEMPLATE_SHA:raise Hold('TEMPLATE_HASH_MISMATCH','template_hash')
    return {'sha256':observed,'match':True}

def inventory_digest(p, root, name, pin):
    """공개 template 한 항목만 기존 exact 해시 경계로 보내며 나머지는 일반 보호를 유지한다."""
    if name=='.env.example':
        return template_hash_only(root,name,pin,p['binding'],p['binding_sha256'])['sha256']
    return digest(root/name)

def prepare_check(p):
    """파일 바이트·API·인자·목적지만 검사하고 PG/.env/runpy/native는 호출하지 않는다."""
    guarded('helper_runtime',validate_helper_runtime_binding,p)
    guarded('binding',validate_bindings,p)
    root=Path(p['source_archive']);binding=json.loads(safe_bytes(p['binding']))
    if digest(p['binding'])!=p['binding_sha256'] or len(binding['file_sha256'])!=p['source_files']:
        raise Hold('SOURCE_INVENTORY_MISMATCH','prepare')
    template_hash=None
    for name,pin in binding['file_sha256'].items():
        # 일반 safe_bytes 금지는 유지하며 이 항목도 제외하지 않고 해시 전용으로 검증한다.
        if name=='.env.example':
            template_hash=guarded('template_hash',template_hash_only,root,name,pin,p['binding'],p['binding_sha256'])
            continue
        path=root/name
        if Path(name).is_absolute() or '..' in Path(name).parts or any(part.startswith('.env') for part in Path(name).parts) or not path.resolve().is_relative_to(root.resolve()):
            raise Hold('SOURCE_PATH_REJECTED','prepare')
        raw=safe_bytes(path)
        if hashlib.sha256(raw).hexdigest()!=pin:raise Hold('SOURCE_BYTES_MISMATCH','prepare')
        if path.suffix=='.py':compile(raw,str(path),'exec')
    # 원 helper는 바이트만 검증한다. 실행 및 SQL 생성은 실제 권한 경로에만 있다.
    for name in ('guard_helper','SQL_bundle','input_definitions','lake_baseline','memory_handoff','stream_handoff','Git_delivery','day_order_evidence','cgroup_guard_controller'):
        pin_key='cgroup_guard_sha256' if name=='cgroup_guard_controller' else name+'_sha256'
        if digest(p[name])!=p[pin_key]:raise Hold('PREPARE_DEPENDENCY_PIN_MISMATCH','prepare')
    budget=guarded('resource',resource_budget,p,p['resource_inputs'])
    return {'status':'PREPARED_NOT_AUTHORIZED','actual_execution':False,'source_files':len(binding['file_sha256']),'template_hash':template_hash,'resource_budget':budget,'destinations':destinations(p)}

def exact_authority(p):
    """최신 정확 결정은 전체 새 목적지와 정책/강제 상한까지 결속해야 한다."""
    guarded('binding',validate_bindings,p)
    if not DECISION.is_file() or not INTENT.is_file():raise Hold('FRESH_EXACT_AUTHORITY_REQUIRED','authority')
    d=guarded('decision',lambda:json.loads(DECISION.read_text()))
    i=guarded('intent',lambda:json.loads(INTENT.read_text()))
    for field,value in {'destinations':destinations(p),'resource_policy_sha256':POLICY_SHA,'enforcement':bound_enforcement(p),'resource_inputs':p['resource_inputs'],'airflow_argv':p['airflow_argv'],'backfill_argv':p['backfill_argv'],'retry_enabled':False}.items():
        if d.get(field)!=value or i.get(field)!=value:raise Hold('FRESH_AUTHORITY_BINDING_MISMATCH','authority')
    guarded('authority',legacy_exact_authority,p)

def validate_claim(p,*,metadata=False):
    """현재 부모 PID와 모든 새 목적지가 일치하는 실제 claim만 받는다."""
    c=guarded('claim',lambda:json.loads(CLAIM.read_text()))
    parent=os.getppid()
    if metadata:
        owner=guarded('claim',lambda:json.loads((Path(p['airflow_home'])/'013-scheduler-owner.json').read_text()))
        if owner.get('pid')!=parent or owner.get('packet_sha256')!=digest(PACKET):
            raise Hold('FRESH_SCHEDULER_PARENT_REQUIRED','claim')
        parent=owner.get('parent_pid')
    if type(parent) is not int or parent<=0 or c.get('pid')!=parent or c.get('packet_sha256')!=digest(PACKET) or c.get('destinations')!=destinations(p) or c.get('decision_sha256')!=digest(DECISION):
        raise Hold('FRESH_LIVE_CLAIM_REQUIRED','claim')

def readonly_check(p,helper):
    """기존 metadata-only의 순서와 predicate를 유지한다."""
    order=guarded('assert_day_order',assert_day_order,p)
    if RUN_OUTPUT.exists() or guarded('lake_state',lake_state,p)!=json.loads(Path(p['lake_baseline']).read_text()):
        raise Hold('D4_UNPUBLISHED_BASELINE_REQUIRED','metadata_only')
    admission=guarded('pg_metadata',pg_metadata,p,helper)
    return {'DW_day_order':order,'admission':admission,'D4_publication_absent':True,'payload_reads':0,'writes':0,
            'packet_sha256':digest(PACKET),'decision_sha256':digest(DECISION)}

def decode_readonly(returncode,stdout):
    """자식의 고정 code/stage만 상위 HOLD까지 전달한다."""
    value=guarded('readonly_protocol',json.loads,stdout)
    if returncode:
        allowed={(reason,stage) for (stage,_),reason in LEGACY_REASONS.items()}
        allowed|={('D4_UNPUBLISHED_BASELINE_REQUIRED','metadata_only')}
        allowed|={('WORKER_READONLY_ADMISSION_INVALID','pre_backfill')}
        allowed|={('UNEXPECTED_'+s.upper(),s) for s in ('assert_day_order','lake_state','pg_metadata','metadata_only','load_helpers','verify_source','generate_bundle','helper_admission','statistics_target','relation_snapshot')}
        if not isinstance(value,dict) or (value.get('reason_code'),value.get('stage')) not in allowed:
            raise Hold('READONLY_PROTOCOL_INVALID','pre_backfill')
        return hold_record(Hold(value['reason_code'],value['stage']))
    if not isinstance(value,dict) or value.get('D4_publication_absent') is not True:
        raise Hold('READONLY_PROTOCOL_INVALID','pre_backfill')
    return value

def validate_worker_readonly_admission(p,observed):
    """현재 핀의 worker 관측만 받아 PG/builder 없이 자원 재검사로 전달한다."""
    try:
        bound=bound_enforcement(p)
        if (not isinstance(observed,dict)
                or observed.get('packet_sha256')!=digest(PACKET)
                or observed.get('decision_sha256')!=digest(DECISION)
                or observed.get('D4_publication_absent') is not True
                or any(type(observed.get(k)) is not int or observed[k]!=0 for k in ('payload_reads','writes'))):
            raise ValueError
        admission=observed['admission']
        if not isinstance(admission,dict):raise ValueError
        # JSON 관측의 baseline 비교에서도 bool/int 및 int/float 치환을 거부한다.
        if json.dumps(admission['PG_memory_settings'],sort_keys=True)!=json.dumps(p['PG_memory_settings'],sort_keys=True):
            raise ValueError
        if (type(admission['N_connections']) is not int or admission['N_connections']!=4
                or type(admission['client_cap']) is not int or admission['client_cap']!=bound['cap_bytes']
                or bound_enforcement({'enforcement':admission['bound_enforcement']})!=bound):
            raise ValueError
        budget=admission['actual_resource_budget']
        if (not isinstance(budget,dict) or type(budget.get('cap_bytes')) is not int
                or budget['cap_bytes']<bound['cap_bytes']):
            raise ValueError
        values={name:(int(value),unit) for name,value,unit in admission['PG_memory_settings']}
        if any(values[name][1]!='kB' for name in ('work_mem','maintenance_work_mem')):raise ValueError
        inputs=admission['resource_inputs']
        required={'mem_available_bytes','mem_total_bytes','pg_connections','work_mem_bytes','maintenance_work_mem_bytes','separate_service_caps','installation_only'}
        if (not isinstance(inputs,dict) or set(inputs)!=required
                or type(inputs['pg_connections']) is not int or inputs['pg_connections']!=4
                or inputs['installation_only'] is not False or inputs['separate_service_caps']!=[]
                or any(type(inputs[k]) is not int or inputs[k]!=values[name][0]*1024
                       for k,name in [('work_mem_bytes','work_mem'),('maintenance_work_mem_bytes','maintenance_work_mem')])):
            raise ValueError
        return admission
    except Exception:
        raise Hold('WORKER_READONLY_ADMISSION_INVALID','pre_backfill') from None

def fresh_admission(p,admission):
    """시작 직전 실제 예산은 bound 이상이어야 하며 강제 상한은 올리지 않는다."""
    bound=bound_enforcement(p)
    memory={}
    for line in Path('/proc/meminfo').read_text().splitlines():
        if line.startswith(('MemAvailable:','MemTotal:')):
            key,value,unit=line.split()
            if unit!='kB':raise Hold('RESOURCE_MEMORY_UNIT','fresh_admission')
            memory[key.rstrip(':')]=int(value)*1024
    if memory['MemAvailable']<3*1024**3:
        raise Hold('RESOURCE_AVAILABLE_BELOW_FLOOR','fresh_admission')
    values={name:(int(value),unit) for name,value,unit in admission['PG_memory_settings']}
    if any(values[name][1]!='kB' for name in ('work_mem','maintenance_work_mem')):
        raise Hold('RESOURCE_PG_UNIT','fresh_admission')
    inputs=dict(mem_available_bytes=memory['MemAvailable'],mem_total_bytes=memory['MemTotal'],pg_connections=4,
                work_mem_bytes=values['work_mem'][0]*1024,maintenance_work_mem_bytes=values['maintenance_work_mem'][0]*1024,
                separate_service_caps=[],installation_only=False)
    budget=guarded('fresh_resource',resource_budget,p,inputs,fresh=True)
    verify_cgroup(bound)
    return budget

def verify_cgroup(budget):
    """결속한 cap/swap/그룹 OOM을 정확한 커널 경계에서 확인한다."""
    rows=Path('/proc/self/cgroup').read_text().splitlines()
    unified=[line[3:] for line in rows if line.startswith('0::')]
    if len(unified)!=1 or not unified[0].endswith('/elp-stage3-stream-scheduler-013.scope'):
        raise Hold('CGROUP_IDENTITY_MISMATCH','enforcement')
    root=Path('/sys/fs/cgroup')/unified[0].lstrip('/')
    expected={'memory.max':str(budget['cap_bytes']),'memory.swap.max':'0','memory.oom.group':'1'}
    if any((root/name).read_text().strip()!=value for name,value in expected.items()):
        raise Hold('CGROUP_ENFORCEMENT_MISMATCH','enforcement')

def enforce_budget(p):
    guarded('resource',resource_budget,p,p['resource_inputs'])
    bound=bound_enforcement(p)
    applied=runpy.run_path(p['cgroup_guard_controller'])['cgroup_limit'](bound['cap_bytes'])
    verify_cgroup(bound)
    return applied

def main():
    global OWN_CLAIM
    a=argparse.ArgumentParser();mode=a.add_mutually_exclusive_group()
    mode.add_argument('--prepare-check',action='store_true');mode.add_argument('--scheduler',action='store_true');mode.add_argument('--metadata-only',action='store_true')
    args=a.parse_args();os.umask(0o077)
    p=guarded('packet',lambda:json.loads(PACKET.read_text()))
    if args.prepare_check:
        print(json.dumps(guarded('prepare',prepare_check,p)));return 0
    # metadata-only 역시 이전010의 허가를 사용하지 않는다.
    exact_authority(p)
    if args.scheduler:return guarded('scheduler',taskrunner_child,p)
    if args.metadata_only:
        validate_claim(p,metadata=True)
        try:
            helper,root=guarded('load_helpers',load_helpers,p)
            os.environ['ELP_STAGE3_EXECUTION_GUARD_JSON']=json.dumps(p['PG_guard_baseline'])
            value=guarded('metadata_only',readonly_check,p,helper)
            print(json.dumps(value));return 0
        except Hold as error:
            write_hold(p['airflow_home'],error);raise
    if CLAIM.exists() or RESULT.exists():raise Hold('EXISTING_ATTEMPT_FORBIDDEN','launch')
    if RUN_OUTPUT.exists() or NEW_HOME.exists():raise Hold('DESTINATION_NOT_FRESH','launch')
    if digest(p['cgroup_guard_controller'])!=p['cgroup_guard_sha256']:raise Hold('CGROUP_SOURCE_PIN_MISMATCH','launch')
    applied=guarded('enforcement',enforce_budget,p)
    group=Path('/proc/self/cgroup').read_text().strip()
    save_new(CLAIM,{'pid':os.getpid(),'UTC':stamp(),'packet_sha256':digest(PACKET),'decision_sha256':digest(DECISION),'destinations':destinations(p),'cgroup':group,'observed':applied,'retry':False});OWN_CLAIM=True
    os.environ['TMPDIR']=str(H/'cache/scratch');os.environ['ELP_STAGE3_EXECUTION_GUARD_JSON']=json.dumps(p['PG_guard_baseline'])
    helper,root=guarded('load_helpers',load_helpers,p)
    admission=guarded('preflight',preflight,p,helper)
    guarded('fresh_admission',fresh_admission,p,admission)
    report=guarded('execute_once',execute_once,p,helper,root);report['admission']=admission;report['destinations']=destinations(p);save_new(RESULT,report)
    return 0 if report['status']=='published_via_scheduler_and_confirmed' else 1

if __name__=='__main__':
    try:raise SystemExit(main())
    except BaseException as error:
        if isinstance(error,SystemExit):raise
        safe=error if isinstance(error,Hold) else Hold('UNEXPECTED_CONTROLLER','controller')
        if OWN_CLAIM and not RESULT.exists():save_new(RESULT,hold_record(safe))
        print(json.dumps(hold_record(safe)));raise SystemExit(1)

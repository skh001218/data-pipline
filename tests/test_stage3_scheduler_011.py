"""011 준비 검사는 합성 파일과 외부 경계 doubles만 사용한다."""
import hashlib
import contextlib
import io
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
POLICY = Path('/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff/policies/PR68-stage3_resource_guard-782396c2fa13488d21167659dcc943ee668772161608889633fcf61cc9b743b6.py')


def controller():
    spec = importlib.util.spec_from_file_location('controller011', ROOT/'scripts/run_stage3_scheduler_011.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def synthetic_packet(c, home):
    # 합성 source와 파일만 만들고 실제 lake/PG/metadata에는 접근하지 않는다.
    source=home/'source';source.mkdir()
    (source/'fixture.py').write_text('value = 1\n')
    binding=home/'binding.json'
    binding.write_text(json.dumps({'file_sha256':{'fixture.py':c.digest(source/'fixture.py')}}))
    dependency=home/'dependency.json';dependency.write_text('{}')
    p=dict(destinations=c.destinations({}),day_run_id=c.DAY_RUN_ID,airflow_home=str(c.NEW_HOME),
           controller_sha256=c.digest(c.CONTROLLER),resource_policy=str(POLICY),resource_policy_sha256=c.POLICY_SHA,
           resource_inputs=dict(mem_available_bytes=10*1024**3,mem_total_bytes=16*1024**3,
             pg_connections=4,work_mem_bytes=0,maintenance_work_mem_bytes=0,separate_service_caps=[],installation_only=False),
           enforcement=dict(c.FROZEN_ENFORCEMENT),lake_root=str(home/'synthetic-lake'),
           worker_python='/synthetic/worker-python',airflow_python='/synthetic/airflow-python',retry_enabled=False,
           source_archive=str(source),binding=str(binding),binding_sha256=c.digest(binding),source_files=1)
    p['daily_inputs']={'2019-10-04':dict(lake_root=p['lake_root'],output_dir=str(c.RUN_OUTPUT),run_id=c.DAY_RUN_ID,range_end_date='2019-10-31')}
    p['worker_argv']=['--lake-root',p['lake_root'],'--output-dir',str(c.RUN_OUTPUT),'--run-id',c.DAY_RUN_ID,'--processed-date','2019-10-04','--range-end-date','2019-10-31']
    p['execution_argv']=['systemd-run','--user','--scope','--unit=elp-stage3-stream-scheduler-011','-p','MemoryMax=4294967296','-p','MemorySwapMax=0','-p','OOMPolicy=kill',p['worker_python'],'-I','-B',str(c.CONTROLLER)]
    p['airflow_argv']=[p['airflow_python'],'-I','-B',str(c.CONTROLLER),'--scheduler']
    p['backfill_argv']=['backfill','create','--dag-id','daily_batch','--from-date','2019-10-04T00:00:00+00:00','--to-date','2019-10-04T00:00:00+00:00','--max-active-runs','1','--reprocess-behavior','failed','--run-on-latest-version','--dag-run-conf',json.dumps({'daily_inputs':p['daily_inputs']},separators=(',',':'))]
    for name in ('guard_helper','SQL_bundle','input_definitions','lake_baseline','memory_handoff','stream_handoff','Git_delivery','day_order_evidence','cgroup_guard_controller'):
        p[name]=str(dependency)
        p['cgroup_guard_sha256' if name=='cgroup_guard_controller' else name+'_sha256']=c.digest(dependency)
    return p


class ControllerTests(unittest.TestCase):
    def setUp(self):
        self.c = controller()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name)

    def test_real_policy_bytes_api_and_missing_api(self):
        c = self.c
        inputs = dict(mem_available_bytes=10*1024**3, mem_total_bytes=16*1024**3,
                      pg_connections=4, work_mem_bytes=0, maintenance_work_mem_bytes=0,
                      separate_service_caps=[], installation_only=False)
        p = dict(resource_policy=str(POLICY), resource_policy_sha256=c.POLICY_SHA,
                 resource_inputs=inputs, enforcement=c.FROZEN_ENFORCEMENT)
        self.assertEqual(c.resource_budget(p, inputs)['cap_bytes'], 4*1024**3)
        fake = self.home/'missing.py'
        fake.write_text('def check_execution_resources(): return {}\n')
        with patch.object(c, 'POLICY_SHA', hashlib.sha256(fake.read_bytes()).hexdigest()):
            p.update(resource_policy=str(fake), resource_policy_sha256=c.POLICY_SHA)
            with self.assertRaises(c.Hold) as held:
                c.resource_budget(p, inputs)
        self.assertEqual(held.exception.reason_code, 'RESOURCE_API_MISSING')

    def test_policy_pin_and_frozen_cap_fail_closed(self):
        c = self.c
        inputs = dict(mem_available_bytes=10*1024**3, mem_total_bytes=16*1024**3,
                      pg_connections=4, work_mem_bytes=0, maintenance_work_mem_bytes=0,
                      separate_service_caps=[], installation_only=False)
        p = dict(resource_policy=str(POLICY), resource_policy_sha256='0'*64,
                 resource_inputs=inputs, enforcement=c.FROZEN_ENFORCEMENT)
        with self.assertRaises(c.Hold): c.resource_budget(p, inputs)
        p['resource_policy_sha256'] = c.POLICY_SHA
        inputs['mem_available_bytes'] = 12*1024**3
        with self.assertRaises(c.Hold) as held: c.resource_budget(p, inputs)
        self.assertEqual(held.exception.reason_code, 'RESOURCE_FROZEN_ENFORCEMENT_MISMATCH')

    def test_each_legacy_predicate_has_fixed_safe_code(self):
        c = self.c
        self.assertGreater(len(c.LEGACY_REASONS), 50)
        self.assertEqual(len(set(c.LEGACY_REASONS.values())), len(c.LEGACY_REASONS))
        for (stage, message), reason in c.LEGACY_REASONS.items():
            with self.subTest(stage=stage, reason=reason):
                h = c.legacy_hold(stage, message)
                observed = c.hold_record(h)
                self.assertEqual(observed, dict(status='HOLD', reason_code=reason, stage=stage, retry=False))
                self.assertNotIn(message, json.dumps(observed))
        h = c.Hold('READONLY_UNEXPECTED', 'metadata_only')
        c.write_hold(self.home, h)
        self.assertEqual(json.loads(next(self.home.glob('011-hold-*.json')).read_text()), c.hold_record(h))

    def test_metadata_guards_success_and_failures_propagate(self):
        c = self.c
        p = dict(airflow_home=str(self.home), lake_baseline=str(self.home/'baseline.json'))
        (self.home/'baseline.json').write_text('{}')
        for failed in (None, 'assert_day_order', 'lake_state', 'pg_metadata'):
            with self.subTest(failed=failed), patch.object(c, 'RUN_OUTPUT', self.home/'new-output'), \
                 patch.object(c, 'assert_day_order', return_value={'ok':True}) as order, \
                 patch.object(c, 'lake_state', return_value={}) as lake, \
                 patch.object(c, 'pg_metadata', return_value={'ok':True}) as pg:
                if failed:
                    {'assert_day_order':order, 'lake_state':lake, 'pg_metadata':pg}[failed].side_effect = c.Hold('SYNTHETIC_GUARD', failed)
                    with self.assertRaises(c.Hold) as held: c.readonly_check(p, {})
                    self.assertEqual(held.exception.stage, failed)
                else:
                    self.assertTrue(c.readonly_check(p, {})['D4_publication_absent'])

    def test_prepare_only_and_binding_tamper(self):
        c = self.c
        p = synthetic_packet(c,self.home)
        with patch.object(c.runpy, 'run_path', side_effect=AssertionError('runpy forbidden')), \
             patch.object(c.subprocess, 'Popen', side_effect=AssertionError('native forbidden')):
            result = c.prepare_check(p)
            # 실제 CLI 분기 역시 합성 packet만 읽고 native 경계를 호출하지 않는다.
            packet=self.home/'packet.json'
            with patch.object(c,'PACKET',packet):
                p['destinations']=c.destinations(p)
                packet.write_text(json.dumps(p))
                with patch.object(c.sys,'argv',[str(c.CONTROLLER),'--prepare-check']),contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(c.main(),0)
                self.assertFalse(json.loads(output.getvalue())['actual_execution'])
            p['destinations']=c.destinations(p)
        self.assertFalse(result['actual_execution'])
        self.assertEqual(result['resource_budget']['cap_bytes'], 4*1024**3)
        for key in ('day_run_id', 'airflow_home', 'execution_argv', 'worker_argv', 'daily_inputs'):
            altered = dict(p); altered[key] = 'invalid'
            with self.subTest(key=key), self.assertRaises(c.Hold): c.prepare_check(altered)

    def test_readonly_protocol_preserves_each_reason_and_rejects_raw_failure(self):
        c=self.c
        for (stage,message),reason in c.LEGACY_REASONS.items():
            record=c.hold_record(c.legacy_hold(stage,message))
            self.assertEqual(c.decode_readonly(1,json.dumps(record)),record)
        with self.assertRaises(c.Hold):c.decode_readonly(1,'secret raw exception SQL command')

    def test_scheduler_exit_preserves_readonly_reason_in_parent_report(self):
        c=self.c
        p={'airflow_home':str(self.home/'new-home'),'airflow_argv':['synthetic-only'],
           'daily_inputs':{},'ephemeral_API_port':1,'day_run_id':c.DAY_RUN_ID}
        home=Path(p['airflow_home']);home.mkdir()
        error=c.legacy_hold('pg_metadata','registered layout changed')
        (home/'scheduler-result.json').write_text(json.dumps(c.hold_record(error)))
        with patch.object(Path,'mkdir'),patch.object(c.subprocess,'Popen') as popen:
            popen.return_value.wait.return_value=1;popen.return_value.pid=123
            result=c.execute_once(p,{},self.home)
        self.assertEqual(result['reason_code'],error.reason_code)
        self.assertEqual(result['stage'],'pg_metadata')

    def test_fresh_admission_uses_observed_memory_and_cgroup(self):
        c=self.c
        p=synthetic_packet(c,self.home)
        def read(path,*args,**kwargs):
            if str(path)=='/proc/meminfo':return 'MemAvailable: 10485760 kB\nMemTotal: 16777216 kB\n'
            raise AssertionError('unexpected OS read')
        with patch.object(Path,'read_text',read), patch.object(c,'verify_cgroup') as check:
            budget=c.fresh_admission(p,{'PG_memory_settings':[('work_mem',0,'kB'),('maintenance_work_mem',0,'kB')]})
        self.assertEqual(budget['cap_bytes'],4*1024**3)
        check.assert_called_once_with(budget)

    def test_metadata_child_binds_scheduler_parent_and_outer_claim(self):
        c=self.c
        p=synthetic_packet(c,self.home)
        claim=self.home/'claim';decision=self.home/'decision';packet=self.home/'packet'
        decision.write_text('{}');packet.write_text('{}')
        p['airflow_home']=str(self.home)
        claim.write_text(json.dumps(dict(pid=111,packet_sha256=c.digest(packet),destinations=c.destinations(p),decision_sha256=c.digest(decision))))
        (self.home/'011-scheduler-owner.json').write_text(json.dumps(dict(pid=222,parent_pid=111,packet_sha256=c.digest(packet))))
        with patch.object(c,'CLAIM',claim),patch.object(c,'DECISION',decision),patch.object(c,'PACKET',packet),patch.object(c.os,'getppid',return_value=222):
            # 목적지는 테스트 patch 뒤에 다시 결속한다.
            value=json.loads(claim.read_text());value['destinations']=c.destinations(p);claim.write_text(json.dumps(value))
            c.validate_claim(p,metadata=True)

    def test_no_decision_and_empty_claim_cannot_launch(self):
        c = self.c
        p = synthetic_packet(c,self.home)
        with patch.object(c, 'DECISION', self.home/'missing-decision'), \
             patch.object(c, 'INTENT', self.home/'missing-intent'), \
             patch.object(c.subprocess, 'Popen', side_effect=AssertionError('native forbidden')):
            with self.assertRaises(c.Hold): c.exact_authority(p)
        (self.home/'claim').write_text('{}')
        with patch.object(c, 'CLAIM', self.home/'claim'):
            with self.assertRaises(c.Hold): c.validate_claim(p)




class TemplateHashBoundaryTests(unittest.TestCase):
    """단일 공개 template의 해시 전용 경계만 작은 합성 파일로 검증한다."""
    def setUp(self):
        self.c=controller()
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)/'trusted';self.root.mkdir()
        template=self.root/'.env.example';template.write_bytes(b'PUBLIC_TEMPLATE=placeholder\n')
        self.pin=hashlib.sha256(b'PUBLIC_TEMPLATE=placeholder\n').hexdigest()
        self.binding=Path(self.tmp.name)/'binding.json'
        self.binding.write_text(json.dumps({'file_sha256':{'.env.example':self.pin}}))
        self.binding_pin=hashlib.sha256(self.binding.read_bytes()).hexdigest()
        scope=Path(self.tmp.name)/'scope.json'
        scope.write_text(json.dumps(dict(status='COORDINATOR_NARROW_TEMPLATE_HASH_ONLY',
            trusted_root=str(self.root),relative_path='.env.example',template_sha256=self.pin,
            original_binding=str(self.binding),original_binding_sha256=self.binding_pin)))
        for key,value in dict(TEMPLATE_ROOT=self.root,TEMPLATE_SHA=self.pin,TEMPLATE_BINDING=self.binding,
                              TEMPLATE_BINDING_SHA=self.binding_pin,TEMPLATE_SCOPE_PATH=scope).items():
            patcher=patch.object(self.c,key,value,create=True);patcher.start();self.addCleanup(patcher.stop)

    def check(self,root=None,name='.env.example',pin=None):
        return self.c.template_hash_only(root or self.root,name,pin or self.pin,self.binding,self.binding_pin)

    def test_exact_public_template_hash_only(self):
        result=self.check()
        self.assertEqual(result,{'sha256':self.pin,'match':True})
        with self.assertRaises(self.c.Hold):self.c.safe_bytes(self.root/'.env.example')

    def test_other_env_paths_roots_and_pins_unread(self):
        for name in ('.env','.env.local','.env.example.other','nested/.env.example','../.env.example'):
            with self.subTest(name=name),patch.object(self.c.os,'open',side_effect=AssertionError('must refuse before open')):
                with self.assertRaises(self.c.Hold):self.check(name=name)
        with patch.object(self.c.os,'open',side_effect=AssertionError('must refuse before open')):
            with self.assertRaises(self.c.Hold):self.check(root=self.root/'other')
            with self.assertRaises(self.c.Hold):self.check(pin='0'*64)
        for name in ('.env','.env.local'):
            with patch.object(Path,'read_bytes',side_effect=AssertionError('secret unread')):
                with self.assertRaises(self.c.Hold):self.c.safe_bytes(self.root/name)

    def test_symlink_ancestors_final_and_nonregular_refused(self):
        target=self.root/'.env.example';target.unlink()
        public=Path(self.tmp.name)/'public';public.write_bytes(b'PUBLIC_TEMPLATE=placeholder\n')
        target.symlink_to(public)
        with self.assertRaises(self.c.Hold):self.check()
        target.unlink();target.mkdir()
        with self.assertRaises(self.c.Hold):self.check()
        target.rmdir();self.root.rmdir();self.root.symlink_to(Path(self.tmp.name)/'elsewhere')
        with self.assertRaises(self.c.Hold):self.check()

    def test_existing_binding_and_template_hash_mismatch_refused(self):
        (self.root/'.env.example').write_bytes(b'changed public template\n')
        with self.assertRaises(self.c.Hold):self.check()
        self.binding.write_text('{}')
        with self.assertRaises(self.c.Hold):self.check()


class ProspectivePolicyCapTests(unittest.TestCase):
    """새 결속만 합성 검증한다. 과거 관측값은 실제 fresh 관측이 아니다."""

    def setUp(self):
        self.c = controller()
        self.gib = 1024**3
        # 정본 과거 관측의 숫자만 고정 입력으로 사용한다. 외부 관측을 재실행하지 않는다.
        self.inputs = dict(mem_available_bytes=12650012672, mem_total_bytes=16439201792,
                           pg_connections=4, work_mem_bytes=4194304,
                           maintenance_work_mem_bytes=67108864,
                           separate_service_caps=[], installation_only=False)
        c = self.c
        self.p = dict(resource_policy=str(POLICY), resource_policy_sha256=c.POLICY_SHA,
                      resource_inputs=self.inputs,
                      enforcement=dict(cap_bytes=5*self.gib, swap_max_bytes=0, oom_group=True),
                      day_run_id=c.DAY_RUN_ID, airflow_home=str(c.NEW_HOME),
                      controller_sha256=c.digest(c.CONTROLLER), lake_root='/synthetic/unread-lake',
                      worker_python='/synthetic/worker', airflow_python='/synthetic/airflow',
                      retry_enabled=False, cgroup_guard_controller='/synthetic/cgroup-helper')
        p = self.p
        p['destinations'] = c.destinations(p)
        p['daily_inputs'] = {'2019-10-04': dict(lake_root=p['lake_root'], output_dir=str(c.RUN_OUTPUT),
                                               run_id=c.DAY_RUN_ID, range_end_date='2019-10-31')}
        p['worker_argv'] = ['--lake-root', p['lake_root'], '--output-dir', str(c.RUN_OUTPUT),
                            '--run-id', c.DAY_RUN_ID, '--processed-date', '2019-10-04',
                            '--range-end-date', '2019-10-31']
        p['execution_argv'] = ['systemd-run', '--user', '--scope', '--unit=elp-stage3-stream-scheduler-011',
                               '-p', 'MemoryMax=5368709120', '-p', 'MemorySwapMax=0', '-p',
                               'OOMPolicy=kill', p['worker_python'], '-I', '-B', str(c.CONTROLLER)]
        p['airflow_argv'] = [p['airflow_python'], '-I', '-B', str(c.CONTROLLER), '--scheduler']
        p['backfill_argv'] = ['backfill', 'create', '--dag-id', 'daily_batch', '--from-date',
                              '2019-10-04T00:00:00+00:00', '--to-date', '2019-10-04T00:00:00+00:00',
                              '--max-active-runs', '1', '--reprocess-behavior', 'failed',
                              '--run-on-latest-version', '--dag-run-conf',
                              json.dumps({'daily_inputs': p['daily_inputs']}, separators=(',', ':'))]
        self.admission = {'PG_memory_settings': [('work_mem', 4096, 'kB'),
                                                 ('maintenance_work_mem', 65536, 'kB')]}

    def kernel_reads(self, available=None, **changes):
        """실제 proc/sys 파일을 읽지 않고 정확한 가상 커널 경계만 허용한다."""
        available = self.inputs['mem_available_bytes'] if available is None else available
        group = '/user.slice/elp-stage3-stream-scheduler-011.scope'
        rows = {'/proc/meminfo': f'MemAvailable: {available//1024} kB\nMemTotal: 16053908 kB\n',
                '/proc/self/cgroup': '0::'+group+'\n',
                '/sys/fs/cgroup'+group+'/memory.max': str(5*self.gib),
                '/sys/fs/cgroup'+group+'/memory.swap.max': '0',
                '/sys/fs/cgroup'+group+'/memory.oom.group': '1'}
        rows.update(changes)
        def read(path, *args, **kwargs):
            self.assertIn(str(path), rows, '허용하지 않은 외부 읽기')
            return rows[str(path)]
        return patch.object(Path, 'read_text', read)

    def next_backfill_boundary(self, command):
        """원 함수의 연속된 admission→backfill 두 문장만 그대로 실행한다.

        Airflow 전체를 모사하지 않는다. 이 시험의 범위는 실제 source의 시작 경계다.
        """
        import ast
        tree = ast.parse(self.c.safe_bytes(self.c.CONTROLLER))
        runner = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'taskrunner_child')
        block = next(n for n in runner.body if isinstance(n, ast.Try))
        index = next(i for i, n in enumerate(block.body)
                     if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'backfill'
                                                          for t in n.targets))
        admission, launch = block.body[index-1:index+1]
        self.assertIsInstance(admission, ast.Expr)
        self.assertEqual(admission.value.func.id, 'fresh_admission')
        self.assertEqual(launch.value.func.id, 'command')
        self.assertEqual(launch.value.args[1].value, 'backfill.private.log')
        scope = dict(vars(self.c), p=self.p, args=self.p['backfill_argv'], command=command)
        # PG/helper는 외부 읽기 경계만 double로 대체한다. 정책·fresh·cgroup 함수는 실물이다.
        with patch.object(self.c, 'load_helpers', return_value=({}, None)), \
             patch.object(self.c, 'pg_metadata', return_value=self.admission):
            scope.update(load_helpers=self.c.load_helpers, pg_metadata=self.c.pg_metadata)
            exec(compile(ast.Module(body=[admission, launch], type_ignores=[]),
                         str(self.c.CONTROLLER), 'exec'), scope)

    def test_prospective_pinned_5gib_binding_application_and_strict_rejection(self):
        from copy import deepcopy
        from unittest.mock import Mock
        c, p = self.c, self.p
        self.assertEqual(c.digest(POLICY), c.POLICY_SHA)
        self.assertEqual(c.resource_budget(p, self.inputs)['cap_bytes'], 5*self.gib)
        self.assertEqual(c.validate_bindings(p), p['destinations'])
        apply = Mock(return_value={'synthetic': True})
        with self.kernel_reads(), patch.object(c.runpy, 'run_path', return_value={'cgroup_limit': apply}) as helper:
            self.assertEqual(c.enforce_budget(p), {'synthetic': True})
        helper.assert_called_once_with('/synthetic/cgroup-helper')
        apply.assert_called_once_with(5*self.gib)
        for change, reason in [({'cap_bytes': 4*self.gib}, 'RESOURCE_BOUND_MISMATCH'),
                               ({'cap_bytes': True}, 'RESOURCE_BOUND_INVALID'),
                               ({'cap_bytes': float(5*self.gib)}, 'RESOURCE_BOUND_INVALID'),
                               ({'cap_bytes': 5*self.gib+1}, 'RESOURCE_BOUND_INVALID'),
                               ({'cap_bytes': 9*self.gib}, 'RESOURCE_BOUND_INVALID'),
                               ({'swap_max_bytes': False}, 'RESOURCE_BOUND_INVALID'),
                               ({'swap_max_bytes': 1}, 'RESOURCE_BOUND_INVALID'),
                               ({'oom_group': 1}, 'RESOURCE_BOUND_INVALID'),
                               ({'extra': 0}, 'RESOURCE_BOUND_INVALID')]:
            altered = deepcopy(p); altered['enforcement'].update(change)
            with self.subTest(change=change), self.assertRaises(c.Hold) as held:
                c.resource_budget(altered, self.inputs)
            self.assertEqual(held.exception.reason_code, reason)
        altered = deepcopy(p)
        altered['execution_argv'][5] = 'MemoryMax=4294967296'
        with self.assertRaises(c.Hold) as held:
            c.validate_bindings(altered)
        self.assertEqual(held.exception.reason_code, 'ARGV_BINDING_MISMATCH')

    def test_prospective_fresh_below_bound_blocks_above_keeps_bound_cgroup(self):
        from unittest.mock import Mock
        c = self.c
        launch = Mock()
        # 10GiB 가용이면 정책 반환은 4GiB이므로 5GiB 결속 아래에서 중단한다.
        with self.kernel_reads(10*self.gib), self.assertRaises(c.Hold) as held:
            self.next_backfill_boundary(launch)
        self.assertEqual(held.exception.reason_code, 'RESOURCE_FRESH_BELOW_BOUND')
        launch.assert_not_called()
        # 13GiB 가용의 실제 API 반환은 7GiB지만 커널 상한은 계속 5GiB여야 한다.
        with self.kernel_reads(13*self.gib):
            self.assertEqual(c.fresh_admission(self.p, self.admission)['cap_bytes'], 7*self.gib)
            self.next_backfill_boundary(launch)
        launch.assert_called_once_with(self.p['backfill_argv'], 'backfill.private.log')

    def test_prospective_floor_frozen_cgroup_swap_oom_block_next_task(self):
        from unittest.mock import Mock
        c = self.c
        root = '/sys/fs/cgroup/user.slice/elp-stage3-stream-scheduler-011.scope/'
        cases = [(3*self.gib-1024, {}, 'RESOURCE_AVAILABLE_BELOW_FLOOR'),
                 (None, {root+'memory.max': str(4*self.gib)}, 'CGROUP_ENFORCEMENT_MISMATCH'),
                 (None, {root+'memory.max': str(7*self.gib)}, 'CGROUP_ENFORCEMENT_MISMATCH'),
                 (None, {root+'memory.swap.max': '1'}, 'CGROUP_ENFORCEMENT_MISMATCH'),
                 (None, {root+'memory.oom.group': '0'}, 'CGROUP_ENFORCEMENT_MISMATCH'),
                 (None, {'/proc/self/cgroup': '0::/old-010.scope\n'}, 'CGROUP_IDENTITY_MISMATCH')]
        for available, changes, reason in cases:
            launch = Mock()
            with self.subTest(reason=reason, changes=changes), self.kernel_reads(available, **changes), \
                 patch.object(c.subprocess, 'Popen') as native, patch.object(c.subprocess, 'run') as child:
                with self.assertRaises(c.Hold) as held:
                    self.next_backfill_boundary(launch)
                self.assertEqual(held.exception.reason_code, reason)
                self.assertFalse(c.hold_record(held.exception)['retry'])
                launch.assert_not_called(); native.assert_not_called(); child.assert_not_called()


class LegacyPolicyReplacementTests(unittest.TestCase):
    """예산 교체와 원 source inventory 경계를 작은 합성 입력으로 검증한다."""

    def setUp(self):
        self.c = controller()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name)

    @contextlib.contextmanager
    def metadata_boundaries(self, failure=None):
        """DB/커널/서비스 관측만 대체한다. admission과 정책·보호 비교는 실제 함수다."""
        from types import ModuleType, SimpleNamespace
        from unittest.mock import Mock
        import sys
        c = self.c
        g = 1024**3
        settings = [('maintenance_work_mem', '65536', 'kB'), ('max_connections', '100', None),
                    ('shared_buffers', '16384', '8kB'), ('work_mem', '4096', 'kB')]
        planning = self.home/'planning.json'; planning.write_text('{}')
        definitions = self.home/'definitions.json'; definitions.write_text('{}')
        p = dict(resource_policy=str(POLICY), resource_policy_sha256=c.POLICY_SHA,
                 enforcement=dict(cap_bytes=5*g, swap_max_bytes=0, oom_group=True),
                 planning_C1=dict(path=str(planning), sha256=c.digest(planning)),
                 PG_memory_settings=json.loads(json.dumps(settings)), expected_registered_layout={'owner': 'synthetic'},
                 input_definitions=str(definitions), preserved_failed_namespaces={'failed_keep': 101},
                 preserved_failed_relations=[], previous_schema='synthetic_new_prev', retained_previous=[])
        cursor = Mock(); cursor.__enter__ = Mock(return_value=cursor); cursor.__exit__ = Mock(return_value=False)
        def execute(sql, params=None):
            if sql.startswith('SELECT name,setting,unit'):
                observed = list(settings)
                if failure == 'settings': observed[-1] = ('work_mem', '8192', 'kB')
                cursor.fetchall.return_value = observed
            elif sql.startswith('SELECT nspname,oid'):
                cursor.fetchall.return_value = [('failed_keep', 101, 'elp-stage2-owned', True)]
            elif sql.startswith('SELECT n.nspname,c.relname'):
                cursor.fetchall.return_value = []
            elif sql.startswith('SELECT count(*) FROM pg_stat_activity'):
                cursor.fetchone.return_value = (0,)
            elif sql.startswith('SELECT oid FROM pg_namespace'):
                cursor.fetchone.return_value = None
            else: raise AssertionError('예상하지 않은 합성 SQL')
        cursor.execute.side_effect = execute
        connection = Mock(); connection.info.user = 'synthetic'
        connection.cursor.return_value = cursor
        connection.__enter__ = Mock(return_value=connection); connection.__exit__ = Mock(return_value=False)
        pg = ModuleType('psycopg'); pg.connect = Mock(return_value=connection)
        ingest = ModuleType('ingest'); ingest.__path__ = []
        day = ModuleType('ingest.stage2_day_run'); day._settings = Mock(return_value={})
        publish = ModuleType('ingest.pg_incremental_publish')
        publish.read_registered_layout = Mock(return_value=p['expected_registered_layout'])
        marker = 'synthetic-private-marker'
        if failure == 'owner': publish.read_registered_layout.side_effect = RuntimeError(marker)
        spec = importlib.util.spec_from_file_location('ingest.stage3_resource_guard', POLICY)
        guard = importlib.util.module_from_spec(spec); spec.loader.exec_module(guard)
        baseline = dict(container_id='a'*64, restart_count=0, started_at='synthetic-start')
        guard.os = SimpleNamespace(environ={guard._BASELINE_ENV: json.dumps(baseline)})
        helper = dict(SERVICES=['synthetic-retained-1', 'synthetic-retained-2', 'synthetic-retained-3'],
                      check_statistics_target=Mock(), relation_snapshot=Mock(return_value={}))
        def observe(argv, **kwargs):
            if argv[:2] == ['docker', 'inspect']:
                value = dict(Id=baseline['container_id'], RestartCount=0,
                             State=dict(Running=True, OOMKilled=False, StartedAt='synthetic-start'))
                if failure == 'identity': value['Id'] = 'b'*64
                return SimpleNamespace(returncode=0, stdout=json.dumps(value))
            self.assertEqual(argv[:3], ['systemctl', '--user', 'show'])
            state = 'inactive' if failure == 'service' else 'active'
            return SimpleNamespace(returncode=0, stdout=f'ActiveState={state}\nMemoryMax=1073741824\nMemorySwapMax=0\n')
        original_read = Path.read_text
        def read(path, *args, **kwargs):
            if str(path) == '/proc/meminfo':
                return 'MemAvailable: 11534336 kB\nMemTotal: 16777216 kB\n'
            self.assertTrue(path.is_relative_to(self.home), '합성 fixture 외부 읽기 금지')
            return original_read(path, *args, **kwargs)
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(sys.modules, {'ingest': ingest, 'ingest.stage2_day_run': day,
                'ingest.pg_incremental_publish': publish, 'ingest.stage3_resource_guard': guard, 'psycopg': pg}))
            stack.enter_context(patch.object(Path, 'read_text', read))
            observation = stack.enter_context(patch.object(c.subprocess, 'run', side_effect=observe))
            native = stack.enter_context(patch.object(c.subprocess, 'Popen', side_effect=AssertionError('외부 기동 금지')))
            stack.enter_context(patch.object(c.os, 'statvfs', return_value=SimpleNamespace(f_bavail=20*g, f_frsize=1)))
            yield p, helper, cursor, observation, native, marker

    def next_task_metadata_boundary(self, p, helper, command):
        # 실제 next-task 두 문장에서 pg_metadata까지 실행한다. orchestration은 모사하지 않는다.
        import ast
        c = self.c
        tree = ast.parse(c.safe_bytes(c.CONTROLLER))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'taskrunner_child')
        block = next(n for n in fn.body if isinstance(n, ast.Try))
        index = next(i for i, n in enumerate(block.body) if isinstance(n, ast.Assign)
                     and any(isinstance(t, ast.Name) and t.id == 'backfill' for t in n.targets))
        body = block.body[index-1:index+1]
        self.assertEqual(body[0].value.func.id, 'fresh_admission')
        self.assertEqual(body[1].value.func.id, 'command')
        with patch.object(c, 'load_helpers', return_value=(helper, self.home)):
            scope = dict(vars(c), p=p, args=['synthetic-backfill'], command=command)
            code = compile(ast.Module(body=body, type_ignores=[]), str(c.CONTROLLER), 'exec')
            # 실제 main의 scheduler 외부 예외 경계를 그대로 적용한다. 원 Hold는 보존된다.
            c.guarded('scheduler', exec, code, scope)

    def test_real_metadata_admission_replaces_legacy70_numerical_rejection(self):
        g = 1024**3
        # 旧 4GiB client + retained 3GiB + PG 1GiB > A*70%지만 정본 API는 5GiB 허용이다.
        self.assertGreater(8*g, 11*g*0.7)
        with self.metadata_boundaries() as (p, helper, cursor, observation, native, marker):
            result = self.c.pg_metadata(p, helper)
            self.assertEqual(result['actual_resource_budget']['cap_bytes'], 5*g)
            self.assertEqual(result['client_cap'], 5*g)
            self.assertEqual(result['resource_inputs']['separate_service_caps'], [])
            self.assertEqual(result['resource_inputs']['pg_connections'], 4)
            self.assertEqual(result['MemAvailable'], 11*g)
            helper['check_statistics_target'].assert_called_once_with(cursor, p)
            helper['relation_snapshot'].assert_called_once_with(cursor, p)
            self.assertEqual(observation.call_count, 4)  # PG 상태와 retained 서비스 3개
            native.assert_not_called()

    def test_metadata_identity_settings_service_owner_failure_blocks_next_task_safely(self):
        from unittest.mock import Mock
        for failure in ('identity', 'settings', 'service', 'owner'):
            with self.subTest(failure=failure), self.metadata_boundaries(failure) as (p, helper, cursor, observation, native, marker):
                command = Mock()
                with self.assertRaises(self.c.Hold) as held:
                    self.next_task_metadata_boundary(p, helper, command)
                record = self.c.hold_record(held.exception)
                self.assertFalse(record['retry'])
                self.assertNotIn(marker, json.dumps(record))
                self.assertNotIn(marker, str(held.exception))
                command.assert_not_called(); native.assert_not_called()

    def inventory_body(self, p):
        # 원 taskrunner의 inventory 구간 전체를 동일 AST로 실행하며 루프를 대체하지 않는다.
        import ast
        c = self.c
        tree = ast.parse(c.safe_bytes(c.CONTROLLER))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'taskrunner_child')
        start = next(i for i, n in enumerate(fn.body) if isinstance(n, ast.Assign)
                     and any(isinstance(t, ast.Name) and t.id == 'root' for t in n.targets))
        end = next(i for i, n in enumerate(fn.body[start:], start)
                   if isinstance(n, ast.Import) and any(a.name == 'importlib.metadata' for a in n.names))
        self.assertGreater(end, start)
        scope = dict(vars(c), p=p)
        exec(compile(ast.Module(body=fn.body[start:end], type_ignores=[]),
                     str(c.CONTROLLER), 'exec'), scope)

    def test_taskrunner_inventory_exact_template_and_complete_305(self):
        # 부모 RED와 동일한 기존 합성 scope fixture를 재사용한다. 기존 시험은 실행하지 않는다.
        fixture = TemplateHashBoundaryTests('test_exact_public_template_hash_only')
        fixture.setUp(); self.addCleanup(fixture.doCleanups)
        c = self.c = fixture.c
        root = fixture.root
        # 기존 공개 template에 304개 작은 합성 파일을 더해 실제 305개 검사를 확인한다.
        for i in range(304):
            (root/f'fixture_{i}.py').write_bytes(b'value = 1\n')
        pin = fixture.pin
        binding = fixture.binding
        files = {f'fixture_{i}.py': c.digest(root/f'fixture_{i}.py') for i in range(304)}
        files['.env.example'] = pin
        binding.write_text(json.dumps({'file_sha256': files}))
        binding_pin = c.digest(binding)
        scope = self.home/'scope.json'
        scope.write_text(json.dumps(dict(status='COORDINATOR_NARROW_TEMPLATE_HASH_ONLY',
            trusted_root=str(root), relative_path='.env.example', template_sha256=pin,
            original_binding=str(binding), original_binding_sha256=binding_pin)))
        p = dict(source_archive=str(root), binding=str(binding), binding_sha256=binding_pin,
                 source_files=305)
        with contextlib.ExitStack() as stack:
            for key, value in dict(TEMPLATE_ROOT=root, TEMPLATE_SHA=pin, TEMPLATE_BINDING=binding,
                                   TEMPLATE_BINDING_SHA=binding_pin, TEMPLATE_SCOPE_PATH=scope).items():
                stack.enter_context(patch.object(c, key, value))
            native = stack.enter_context(patch.object(c.subprocess, 'Popen', side_effect=AssertionError('외부 기동 금지')))
            template = stack.enter_context(patch.object(c, 'template_hash_only', wraps=c.template_hash_only))
            self.inventory_body(p)
            template.assert_called_once_with(root, '.env.example', pin, str(binding), binding_pin)
            native.assert_not_called()
            # 원 inventory 검증이 개수 누락과 일반 비밀 경로를 실제로 거부해야 한다.
            altered = dict(files); altered.pop('fixture_303.py')
            variants = [altered]
            for name in ('.env', '.env.local', '.env.example.other', 'nested/.env.example'):
                altered = dict(files); altered.pop('.env.example'); altered[name] = pin
                variants.append(altered)
            for entries in variants:
                with self.subTest(entries=len(entries), tail=next(reversed(entries))):
                    binding.write_text(json.dumps({'file_sha256': entries}))
                    p['binding_sha256'] = c.digest(binding)
                    with self.assertRaises(c.Hold):
                        self.inventory_body(p)
            native.assert_not_called()


if __name__ == '__main__': unittest.main()

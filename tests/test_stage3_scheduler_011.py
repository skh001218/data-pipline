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


if __name__ == '__main__': unittest.main()

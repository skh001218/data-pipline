"""별도 worker Python과 source root를 실제 DAG 호출부에 연결하는 최소 합성 시험."""
import ast
from datetime import date
import json
import logging
from pathlib import Path
from types import SimpleNamespace

CANDIDATE = Path(__file__).resolve().parents[1]


def test_real_dag_call_uses_bound_worker_and_original_source(tmp_path):
    # 외부 실행만 double로 바꾸고 원 DAG의 _call_runner 본문을 그대로 실행한다.
    dag = CANDIDATE / 'dags/daily_batch.py'
    tree = ast.parse(dag.read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_call_runner')
    output = tmp_path / 'output'; output.mkdir()
    source = tmp_path / 'source'; (source / 'src').mkdir(parents=True)
    worker = tmp_path / 'worker-python'; worker.write_text('# synthetic interpreter, never executed\n')
    worker.chmod(0o700)
    run_id = 'stage3-d20191004-005'
    (output / 'receipt.json').write_text(json.dumps({'run_id': run_id, 'processed_date': '2019-10-04', 'range_end_date': '2019-10-31'}))
    calls = []

    class Child:
        pid = 123
        def communicate(self): return b'', b''
        def wait(self): return 0

    def popen(argv, **kwargs):
        calls.append((argv, kwargs)); return Child()

    class Fail(Exception): pass
    ns = {'__file__': str(dag), 'Path': Path, 'json': json, 'logging': logging,
          'os': SimpleNamespace(environ={'ELP_STAGE3_WORKER_PYTHON': str(worker), 'ELP_STAGE3_WORKER_SOURCE_ROOT': str(source)}),
          'subprocess': SimpleNamespace(Popen=popen, DEVNULL=-3, PIPE=-1), 'AirflowFailException': Fail}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), '<real-dag-call-runner>', 'exec'), ns)
    ns['_call_runner'](lake_root=tmp_path/'synthetic-lake', output_dir=output, run_id=run_id, processed_date=date(2019,10,4), range_end_date=date(2019,10,31))
    assert len(calls) == 1
    assert calls[0][0][0] == str(worker), 'DAG ignored the bound worker runtime and selected missing repo/.venv'
    assert calls[0][1]['env']['PYTHONPATH'] == str(source/'src')


# 함수 본문은 실제 후보 AST를 사용하고 Airflow import나 실제 프로세스는 실행하지 않는다.
import hashlib
import pytest


def _dag_namespace(dag, environment, popen):
    tree = ast.parse(dag.read_text())
    functions = [node for node in tree.body if isinstance(node, ast.FunctionDef)]

    class Fail(Exception):
        pass

    namespace = {'__file__': str(dag), '__name__': 'synthetic_dag',
                 'Path': Path, 'json': json, 'logging': logging, 'date': date,
                 'datetime': __import__('datetime').datetime, 're': __import__('re'),
                 'os': SimpleNamespace(environ=environment),
                 'subprocess': SimpleNamespace(Popen=popen, DEVNULL=-3, PIPE=-1),
                 'AirflowFailException': Fail}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(dag), 'exec'), namespace)
    return namespace


@pytest.mark.parametrize('failure', ['exit', 'receipt', 'communicate', 'reap'])
def test_real_dag_failure_stops_without_retry_or_kill(tmp_path, failure, caplog):
    # 합성 자식의 실패/회수 불명확 상태에서는 다음 태스크 호출까지 도달할 수 없다.
    source = tmp_path / 'source'; (source / 'src').mkdir(parents=True)
    worker = tmp_path / 'worker-python'; worker.write_text('synthetic only'); worker.chmod(0o700)
    output = tmp_path / 'output'; output.mkdir()
    receipt = {'run_id': 'bound-run', 'processed_date': '2019-10-04',
               'range_end_date': '2019-10-31', 'status': 'published'}
    if failure == 'receipt':
        receipt['run_id'] = 'other-run'
    receipt_path = output / 'receipt.json'
    receipt_path.write_text(json.dumps(receipt))
    original_receipt = receipt_path.read_bytes()
    events = []
    secret = 'SYNTHETIC_SECRET_NOT_FOR_PUBLIC_LOG'

    class Child:
        pid = 123
        def communicate(self):
            events.append('communicate')
            if failure == 'communicate':
                raise RuntimeError(secret)
            return secret.encode(), secret.encode()
        def wait(self):
            events.append('wait')
            if failure == 'reap':
                raise RuntimeError(secret)
            return 7 if failure == 'exit' else 0
        def kill(self):
            pytest.fail('worker kill forbidden')
        def terminate(self):
            pytest.fail('worker termination forbidden')

    def popen(argv, **kwargs):
        events.append('Popen')
        return Child()

    namespace = _dag_namespace(CANDIDATE / 'dags/daily_batch.py', {
        'ELP_STAGE3_WORKER_PYTHON': str(worker),
        'ELP_STAGE3_WORKER_SOURCE_ROOT': str(source)}, popen)
    with pytest.raises(Exception):
        namespace['_call_runner'](lake_root=tmp_path / 'synthetic-lake', output_dir=output,
                                  run_id='bound-run', processed_date=date(2019, 10, 4),
                                  range_end_date=date(2019, 10, 31))
        events.append('next-task')
    assert events.count('Popen') == 1
    assert events.count('wait') == 1
    assert 'next-task' not in events
    assert secret not in caplog.text
    assert receipt_path.read_bytes() == original_receipt


def _controller_fixture(tmp_path):
    # 실제 소스의 모든 함수/클래스를 사용하되 전역 목적지만 합성 TMPDIR로 결속한다.
    import os
    import secrets
    import runpy
    from datetime import datetime, timezone
    controller = CANDIDATE / 'scripts/run_stage3_scheduler_011.py'
    tree = ast.parse(controller.read_text())
    nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef))
             or isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'LEGACY_REASONS' for t in n.targets)]
    source = tmp_path / 'original-source'; (source / 'src').mkdir(parents=True)
    overlay = tmp_path / 'compiled-candidate' / 'dags' / 'daily_batch.py'
    overlay.parent.mkdir(parents=True); overlay.write_bytes((CANDIDATE / 'dags/daily_batch.py').read_bytes())
    # 원 source의 DAG는 선택되면 즉시 실패하도록 하여 overlay 사용을 행동으로 구별한다.
    (source / 'dags').mkdir(); (source / 'dags/daily_batch.py').write_text('raise RuntimeError("old DAG must not run")\n')
    worker = tmp_path / 'venv' / 'bin' / 'python'; worker.parent.mkdir(parents=True)
    worker.write_text('synthetic worker only, never executed'); worker.chmod(0o700)
    cfg = worker.parents[1] / 'pyvenv.cfg'; cfg.write_text('synthetic = true\n')
    entry = worker.parent / 'dbt'; entry.write_text('synthetic entrypoint, never executed')
    sha = lambda path: hashlib.sha256(Path(path).read_bytes()).hexdigest()
    inventory = tmp_path / 'runtime-inventory.json'
    inventory.write_text(json.dumps({'candidates': [{
        'name': 'stage3-incremental-candidate', 'python_path': str(worker),
        'venv_path': str(worker.parents[1]), 'resolved_binary': str(worker.resolve()),
        'binary_sha256': sha(worker), 'pyvenv_cfg_sha256': sha(cfg),
        'metadata_compatibility': 'LOCK_CLOSURE_MATCH_STATIC_ONLY', 'missing_or_different': [],
        'entrypoint_file_pins': [{'present': True, 'path': str(entry), 'sha256': sha(entry)}]}]}))
    namespace = {'__file__': str(controller), '__name__': 'synthetic_controller',
                 'Path': Path, 'hashlib': hashlib, 'json': json, 'date': date,
                 'datetime': datetime, 'timezone': timezone, 'secrets': secrets,
                 'runpy': runpy, 'os': SimpleNamespace(environ={}, fsync=os.fsync,
                     getpid=lambda: 222, getppid=lambda: 111),
                 'H': tmp_path, 'K': tmp_path,
                 'CONTROLLER': controller, 'TEMPLATE_ROOT': source,
                 'DAG_OVERLAY': overlay, 'RUNTIME_INVENTORY': inventory,
                 'RUNTIME_INVENTORY_SHA': sha(inventory),
                 'DAY_RUN_ID': 'stage3-d20191004-005',
                 'NEW_HOME': tmp_path / 'airflow-home', 'RUN_OUTPUT': tmp_path / 'output'}
    for name in ('PACKET', 'DECISION', 'INTENT', 'CLAIM', 'RESULT'):
        namespace[name] = tmp_path / (name.lower() + '.json')
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(controller), 'exec'), namespace)
    packet = {'source_archive': str(source), 'worker_python': str(worker),
              'dag_overlay_path': str(overlay), 'dag_overlay_sha256': sha(overlay),
              'airflow_home': str(namespace['NEW_HOME']), 'daily_inputs': {},
              'ephemeral_API_port': 18991, 'airflow_argv': ['synthetic-airflow-not-executed'],
              'day_run_id': namespace['DAY_RUN_ID']}
    return namespace, packet, worker, source, overlay


def test_a_ready_exact_source_pins():
    # A의 최종 안정 소스 세대에 시험 결과를 결속한다. 런타임/ABI 검증은 하지 않는다.
    ready = Path('/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff/S3-WORKER-A-ready.json')
    receipt = json.loads(ready.read_text())
    assert receipt['candidate'] == str(CANDIDATE)
    for relative in ('scripts/run_stage3_scheduler_011.py', 'dags/daily_batch.py'):
        path = CANDIDATE / relative
        assert hashlib.sha256(path.read_bytes()).hexdigest() == receipt['source_sha256'][str(path)]


@pytest.mark.parametrize('damage', ['missing-worker', 'tampered-worker', 'tampered-cfg',
    'tampered-entry', 'dag-pin', 'dag-path', 'missing-dag-pin', 'missing-worker-field'])
def test_actual_controller_rejects_before_any_popen(tmp_path, damage, caplog):
    namespace, packet, worker, source, overlay = _controller_fixture(tmp_path)
    secret = 'SYNTHETIC_SECRET_NOT_FOR_PUBLIC_LOG'
    if damage == 'missing-worker': worker.unlink()
    elif damage == 'tampered-worker': worker.write_text(secret)
    elif damage == 'tampered-cfg': (worker.parents[1] / 'pyvenv.cfg').write_text(secret)
    elif damage == 'tampered-entry': (worker.parent / 'dbt').write_text(secret)
    elif damage == 'dag-pin': packet['dag_overlay_sha256'] = '0' * 64
    elif damage == 'dag-path': packet['dag_overlay_path'] = str(source / 'dags/daily_batch.py')
    elif damage == 'missing-dag-pin': packet.pop('dag_overlay_sha256')
    elif damage == 'missing-worker-field': packet.pop('worker_python')
    calls = []
    namespace['subprocess'] = SimpleNamespace(Popen=lambda *a, **kw: calls.append(a), STDOUT=-2)
    with pytest.raises(namespace['Hold']) as caught:
        namespace['execute_once'](packet, {}, source)
        calls.append('next-task')
    public = namespace['hold_record'](caught.value)
    assert public['status'] == 'HOLD' and public['retry'] is False
    assert calls == []
    assert secret not in json.dumps(public) + caplog.text
    assert not namespace['NEW_HOME'].exists()


def test_actual_controller_env_to_selected_dag_receipt_and_reap(tmp_path):
    # 외부 scheduler Popen 경계에서만 실제 DAG 함수로 넘기며 두 helper 개별 PASS로 대체하지 않는다.
    namespace, packet, worker, source, overlay = _controller_fixture(tmp_path)
    output = namespace['RUN_OUTPUT']; output.mkdir()
    receipt = {'run_id': packet['day_run_id'], 'processed_date': '2019-10-04',
               'range_end_date': '2019-10-31', 'status': 'published'}
    (output / 'receipt.json').write_text(json.dumps(receipt))
    namespace['os'].environ.update(PYTHONHOME='inherited-home', PYTHONPATH='inherited-src',
                                  AIRFLOW__CORE__DAGS_FOLDER=str(source / 'dags'))
    events = []
    class Worker:
        pid = 123
        def communicate(self): events.append('worker-communicate'); return b'', b''
        def wait(self): events.append('worker-reaped'); return 0
    class SchedulerBoundary:
        pid = 456
        def wait(self): events.append('controller-child-reaped'); return 1
    def worker_popen(argv, **kwargs):
        events.append('worker-Popen')
        assert argv == [str(worker), '-B', '-m', 'ingest.stage3_day_run',
            '--lake-root', str(tmp_path / 'synthetic-lake'), '--output-dir', str(output),
            '--run-id', packet['day_run_id'], '--processed-date', '2019-10-04',
            '--range-end-date', '2019-10-31']
        assert kwargs['env']['PYTHONPATH'] == str(source / 'src')
        assert kwargs['env']['PYTHONDONTWRITEBYTECODE'] == '1'
        assert 'PYTHONHOME' not in kwargs['env']
        return Worker()
    def scheduler_popen(argv, **kwargs):
        events.append('controller-Popen')
        environment = kwargs['env']
        assert argv == packet['airflow_argv']
        assert environment['ELP_STAGE3_WORKER_PYTHON'] == packet['worker_python']
        assert environment['ELP_STAGE3_WORKER_SOURCE_ROOT'] == packet['source_archive']
        assert environment['AIRFLOW__CORE__DAGS_FOLDER'] == str(overlay.parent)
        selected = Path(environment['AIRFLOW__CORE__DAGS_FOLDER']) / 'daily_batch.py'
        dag = _dag_namespace(selected, environment, worker_popen)
        assert dag['_call_runner'](lake_root=tmp_path / 'synthetic-lake', output_dir=output,
            run_id=packet['day_run_id'], processed_date=date(2019, 10, 4),
            range_end_date=date(2019, 10, 31)) == receipt
        return SchedulerBoundary()
    namespace['subprocess'] = SimpleNamespace(Popen=scheduler_popen, STDOUT=-2)
    report = namespace['execute_once'](packet, {}, source)
    # scheduler 자체 성공을 모사하지 않는다. 외부 경계는 의도적으로 HOLD를 반환한다.
    assert report['status'] == 'HOLD' and report['retry'] is False
    assert report['child_reaped'] is True
    assert events == ['controller-Popen', 'worker-Popen', 'worker-communicate',
                      'worker-reaped', 'controller-child-reaped']


def _authorize_taskrunner_fixture(namespace, packet, tmp_path):
    # 실제 권한/claim 검증도 합성 파일로 통과시키며 실제 결정이나 커널 파일은 읽지 않는다.
    sha = lambda path: hashlib.sha256(Path(path).read_bytes()).hexdigest()
    bound = {'cap_bytes': 1024**3, 'swap_max_bytes': 0, 'oom_group': True}
    policy = tmp_path / 'synthetic-policy.py'
    policy.write_text('def calculate_execution_budget(**kwargs):\n    return ' + repr(bound) + '\n')
    guard = tmp_path / 'synthetic-cgroup-guard.py'
    guard.write_text('def cgroup_limit(cap):\n    return {"synthetic": True}\n')
    namespace.update(POLICY_PATH=policy, POLICY_SHA=sha(policy))
    marker = Path(packet['source_archive']) / 'src/marker.py'; marker.write_text('# 합성 원본 소스\n')
    binding = tmp_path / 'source-binding.json'
    binding.write_text(json.dumps({'file_sha256': {'src/marker.py': sha(marker)}}))
    packet.update(resource_policy=str(policy), resource_policy_sha256=sha(policy),
        enforcement=bound, resource_inputs={'mem_available_bytes': 8*1024**3,
        'mem_total_bytes': 16*1024**3, 'pg_connections': 4, 'work_mem_bytes': 1024,
        'maintenance_work_mem_bytes': 1024, 'separate_service_caps': [], 'installation_only': False},
        lake_root=str(tmp_path / 'synthetic-lake'), retry_enabled=False,
        cgroup_guard_controller=str(guard), cgroup_guard_sha256=sha(guard),
        binding=str(binding), binding_sha256=sha(binding), source_files=1,
        airflow_python=str(tmp_path / 'synthetic-airflow-python'), airflow_versions={},
        SQL_bundle_sha256='synthetic-sql-pin')
    packet['daily_inputs'] = {'2019-10-04': {'lake_root': packet['lake_root'],
        'output_dir': str(namespace['RUN_OUTPUT']), 'run_id': packet['day_run_id'], 'range_end_date': '2019-10-31'}}
    packet['destinations'] = namespace['destinations'](packet)
    packet['worker_argv'] = ['--lake-root', packet['lake_root'], '--output-dir', str(namespace['RUN_OUTPUT']),
        '--run-id', packet['day_run_id'], '--processed-date', '2019-10-04', '--range-end-date', '2019-10-31']
    packet['execution_argv'] = ['systemd-run','--user','--scope','--unit=elp-stage3-stream-scheduler-011',
        '-p',f"MemoryMax={bound['cap_bytes']}",'-p','MemorySwapMax=0','-p','OOMPolicy=kill',
        packet['worker_python'],'-I','-B',str(namespace['CONTROLLER'])]
    packet['airflow_argv'] = [packet['airflow_python'], '-I', '-B', str(namespace['CONTROLLER']), '--scheduler']
    packet['backfill_argv'] = ['backfill','create','--dag-id','daily_batch','--from-date',
        '2019-10-04T00:00:00+00:00','--to-date','2019-10-04T00:00:00+00:00','--max-active-runs',
        '1','--reprocess-behavior','failed','--run-on-latest-version','--dag-run-conf',
        json.dumps({'daily_inputs': packet['daily_inputs']}, separators=(',', ':'))]
    packet['controller_sha256'] = sha(namespace['CONTROLLER'])
    namespace['PACKET'].write_text(json.dumps(packet))
    common = {'destinations': packet['destinations'], 'resource_policy_sha256': namespace['POLICY_SHA'],
        'enforcement': bound, 'resource_inputs': packet['resource_inputs'], 'airflow_argv': packet['airflow_argv'],
        'backfill_argv': packet['backfill_argv'], 'retry_enabled': False}
    decision = dict(common, approved=True, launches=1, packet_sha256=sha(namespace['PACKET']),
        execution_argv=packet['execution_argv'], worker_argv=packet['worker_argv'],
        allow_day_publication=True, day_run_id=packet['day_run_id'], processed_date='2019-10-04',
        range_end_date='2019-10-31', equivalence_prior_run=None, allow_actual_scheduler=True,
        ordinary_schedule_disabled=True, backfill_from='2019-10-04', backfill_to='2019-10-04',
        reprocess_behavior='failed', bootstrap_empty_metadata_only=True, SQL_bundle_sha256=packet['SQL_bundle_sha256'])
    namespace['DECISION'].write_text(json.dumps(decision))
    namespace['INTENT'].write_text(json.dumps(dict(common, packet_sha256=sha(namespace['PACKET']),
        decision_sha256=sha(namespace['DECISION']), execution_argv=packet['execution_argv'])))
    namespace['CLAIM'].write_text(json.dumps({'pid': 111, 'packet_sha256': sha(namespace['PACKET']),
        'destinations': packet['destinations'], 'decision_sha256': sha(namespace['DECISION'])}))
    # 커널 경계만 합성한다. 실제 enforce_budget/verify_cgroup 본문은 실행한다.
    kernel = {'/proc/self/cgroup': '0::/synthetic/elp-stage3-stream-scheduler-011.scope\n',
        '/sys/fs/cgroup/synthetic/elp-stage3-stream-scheduler-011.scope/memory.max': str(bound['cap_bytes']),
        '/sys/fs/cgroup/synthetic/elp-stage3-stream-scheduler-011.scope/memory.swap.max': '0',
        '/sys/fs/cgroup/synthetic/elp-stage3-stream-scheduler-011.scope/memory.oom.group': '1'}
    class SyntheticKernelPath(type(Path())):
        def read_text(self, *args, **kwargs):
            if str(self) in kernel: return kernel[str(self)]
            if str(self).startswith(('/proc/', '/sys/')): pytest.fail('unexpected kernel read')
            return super().read_text(*args, **kwargs)
    namespace['Path'] = SyntheticKernelPath


def test_actual_taskrunner_revalidates_packet_env_then_real_dag(tmp_path, monkeypatch):
    import sys
    from types import ModuleType
    namespace, packet, worker, source, overlay = _controller_fixture(tmp_path)
    _authorize_taskrunner_fixture(namespace, packet, tmp_path)
    namespace['NEW_HOME'].mkdir()
    output = namespace['RUN_OUTPUT']; output.mkdir()
    receipt = {'run_id': packet['day_run_id'], 'processed_date': '2019-10-04',
               'range_end_date': '2019-10-31', 'status': 'published'}
    (output / 'receipt.json').write_text(json.dumps(receipt))
    # Airflow는 import하지 않고 외부 설정 경계의 공개 인터페이스만 합성한다.
    airflow = ModuleType('airflow'); airflow.__path__ = []
    configuration = ModuleType('airflow.configuration')
    configuration.conf = SimpleNamespace(getboolean=lambda *args: False)
    monkeypatch.setitem(sys.modules, 'airflow', airflow)
    monkeypatch.setitem(sys.modules, 'airflow.configuration', configuration)
    namespace['sys'] = SimpleNamespace(executable='synthetic-airflow-python')
    namespace['os'].environ.update(ELP_STAGE3_WORKER_PYTHON='poison-worker',
        ELP_STAGE3_WORKER_SOURCE_ROOT='poison-source', AIRFLOW__CORE__DAGS_FOLDER='poison-dag', PYTHONHOME='poison-home')
    events = []
    class Worker:
        pid = 321
        def communicate(self): events.append('communicate'); return b'', b''
        def wait(self): events.append('worker-reaped'); return 0
    class AirflowBoundary:
        pid = 456
        def wait(self): events.append('airflow-reaped'); return 1
    def worker_popen(argv, **kwargs):
        events.append('worker-Popen')
        assert argv[0] == str(worker)
        assert argv[1:4] == ['-B', '-m', 'ingest.stage3_day_run']
        assert kwargs['env']['PYTHONPATH'] == str(source / 'src')
        assert 'PYTHONHOME' not in kwargs['env']
        return Worker()
    def airflow_popen(argv, **kwargs):
        # 실제 taskrunner가 첫 Airflow 경계에 전달한 상속 env로 정확 DAG를 선택한다.
        events.append('airflow-Popen')
        assert argv[1:6] == ['-I', '-B', '-m', 'airflow', 'db']
        environment = namespace['os'].environ.copy()
        assert environment['ELP_STAGE3_WORKER_PYTHON'] == packet['worker_python']
        assert environment['ELP_STAGE3_WORKER_SOURCE_ROOT'] == packet['source_archive']
        assert environment['AIRFLOW__CORE__DAGS_FOLDER'] == str(overlay.parent)
        selected = Path(environment['AIRFLOW__CORE__DAGS_FOLDER']) / 'daily_batch.py'
        dag = _dag_namespace(selected, environment, worker_popen)
        assert dag['_call_runner'](lake_root=Path(packet['lake_root']), output_dir=output,
            run_id=packet['day_run_id'], processed_date=date(2019, 10, 4),
            range_end_date=date(2019, 10, 31)) == receipt
        return AirflowBoundary()
    namespace['subprocess'] = SimpleNamespace(Popen=airflow_popen, STDOUT=-2)
    # 첫 외부 AF 경계 뒤에는 의도적으로 중단한다. API/DB/backfill/scheduler는 기동하지 않는다.
    with pytest.raises(namespace['Hold']) as caught:
        namespace['taskrunner_child'](packet)
    assert caught.value.reason_code == 'S3_011_TASKRUNNER_CHILD_058'
    assert events == ['airflow-Popen', 'worker-Popen', 'communicate', 'worker-reaped', 'airflow-reaped']


@pytest.mark.parametrize('damage', ['worker-bytes', 'worker-missing', 'overlay-bytes', 'dag-pin', 'entry-missing'])
def test_actual_taskrunner_rejects_changed_binding_before_popen(tmp_path, damage, caplog):
    namespace, packet, worker, source, overlay = _controller_fixture(tmp_path)
    _authorize_taskrunner_fixture(namespace, packet, tmp_path)
    namespace['NEW_HOME'].mkdir()
    secret = 'SYNTHETIC_SECRET_NOT_FOR_PUBLIC_LOG'
    if damage == 'worker-bytes': worker.write_text(secret)
    elif damage == 'worker-missing': worker.unlink()
    elif damage == 'overlay-bytes': overlay.write_text('# ' + secret + '\n')
    elif damage == 'dag-pin': packet['dag_overlay_sha256'] = '0' * 64
    elif damage == 'entry-missing': (worker.parent / 'dbt').unlink()
    calls = []
    namespace['subprocess'] = SimpleNamespace(Popen=lambda *args, **kwargs: calls.append(args), STDOUT=-2)
    with pytest.raises(namespace['Hold']) as caught:
        namespace['taskrunner_child'](packet)
        calls.append('next-task')
    public = namespace['hold_record'](caught.value)
    assert public['status'] == 'HOLD' and public['retry'] is False
    assert calls == []
    assert secret not in json.dumps(public) + caplog.text
    assert not (namespace['NEW_HOME'] / '011-scheduler-owner.json').exists()


@pytest.mark.parametrize('damage', ['missing-env', 'missing-worker', 'missing-src'])
def test_real_dag_invalid_binding_never_starts_worker(tmp_path, damage):
    source = tmp_path / 'source'; (source / 'src').mkdir(parents=True)
    worker = tmp_path / 'python'; worker.write_text('synthetic only'); worker.chmod(0o700)
    environment = {'ELP_STAGE3_WORKER_PYTHON': str(worker), 'ELP_STAGE3_WORKER_SOURCE_ROOT': str(source)}
    if damage == 'missing-env': environment.pop('ELP_STAGE3_WORKER_PYTHON')
    elif damage == 'missing-worker': worker.unlink()
    elif damage == 'missing-src': (source / 'src').rmdir()
    calls = []
    namespace = _dag_namespace(CANDIDATE / 'dags/daily_batch.py', environment,
                              lambda *args, **kwargs: calls.append(args))
    with pytest.raises(namespace['AirflowFailException'], match='HOLD'):
        namespace['_call_runner'](lake_root=tmp_path / 'synthetic-lake', output_dir=tmp_path / 'output',
            run_id='synthetic-run', processed_date=date(2019, 10, 4), range_end_date=date(2019, 10, 31))
        calls.append('next-task')
    assert calls == []

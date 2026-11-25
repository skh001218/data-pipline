"""S5 장애 1·2·3의 새 권한 검사와 유한 phase 제어.

준비 검사와 import는 파일 읽기만 한다. doubles의 관측은 Native 증거가
아니다. 새 packet·결정·부모 claim을 검증한 호출만 실제 생산 API에 도달한다.
기존 producer 실행기의 결정이나 실행 진입점은 가져오지 않는다.
"""
import argparse
import ast
import base64
from contextlib import contextmanager
import csv
import hashlib
import importlib
import io
import json
import os
from pathlib import Path
import re
import select
import shlex
import socket
import stat
import subprocess
import sys
import time
import threading
import types


# 원 실행/HOLD는 보존하고 launcher 소유권 수정본만 별도 결속한다.
ROOT = Path('/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-stream-recovery-launcherfix-candidate')
K = Path('/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff')
SCOPE = 'synthetic-stream-recovery-001'
FINAL_PACKET = '/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff/S5-RECOVERY-native-001-launcherfix-r2-packet.json'
FINAL_DECISION = '/home/skh/.hermes/profiles/detective/outputs/log-data-pipeline/stage5/S5-RECOVERY-native-001-launcherfix-r2-decision.json'
INPUT = str(K / 'S5-RECOVERY-native-min-input.csv')
INPUT_SHA256 = 'e13bf231735d219a9f3865a2c3808fd29ff644437906044b8e23e233b5a52b16'
SELF = str(ROOT / 'scripts/run_s5_stream_recovery_001.py')
DRAFT = str(K / 'S5-RECOVERY-minimal-scope-DRAFT.json')
OLD_HELPER = str(ROOT / 'scripts/run_s5_producer_native_001.py')
OLD_HELPER_SHA256 = '611c6ebf8a4e53c82a326d19d4fc8a19eb61f306566844da3bd1da052d493e95'
CAPS = dict(cli_seconds=20, broker_ready_seconds=30, query_wait_seconds=60,
            gateway_wait_seconds=20, broker_wait_seconds=30, worker_seconds=90,
            joint_bytes=5 * 1024**3, swap_bytes=0, oom_group=1,
            max_records=2, max_batches=8)
PHASE_AUTHORITY = {'1': ['expected_fault', 'planned_resume'],
                   '2': ['expected_fault', 'planned_resume'], '3': ['broker_restart']}
TABLES = ('progress', 'stage_batch', 'received_records', 'stream_events',
          'stream_metrics', 'batch_ledger')
VALIDATED_RUNTIME = {'python': '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-producer-native-001-candidate/.venv/bin/python', 'java_home': '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage4-spark-runtime/deps-001/java/jdk-21.0.13.1+2-jre', 'broker_home': '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-kafka-runtime/connect-001-prepared/kafka_2.13-4.4.0', 'spark_python_root': '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-producer-native-001-candidate/.venv/lib/python3.13/site-packages', 'connector_jars': ['/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-kafka-runtime/connector-001/commons-pool2-2.13.1.jar', '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-kafka-runtime/connector-001/kafka-clients-3.9.2.jar', '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-kafka-runtime/connector-001/spark-sql-kafka-0-10_2.13-4.3.0.jar', '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-kafka-runtime/connector-001/spark-token-provider-kafka-0-10_2.13-4.3.0.jar']}
VALIDATED_RUNTIME_LINKS = {'/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-producer-native-001-candidate/.venv/bin/python': '/home/skh/.local/share/uv/python/cpython-3.13-linux-x86_64-gnu/bin/python3.13', '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage5-producer-native-001-candidate/.venv': '/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage4-spark-runtime/deps-001/.venv'}
SNAPSHOT_COLUMNS = {
    'progress': 'query_name run_generation topic partition start_offset next_offset commit_seq status window_us horizon_us future_tolerance_us checkpoint_generation start_intent_us max_event_time_us boundary_us end_offset_exclusive time_unit',
    'stage_batch': 'query_name batch_id topic partition offset record t_us kafka_ts_us raw_key raw_value',
    'received_records': 'query_name topic partition offset classification record t_us kafka_ts_us raw_key raw_value',
    'stream_events': 'query_name event_id event_time_us category topic partition offset record',
    'stream_metrics': 'query_name window_start_us window_end_us metric dim value finalized',
    'batch_ledger': 'query_name batch_id commit_seq topic partition lo hi count empty f_prev_us f_new_us',
}
NATIVE_IMPLEMENTATION_COMPLETE = True
NATIVE_GAPS = ()
PG_INSPECT_FORMAT = ('{"Id":{{json .Id}},"RestartCount":{{json .RestartCount}},'
                     '"State":{"Running":{{json .State.Running}},"OOMKilled":{{json .State.OOMKilled}},'
                     '"StartedAt":{{json .State.StartedAt}}}}')


class Hold(RuntimeError):
    """불확실한 권한·소유권·COMMIT·회수 상태를 보존한다."""


def require(condition, message):
    if not condition:
        raise Hold(message)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _pairs(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), 'duplicate JSON key')
    return result


def read_json(path):
    try:
        return json.loads(canonical_path(str(path)).read_text(encoding='utf-8'),
                          object_pairs_hook=_pairs,
                          parse_constant=lambda _: require(False, 'nonfinite JSON'))
    except (OSError, ValueError, RecursionError):
        raise Hold('required JSON unavailable/invalid') from None


def canonical_path(value, *, runtime_symlink=False):
    require(type(value) is str and value.startswith('/') and '\0' not in value,
            'absolute path required')
    path = Path(value)
    require(str(path) == value and '..' not in path.parts, 'noncanonical path')
    # 설정 파일 경로를 문자열로 묶는 것과 실제 비밀 파일 읽기는 구별한다.
    require(not any(p == '.git' or '.env' in p and p != '.env.example'
                    or 'credential' in p.lower() for p in path.parts), 'secret/Git path forbidden')
    if not runtime_symlink:
        require(not any(p.is_symlink() for p in (path, *path.parents)), 'symlink path forbidden')
    return path


def validated_runtime_path(value):
    path = canonical_path(value,runtime_symlink=True)
    for part in (path,*path.parents):
        if part.is_symlink():
            require(VALIDATED_RUNTIME_LINKS.get(str(part)) == str(part.readlink()),
                    'validated runtime symlink target changed')
    return path


def _digest(value):
    return type(value) is str and re.fullmatch('[0-9a-f]{64}', value) is not None


def exclusive_json(path, value):
    path = canonical_path(str(path))
    with path.open('x', encoding='utf-8') as stream:
        stream.write(json.dumps(value, ensure_ascii=True, allow_nan=False) + '\n')
        stream.flush()
        os.fsync(stream.fileno())


def disk_value(value, *, column=None):
    """알려진 Kafka byte 열만 명시적으로 가역 저장한다."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        require(column in ('key', 'value', 'raw_key', 'raw_value', 'key_bytes', 'value_bytes'), 'unknown binary column')
        return {'encoding': 'base64', 'value': base64.b64encode(bytes(value)).decode('ascii')}
    if type(value) is dict:
        return {k: disk_value(v, column=k) for k, v in value.items()}
    if type(value) in (tuple, list):
        return [disk_value(v, column=column) for v in value]
    require(value is None or type(value) in (str, int, bool, float), 'unsupported disk value')
    return value


def _case_ids():
    # DRAFT를 권한으로 해석하지 않는다. 제안된 정확한 식별자만 고정한다.
    tokens = ('1f02b29060924539852922b60abf31ba', '7fd5436b05b54ad38a3b161a03ee9b8a',
              'e0bd35071df044e0be52600bcc34e40c')
    names = ('before_DB_commit_partial_stage', 'after_DB_commit_before_Spark_checkpoint_commit',
             'owned_Kafka_broker_restart')
    cases = []
    for index, (token, name) in enumerate(zip(tokens, names), 1):
        generation = f'rnative001_f{index}_{token}'
        work = f'/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/s5-recovery-f{index}-{token}'
        cases.append(dict(fault_point=index, once_only=True, name=name, generation=generation,
                          topic='shop.events.replay.' + generation,
                          query_name='s5-recovery-' + generation, schema=f't2_s5r{index}_{token}',
                          work=work, lake=work + '/lake',
                          generation_dir=work + '/checkpoints/' + generation,
                          allocation='notcreated; schema collision must CREATE without IF NOT EXISTS and stop; owner marker and actualOID captured only at authorized creation',
                          logical_input_records=2))
    return cases


def broker_config(case):
    props = {
        'process.roles': 'broker,controller', 'node.id': '1',
        'controller.quorum.bootstrap.servers': '127.0.0.1:19097',
        'listeners': 'PLAINTEXT://127.0.0.1:19096,CONTROLLER://127.0.0.1:19097',
        'advertised.listeners': 'PLAINTEXT://127.0.0.1:19096',
        'log.dirs': case['work'] + '/broker-data', 'auto.create.topics.enable': 'false',
        'num.partitions': '1', 'log.message.timestamp.type': 'LogAppendTime',
        'log.retention.ms': '-1', 'log.retention.bytes': '-1',
        'offsets.topic.replication.factor': '1', 'transaction.state.log.replication.factor': '1',
        'transaction.state.log.min.isr': '1', 'controller.listener.names': 'CONTROLLER',
        'inter.broker.listener.name': 'PLAINTEXT',
        'listener.security.protocol.map': 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
    }
    return ''.join(k + '=' + v + '\n' for k, v in props.items())


def expected_commands(packet):
    home = Path(packet['runtime']['broker_home']) / 'bin'
    base = [str(home / 'kafka-topics.sh'), '--bootstrap-server', '127.0.0.1:19096']
    commands = {}
    for case in packet['cases']:
        key = str(case['fault_point'])
        config = case['work'] + '/broker.properties'
        commands[key] = {
            'format': [str(home / 'kafka-storage.sh'), 'format', '--standalone', '-t',
                       packet['cluster_ids'][key], '-c', config],
            'start': [str(home / 'kafka-server-start.sh'), config],
            'topic_create': base + ['--create', '--topic', case['topic'], '--partitions', '1',
                                   '--replication-factor', '1', '--config',
                                   'message.timestamp.type=LogAppendTime', '--config',
                                   'retention.ms=-1', '--config', 'retention.bytes=-1'],
            'topic_describe': base + ['--describe', '--topic', case['topic']],
        }
    return commands


def _required_runtime_files(packet):
    runtime = packet['runtime']
    required = {SELF, INPUT, OLD_HELPER, packet['resource_guard']}
    required.update(str(ROOT / p) for p in read_json(str(K / 'S5-RRUN-assignment.json'))['baseline_file_sha256'])
    required.add(runtime['python'])
    required.add(str(Path(runtime['python']).resolve(strict=True)))
    required.update(runtime['connector_jars'])
    # 기존 설치만 열거한다. 다운로드, import, 프로세스 실행은 없다.
    for base in (Path(runtime['java_home']), Path(runtime['broker_home']) / 'bin',
                 Path(runtime['broker_home']) / 'libs',
                 Path(runtime['spark_python_root']) / 'pyspark',
                 Path(runtime['spark_python_root']) / 'py4j'):
        require(base.is_dir(), 'missing pinned runtime directory')
        required.update(str(p) for p in base.rglob('*') if p.is_file() and '__pycache__' not in p.parts)
    site = Path(runtime['spark_python_root'])
    for package in ('psycopg','psycopg_binary','psycopg_c','pyarrow','numpy','pandas'):
        base = site/package
        if base.is_dir():
            required.update(str(p) for p in base.rglob('*') if p.is_file() and '__pycache__' not in p.parts)
    required.update(str(p) for p in (ROOT / 'src').rglob('*.py'))
    return required


def check_pins(packet, *, complete=True):
    pins = packet.get('pins')
    require(type(pins) is dict and bool(pins), 'missing pins')
    runtime = packet['runtime']
    roots = [runtime[k] for k in ('java_home', 'broker_home', 'spark_python_root')]
    for name, digest in pins.items():
        allowed_link = name == runtime['python'] or any(name.startswith(root + '/') for root in roots)
        path = canonical_path(name, runtime_symlink=allowed_link)
        require(_digest(digest) and path.is_file() and sha256(path) == digest, 'file pin mismatch')
    require(pins.get(INPUT) == INPUT_SHA256 and pins.get(OLD_HELPER) == OLD_HELPER_SHA256,
            'fixed input/helper pin mismatch')
    baseline = read_json(str(K / 'S5-RRUN-assignment.json'))['baseline_file_sha256']
    require(len(baseline) == 345, 'baseline count mismatch')
    require(all(pins.get(str(ROOT / name)) == digest for name, digest in baseline.items()),
            'baseline pins incomplete/changed')
    if complete:
        require(_required_runtime_files(packet) <= pins.keys(), 'incomplete source/runtime pins')


def check_destinations(packet, *, launcher_owned=False):
    outputs = packet.get('outputs')
    require(type(outputs) is dict and {'claim', 'result', 'runtime_log', 'stdout'} <= outputs.keys(),
            'missing exclusive output paths')
    paths = [canonical_path(v) for v in outputs.values()]
    paths += [canonical_path(c[k]) for c in packet['cases'] for k in ('work', 'lake', 'generation_dir')]
    require(len(paths) == len(set(paths)), 'output path collision')
    inputs = [canonical_path(p, runtime_symlink=True) for p in packet['pins']]
    for path in paths:
        if launcher_owned and str(path) == outputs['stdout']:
            # set -C 리다이렉션이 먼저 독점 생성한 stdout은 그 FD 자체로 확인한다.
            observed = path.stat()
            require(stat.S_ISREG(observed.st_mode) and observed.st_nlink == 1 and
                    observed.st_uid == os.getuid(), 'launcher stdout not an owned regular file')
            for fd in (1, 2):
                handle = os.fstat(fd)
                require(handle.st_dev == observed.st_dev and handle.st_ino == observed.st_ino,
                        'launcher stdout FD not bound')
        else:
            require(not path.exists() and not path.is_symlink(), 'destination already exists')
        require(not any(path == p or path in p.parents for p in inputs), 'output overlaps input')
    return True


def _check_pg(packet):
    pg = packet['pg']
    require(pg.get('container') == 'elp-stage0-postgres-1', 'PG container mismatch')
    require({k: pg.get(k) for k in ('driver_connections', 'executor_connections', 'lock_connections')}
            == dict(driver_connections=2, executor_connections=1, lock_connections=1),
            'explicit maximum owned PG connections required')
    for key in ('work_mem_bytes', 'maintenance_work_mem_bytes', 'growth_reserve_bytes'):
        require(type(pg.get(key)) is int and pg[key] > 0, 'explicit PG resource bound required')
    # 비밀 파일은 path literal만 검사한다. stat/read/import는 하지 않는다.
    settings_path = pg.get('settings_env_file')
    require(type(settings_path) is str and settings_path.startswith('/') and
            str(Path(settings_path)) == settings_path and '..' not in Path(settings_path).parts,
            'fixed settings env path required')
    require(pg.get('server_global_changes') is False, 'global PG settings forbidden')


def _check_argv(packet):
    python = packet['runtime']['python']
    driver = [python, '-I', '-B', SELF, '--packet', FINAL_PACKET, '--decision', FINAL_DECISION]
    require(packet.get('parent_argv') == driver, 'parent argv mismatch')
    workers = {f'{index}:{phase}': driver + ['--worker-case', str(index), '--worker-phase', phase]
               for index in (1, 2, 3) for phase in PHASE_AUTHORITY[str(index)]}
    require(packet.get('worker_argv') == workers, 'worker argv mismatch')
    cg = packet['cgroup']
    require(type(cg.get('unit')) is str and re.fullmatch(r's5-recovery-[a-z0-9-]+', cg['unit']),
            'dedicated cgroup unit required')
    require(type(cg.get('path')) is str and cg['path'].startswith('/') and
            cg['path'].endswith('/' + cg['unit'] + '.scope') and '..' not in Path(cg['path']).parts,
            'cgroup path mismatch')
    launcher = ['systemd-run', '--user', '--scope', '--unit=' + cg['unit'], '-p',
                'MemoryMax=' + str(CAPS['joint_bytes']), '-p', 'MemorySwapMax=0', '-p',
                'OOMPolicy=kill', *driver]
    require(packet.get('systemd_launcher') == launcher, 'systemd launcher mismatch')
    require(packet.get('stdout') == packet['outputs']['stdout'], 'stdout mismatch')
    require(packet.get('command') == 'set -C; ' + shlex.join(launcher) + ' > ' +
            shlex.quote(packet['stdout']) + ' 2>&1', 'exact command mismatch')


def resource_admission(packet, *, memory=None, record=None):
    """해시 검사한 동일 정책 bytes의 API를 호출한다. 기동·PG 연결은 없다.

    memory 주입은 준비 단계의 합성 계약 확인용이다. 실제 실행 전에는
    주입 없이 /proc 값을 새로 읽어 동일한 고정 cap 판정을 수행한다.
    """
    # 실패시점값만고정필드로남긴다. 예외본문/경로/환경은기록하지않는다.
    detail = dict(substage='policy_read', mem_total_bytes=None, mem_available_bytes=None,
                  budget_cap_bytes=None, required_cap_bytes=CAPS['joint_bytes'],
                  memory_input_kind='injected' if memory is not None else 'proc_meminfo')
    try:
        path = packet['resource_guard']
        source = canonical_path(path).read_bytes()
        detail['substage'] = 'policy_sha'
        require(hashlib.sha256(source).hexdigest() == packet['pins'].get(path),
                'resource source hash changed')
        detail['substage'] = 'policy_compile'
        module = types.ModuleType('_s5_recovery_pinned_resource')
        module.__file__ = path
        exec(compile(source, path, 'exec'), module.__dict__)
        detail['substage'] = 'policy_api'
        calculate = getattr(module, 'calculate_execution_budget', None)
        require(callable(calculate), 'resource budget API missing')
        detail['substage'] = 'memory_read'
        if memory is None:
            memory = {}
            for line in Path('/proc/meminfo').read_text(encoding='ascii').splitlines():
                match = re.fullmatch(r'(MemTotal|MemAvailable):\s+([0-9]+)\s+kB', line)
                if match:
                    require(match[1] not in memory, 'duplicate memory observation')
                    memory[match[1]] = int(match[2]) * 1024
        detail['substage'] = 'memory_validate'
        for key, field in (('MemTotal', 'mem_total_bytes'), ('MemAvailable', 'mem_available_bytes')):
            value = memory.get(key) if type(memory) is dict else None
            if type(value) is int and value >= 0:
                detail[field] = value
        require(type(memory) is dict and set(memory) == {'MemTotal', 'MemAvailable'},
                'memory observation missing')
        pg = packet['pg']
        connections = sum(pg[k] for k in ('driver_connections', 'executor_connections', 'lock_connections'))
        computed_growth = max(1024**3, connections*pg['work_mem_bytes']*4 + pg['maintenance_work_mem_bytes'])
        extra_growth = max(0, pg['growth_reserve_bytes']-computed_growth)
        detail['substage'] = 'budget_compute'
        budget = calculate(mem_available_bytes=memory['MemAvailable'],
            mem_total_bytes=memory['MemTotal'], pg_connections=connections,
            work_mem_bytes=pg['work_mem_bytes'], maintenance_work_mem_bytes=pg['maintenance_work_mem_bytes'],
            separate_service_caps=[extra_growth], installation_only=False)
        detail['substage'] = 'cap_check'
        value = budget.get('cap_bytes') if type(budget) is dict else None
        if type(value) is int and value >= 0:
            detail['budget_cap_bytes'] = value
        require(budget['cap_bytes'] >= CAPS['joint_bytes'], 'latest resource admission below frozen cap')
        return budget
    except Exception as error:
        if record is not None:
            try:
                record(dict(stage='resource:failure', error_type=type(error).__name__, **detail))
            except Exception:
                # 관측저장실패가원검사실패를덮지않게한다.
                pass
        raise


def prepare_check(packet_path, *, launcher_owned=False, worker_owned=False):
    """최종 경로의 prospective packet을 읽기만 하며 권한을 만들지 않는다."""
    require(str(packet_path) == FINAL_PACKET, 'literal final packet path required')
    packet = read_json(packet_path)
    require(packet.get('scope') == SCOPE and packet.get('final_packet') == FINAL_PACKET,
            'wrong packet scope/path')
    require(packet.get('self') == SELF and str(Path(__file__).absolute()) == SELF,
            'runner self path mismatch')
    require(packet.get('decision_path') == FINAL_DECISION, 'fresh decision path required')
    require(type(packet.get('execution_allowed')) is bool, 'boolean execution_allowed required')
    require(packet.get('source_root') == str(ROOT / 'src'), 'candidate source root mismatch')
    require(packet.get('caps') == CAPS and all(type(v) is int for v in packet['caps'].values()),
            'caps must match exact bounded phases')
    require(packet.get('phase_authority') == PHASE_AUTHORITY, 'phase authority mismatch')
    require(packet.get('cases') == _case_ids(), 'case identifiers/paths differ from fixed proposal')
    require(packet.get('input') == dict(path=INPUT, sha256=INPUT_SHA256, records=2), 'wrong input')
    require(sha256(canonical_path(INPUT)) == INPUT_SHA256, 'synthetic CSV hash mismatch')
    rows = list(csv.reader(io.StringIO(Path(INPUT).read_text(encoding='utf-8')), strict=True))
    require(len(rows) == 3 and all(len(row) == 9 for row in rows), 'exact two synthetic rows required')
    require(packet.get('replay') == dict(num=1, den=1, T0_offset_us=-1200000000,
                                       t0='first_original_us'), 'integer replay contract mismatch')
    require(packet.get('ports') == [19096, 19097] and
            packet.get('bootstrap_servers') == '127.0.0.1:19096', 'owned loopback endpoints required')
    runtime = packet['runtime']
    require(runtime == VALIDATED_RUNTIME, 'only previously validated runtime paths allowed')
    for key in ('python', 'java_home', 'broker_home', 'spark_python_root'):
        validated_runtime_path(runtime[key])
    jars = runtime['connector_jars']
    require(type(jars) is list and len(jars) == len(set(jars)) == 4, 'exact four connector jars required')
    for path in jars:
        canonical_path(path)
    canonical_path(packet['resource_guard'])
    _check_pg(packet)
    _check_argv(packet)
    # 선택한 terminal argv 해시는 전체 packet SHA를 통해 새 결정에 결속된다.
    if 'launcher_shell_argv_sha256' in packet:
        bound_hash = packet['launcher_shell_argv_sha256']
        require(type(bound_hash) is str and re.fullmatch(r'[0-9a-f]{64}', bound_hash) is not None,
                'invalid launcher shell argv hash')
    from uuid import UUID
    owners = packet.get('owner_tokens', {})
    require(set(owners) == {'1','2','3'} and len(set(owners.values())) == 3, 'three ownership UUIDs required')
    for token in owners.values():
        require(str(UUID(token)) == token, 'canonical ownership UUID required')
    expected_outputs = {f'{c["fault_point"]}:{phase}': phase_paths(c,phase)
                        for c in packet['cases'] for phase in PHASE_AUTHORITY[str(c['fault_point'])]}
    require(packet.get('phase_outputs') == expected_outputs, 'exact phase output paths not bound')
    require(packet.get('journal_paths') == {str(c['fault_point']):c['work']+'/producer.jsonl'
            for c in packet['cases']},'one exact journal per generation required')
    require({'preflight_log', 'failure_log'} <= packet['outputs'].keys(),
            'preflight sanitized audit outputs not bound')
    require(packet.get('commands') == expected_commands(packet), 'broker command mismatch')
    require(set(packet.get('broker_configs', {})) == {'1', '2', '3'}, 'missing broker config bytes')
    require(len(set(packet['cluster_ids'].values())) == 3 and
            all(re.fullmatch(r'[A-Za-z0-9_-]{22}', x) for x in packet['cluster_ids'].values()),
            'three new Kafka cluster ids required')
    # 별도 -t 값이옵션으로해석되지않도록실행전거부한다. 기존토큰을수선하지않는다.
    require(all(not x.startswith('-') for x in packet['cluster_ids'].values()),
            'cluster id unsafe for bound CLI argument')
    for case in packet['cases']:
        text = broker_config(case)
        require(packet['broker_configs'][str(case['fault_point'])] ==
                dict(path=case['work'] + '/broker.properties', bytes=text,
                     sha256=hashlib.sha256(text.encode()).hexdigest()), 'broker bytes not pinned')
    check_pins(packet)
    # 실제 정책 API도 호출해야 준비 성공이다. 합성 입력이며 실기동 admission은 아니다.
    resource_admission(packet, memory={'MemAvailable': 16*1024**3, 'MemTotal': 32*1024**3})
    if not worker_owned:
        check_destinations(packet, launcher_owned=launcher_owned)
    else:
        for value in packet['outputs'].values():
            canonical_path(value)
    return packet


def validate_authority(packet_path, decision_path, argv):
    """새 결정, 전체 argv, packet SHA와 각 phase의 권한을 함께 확인한다."""
    require(str(decision_path) == FINAL_DECISION, 'literal new decision path required')
    packet = prepare_check(packet_path, launcher_owned=True)
    decision = read_json(decision_path)
    require(packet['execution_allowed'] is True and decision.get('allow') is True,
            'execution disabled/denied')
    require(decision.get('scope') == SCOPE and decision.get('decision_path') == FINAL_DECISION,
            'decision scope/self mismatch')
    require(decision.get('packet_sha256') == sha256(packet_path), 'packet hash mismatch')
    require(list(argv) == packet['parent_argv'], 'actual argv mismatch')
    for key in ('systemd_launcher', 'command', 'worker_argv', 'phase_authority', 'outputs', 'caps'):
        require(decision.get(key) == packet[key], 'decision binding mismatch: ' + key)
    return packet, decision


def self_cgroup(pid='self'):
    lines = Path(f'/proc/{pid}/cgroup').read_text(encoding='ascii').splitlines()
    require(len(lines) == 1 and lines[0].startswith('0::/'), 'unified cgroup required')
    return lines[0][3:]


def check_cgroup(packet, cgroup_root=None):
    current = self_cgroup()
    require(current == packet['cgroup']['path'], 'cgroup ownership mismatch')
    root = Path(cgroup_root) if cgroup_root is not None else Path('/sys/fs/cgroup') / current.lstrip('/')
    observed = {k: (root / k).read_text(encoding='ascii').strip()
                for k in ('memory.max', 'memory.swap.max', 'memory.oom.group')}
    require(observed == {'memory.max': str(CAPS['joint_bytes']),
                         'memory.swap.max': '0', 'memory.oom.group': '1'}, 'cgroup limits mismatch')
    return observed


def process_identity(pid):
    require(type(pid) is int and pid > 0, 'positive owned PID required')
    text = Path(f'/proc/{pid}/stat').read_text()
    fields = text[text.rfind(')') + 2:].split()
    return dict(pid=pid, ppid=int(fields[1]), startticks=int(fields[19]), cgroup=self_cgroup(pid),
                argv=Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')[:-1])


def public_identity(identity):
    return {k: v for k, v in identity.items() if k != 'argv'}


class PreflightHold(Hold):
    """원문 예외 대신 고정 코드·단계·PID·소유 판정만 전달한다."""
    def __init__(self, reason_code, stage, pid, ownership, mismatch_fields=None):
        self.reason_code, self.stage = reason_code, stage
        self.pid, self.ownership = pid, ownership
        self.mismatch_fields = _checked_mismatch_fields(mismatch_fields)
        super().__init__(reason_code)


_PREFLIGHT_REASONS = frozenset({'BEGIN', 'OK', 'CHECK_FAILED', 'OWNED_LAUNCHER',
    'RELATED_PROCESS', 'PROCESS_IDENTITY_UNKNOWN', 'PROCESS_IDENTITY_CHANGED'})
_PREFLIGHT_STAGES = frozenset({'authority', 'cgroup', 'resource', 'pg_identity',
    'related_process_scan', 'ports', 'schema_collision', 'complete', 'unknown'})

_PREFLIGHT_MISMATCH_FIELDS = frozenset({'argv', 'argv_flags', 'argv_command', 'uid',
    'pid', 'ppid', 'startticks', 'cgroup', 'unit', 'identity_read', 'identity_shape',
    'ancestor_chain'})


def _checked_mismatch_fields(fields):
    """불일치 값 대신 고정된 필드명만 증거에 허용한다."""
    if fields is None:
        return None
    require(type(fields) in (list, tuple) and bool(fields)
            and all(type(field) is str and field in _PREFLIGHT_MISMATCH_FIELDS for field in fields),
            'invalid preflight mismatch fields')
    return tuple(sorted(set(fields)))


def preflight_event(record, reason_code, stage, pid, ownership, mismatch_fields=None):
    """argv·환경·원문 예외는 logger에 전달하지 않는다."""
    require(reason_code in _PREFLIGHT_REASONS and stage in _PREFLIGHT_STAGES,
            'invalid preflight evidence code')
    require(type(pid) is int and pid > 0 and ownership in ('owned', 'unowned', 'unknown', 'driver'),
            'invalid preflight evidence identity')
    fields = _checked_mismatch_fields(mismatch_fields)
    if record is not None:
        event = dict(reason_code=reason_code, stage=stage, pid=pid, ownership=ownership)
        if fields is not None:
            event['mismatch_fields'] = list(fields)
        record(event)


def launcher_process_identity(pid):
    """/proc의 동일 PID 신원에 실제 소유 UID를 함께 읽는다."""
    return dict(process_identity(pid), uid=Path(f'/proc/{pid}').stat().st_uid)


def scan_related_processes(packet, *, driver_pid=None, identity_reader=None,
                           proc_entries=None, record=None):
    """정확한 연속 조상 launcher만 제외하고 별개 관련 작업은 거부한다."""
    driver_pid = os.getpid() if driver_pid is None else driver_pid
    reader = launcher_process_identity if identity_reader is None else identity_reader
    stage = 'related_process_scan'
    def reject(code, pid, ownership='unknown', mismatch_fields=None):
        preflight_event(record, code, stage, pid, ownership, mismatch_fields)
        raise PreflightHold(code, stage, pid, ownership, mismatch_fields)
    def changed_fields(now, saved):
        # 실제 달라진 신원 필드명만 남기고 값이나 argv는 보관하지 않는다.
        return [key for key in ('argv', 'uid', 'pid', 'ppid', 'startticks', 'cgroup')
                if now.get(key) != saved.get(key)] or ['identity_shape']
    def reread(saved):
        now = identity(saved['pid'])
        if now != saved:
            reject('PROCESS_IDENTITY_CHANGED', saved['pid'],
                   mismatch_fields=changed_fields(now, saved))
    def identity(pid):
        try:
            value = reader(pid)
            valid = (type(value) is dict and value.get('pid') == pid
                and all(type(value.get(k)) is int for k in ('pid', 'ppid', 'startticks', 'uid'))
                and value['pid'] > 0 and value['ppid'] >= 0 and value['ppid'] != pid
                and value['startticks'] > 0 and value['uid'] >= 0
                and type(value.get('cgroup')) is str and value['cgroup'].startswith('/')
                and type(value.get('argv')) is list and bool(value['argv'])
                and all(type(x) is bytes and b'\0' not in x for x in value['argv']))
        except Exception:
            reject('PROCESS_IDENTITY_UNKNOWN', pid, mismatch_fields=['identity_read'])
        if not valid:
            reject('PROCESS_IDENTITY_UNKNOWN', pid, mismatch_fields=['identity_shape'])
        return value
    driver = identity(driver_pid)
    expected_driver = [os.fsencode(x) for x in packet['parent_argv']]
    if (driver['argv'] != expected_driver or driver['uid'] != os.getuid()
            or driver['cgroup'] != packet['cgroup']['path']):
        reject('PROCESS_IDENTITY_UNKNOWN', driver_pid, mismatch_fields=[
            key for key, expected in (('argv', expected_driver), ('uid', os.getuid()),
                ('cgroup', packet['cgroup']['path'])) if driver[key] != expected])
    expected_launcher = [os.fsencode(x) for x in packet['systemd_launcher']]
    unit = os.fsencode('--unit=' + packet['cgroup']['unit'])
    if expected_launcher.count(unit) != 1:
        reject('PROCESS_IDENTITY_UNKNOWN', driver_pid, mismatch_fields=['unit'])
    bound_hash = packet.get('launcher_shell_argv_sha256')
    if 'launcher_shell_argv_sha256' in packet and not (type(bound_hash) is str
            and re.fullmatch(r'[0-9a-f]{64}', bound_hash) is not None):
        reject('PROCESS_IDENTITY_UNKNOWN', driver_pid, mismatch_fields=['argv'])
    def exact_launcher(argv):
        systemd = (len(argv) == len(expected_launcher)
            and argv[0] in (expected_launcher[0], b'/usr/bin/systemd-run', b'/bin/systemd-run')
            and argv[1:] == expected_launcher[1:])
        shell = (len(argv) == 3 and argv[0] in
            (b'/bin/bash', b'/usr/bin/bash', b'bash', b'/bin/sh', b'/usr/bin/sh', b'sh')
            and argv[1] in (b'-c', b'-lc') and argv[2] == os.fsencode(packet['command']))
        # 본문 해석 없이 NUL 종료 전체 argv의 정확한 해시만 대조한다.
        terminal = (bound_hash is not None and len(argv) == 3 and argv[0] in
            (b'/bin/bash', b'/usr/bin/bash', b'bash', b'/bin/sh', b'/usr/bin/sh', b'sh')
            and argv[1] == b'-lic'
            and hashlib.sha256(b'\0'.join(argv) + b'\0').hexdigest() == bound_hash)
        return systemd or shell or terminal
    stopped = {}
    allowed, chain = {}, {driver_pid: driver}
    child = driver
    for _ in range(64):
        pid = child['ppid']
        if pid <= 1:
            break
        if pid in chain:
            reject('PROCESS_IDENTITY_UNKNOWN', pid, mismatch_fields=['ancestor_chain'])
        parent = identity(pid)
        if parent['startticks'] > child['startticks']:
            reject('PROCESS_IDENTITY_UNKNOWN', pid, mismatch_fields=['startticks'])
        if not exact_launcher(parent['argv']):
            stopped[pid] = ['argv']
            break  # 다른 조상을 포괄적으로 허용하지 않는다.
        if parent['uid'] != driver['uid']:
            reject('PROCESS_IDENTITY_UNKNOWN', pid, mismatch_fields=['uid'])
        reread(child)
        reread(parent)
        allowed[pid] = parent
        chain[pid] = parent
        child = parent
    else:
        reject('PROCESS_IDENTITY_UNKNOWN', child['pid'], mismatch_fields=['ancestor_chain'])
    entries = Path('/proc').iterdir() if proc_entries is None else proc_entries
    for directory in entries:
        if not directory.name.isdecimal() or int(directory.name) == driver_pid:
            continue
        pid = int(directory.name)
        try:
            raw = (directory / 'cmdline').read_bytes()
        except FileNotFoundError:
            continue
        except OSError:
            reject('PROCESS_IDENTITY_UNKNOWN', pid, mismatch_fields=['identity_read'])
        # 이전 고정본의 별개 driver도 같은 실행 family로 보수적으로 거부한다.
        related = (b'/scripts/run_s5_stream_recovery_001.py' in raw or SELF.encode() in raw
            or any(c['work'].encode() in raw or c['generation'].encode() in raw
                   for c in packet['cases']))
        if not related:
            continue
        now = identity(pid)
        if raw != b'\0'.join(now['argv']) + b'\0':
            reject('PROCESS_IDENTITY_CHANGED', pid, mismatch_fields=['argv'])
        if pid not in allowed:
            reject('RELATED_PROCESS', pid, 'unowned', stopped.get(pid, ['ancestor_chain']))
        if now != allowed[pid]:
            reject('PROCESS_IDENTITY_CHANGED', pid, mismatch_fields=changed_fields(now, allowed[pid]))
        for saved in chain.values():
            reread(saved)
        preflight_event(record, 'OWNED_LAUNCHER', stage, pid, 'owned')
    for saved in chain.values():
        reread(saved)
    return sorted(allowed)


def wait_owned(proc, *, timeout, stage, record):
    require(type(timeout) is int and 0 < timeout <= 90, 'bounded owned wait required')
    record(dict(stage=stage + ':before_wait', pid=proc.pid, reaped=False))
    try:
        code = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        record(dict(stage=stage + ':timeout', pid=proc.pid, reaped=False, status='HOLD'))
        return False
    record(dict(stage=stage + ':after_wait', pid=proc.pid, exit=code, reaped=True))
    return True


def teardown_native(spark, gateway, gateway_proc, *, timeout, record, query=None):
    """query→Spark→gateway→stdin→wait 순서를 지킨다. 불명 상태는 보존한다."""
    require(timeout == CAPS['gateway_wait_seconds'], 'gateway wait cap mismatch')
    try:
        if query is not None:
            record(dict(stage='query:before_stop', query_id=str(query.id), run_id=str(query.runId)))
            query.stop()
            require(query.isActive is False, 'query stop unknown')
            record(dict(stage='query:stopped'))
        record(dict(stage='spark:before_stop'))
        spark.stop()
        record(dict(stage='spark:stopped'))
        gateway.shutdown()
        record(dict(stage='gateway:shutdown', pid=gateway_proc.pid))
        gateway_proc.stdin.close()
        record(dict(stage='gateway:stdin_closed', pid=gateway_proc.pid))
        return (wait_owned(gateway_proc, timeout=timeout, stage='gateway', record=record)
                and gateway_proc.returncode == 0)
    except BaseException as exc:
        record(dict(stage='gateway:unknown', status='HOLD', error_type=type(exc).__name__))
        return False


def stop_owned_broker(proc, *, identity, worker_reaped, gateway_reaped, timeout, record):
    require(timeout == CAPS['broker_wait_seconds'], 'broker wait cap mismatch')
    if worker_reaped is not True or gateway_reaped is not True:
        record(dict(stage='broker:preserved', pid=proc.pid, reaped=False, status='HOLD'))
        return False
    try:
        now = process_identity(proc.pid)
        require(now == identity and now['ppid'] == os.getpid(), 'broker ownership unknown')
        require(b'kafka.Kafka' in now['argv'], 'not an owned Kafka JVM')
        record(dict(stage='broker:before_terminate', **public_identity(now), reaped=False))
        proc.terminate()
        reaped = wait_owned(proc, timeout=timeout, stage='broker', record=record)
        clean = reaped and type(proc.returncode) is int and proc.returncode in (0, 143, -15)
        record(dict(stage='broker:exit_checked', pid=proc.pid, reaped=reaped,
                    exit=proc.returncode, status='CLEAN_EXIT' if clean else 'HOLD'))
        return clean
    except (OSError, Hold) as exc:
        record(dict(stage='broker:unknown', pid=proc.pid, status='HOLD', error_type=type(exc).__name__))
        return False


def load_safe_helper(name):
    """고정한 기존 helper 함수 하나만 AST에서 컴파일한다. gate/import는 실행하지 않는다."""
    allowed = {'wait_until_us', 'public_identity'}
    require(name in allowed, 'old entrypoint/gate reuse forbidden')
    source = Path(OLD_HELPER).read_bytes()
    require(hashlib.sha256(source).hexdigest() == OLD_HELPER_SHA256, 'old helper source changed')
    nodes = [node for node in ast.parse(source, OLD_HELPER).body
             if isinstance(node, ast.FunctionDef) and node.name == name]
    require(len(nodes) == 1, 'helper missing')
    namespace = dict(time=time, require=require)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), OLD_HELPER, 'exec'), namespace)
    return namespace[name]


def verify_raw_readback(spark, backend, *, reader_id, physical_partition, max_records=2):
    """공개 reading pin 안에서 manifest가 제공한 Parquet만 읽는다."""
    require(max_records == 2, 'RAW cap mismatch')
    with backend.reading(reader_id, 'bronze_stream', physical_partition, verify=True) as (manifest, files):
        parquet = [str(p) for p in files if p.suffix == '.parquet']
        require(bool(parquet), 'RAW contains no Parquet data')
        rows = spark.read.parquet(*parquet).limit(max_records + 1).collect()
        require(len(rows) <= max_records, 'RAW record cap exceeded')
        return dict(version=manifest.version, rows=[r.asDict(recursive=True) for r in rows])


def make_failure_callback(*, case, phase, real_callback, backend, lock_factory,
                          connection_factory, store, record_fault):
    """실제 callback의 owned worker 한 곳에만 적용하는 작은 장애 hook.

    1번은 driver에서 실제 stage API를 두 번 호출한다. executor task 재시도
    관측이라고 주장하지 않는다. 2번은 실제 callback 정상 반환 뒤에만 실패한다.
    """
    require(case['fault_point'] in (1, 2) and phase == 'expected_fault', 'invalid failure phase')
    injected = False

    def callback(raw_df, batch_id):
        nonlocal injected
        from ingest.stream_input import normalize_kafka_batch
        from ingest.stream_raw import publish_raw_kafka_batch
        from ingest.stream_store import stage_stream_records
        if injected or not raw_df.take(1):
            return real_callback(raw_df, batch_id)
        if case['fault_point'] == 1:
            receipt = publish_raw_kafka_batch(backend, raw_df, run_generation=store.run_generation,
                query_name=store.query_name, batch_id=batch_id, kafka_partition=store.partition,
                lock_factory=lock_factory)
            normalized = normalize_kafka_batch(raw_df, run_generation=store.run_generation)
            row = normalized.orderBy('offset').limit(1).collect()[0].asDict(recursive=True)
            row = {k: v for k, v in row.items() if k not in ('topic', 'partition')}
            with connection_factory() as conn:
                first = stage_stream_records(conn, store, batch_id=batch_id, records=[row])
                second = stage_stream_records(conn, store, batch_id=batch_id, records=[row])
            require(first == second == dict(status='staged', count=1), 'stage hook result unknown')
            facts = dict(raw=receipt, stage_calls=2, stage_count=1, executor_retry_observed=False)
        else:
            facts = real_callback(raw_df, batch_id)
            require(facts.get('sink', {}).get('status') == 'committed', 'DB commit not confirmed')
        injected = True
        record_fault(dict(fault_point=case['fault_point'], batch_id=batch_id,
                          planned_fault=True, commit_known=True, observations=facts))
        raise PlannedFault(case['fault_point'], batch_id)

    return callback


class PlannedFault(RuntimeError):
    def __init__(self, fault_point, batch_id):
        self.fault_point, self.batch_id = fault_point, batch_id
        super().__init__(f'S5_RECOVERY_PLANNED_{fault_point}_{batch_id}')


def _teardown_verified(value):
    require(type(value) is dict and all(value.get(k) is True for k in
            ('query_stopped', 'worker_reaped', 'gateway_reaped')) and value.get('gateway_exit') == 0,
            'query/worker/gateway stop and reap unknown')


def worker_phase(packet, case, phase, *, boundary):
    """한 phase만 수행한다. 예상 밖 실패나 COMMIT 불명은 다음 phase를 막는다."""
    index = case['fault_point']
    require(phase in PHASE_AUTHORITY[str(index)], 'phase not authorized')
    result = boundary.execute_phase(case, phase)
    require(type(result) is dict and result.get('commit_known') is True, 'COMMIT unknown')
    if phase == 'expected_fault':
        require(result.get('planned_fault') is True and result.get('fault_point') == index,
                'unplanned failure cannot resume')
        require(type(result.get('batch_id')) is int and result['batch_id'] >= 0,
                'actual failed batch required')
    elif phase == 'planned_resume':
        require(result.get('planned_fault') is False and result.get('next_offset') == 2,
                'resume incomplete')
    else:
        require(result.get('next_offset') == 1 and result.get('checkpoint_committed') is True
                and result.get('query_alive') is True, 'first checkpoint/query not confirmed')
        restarted = boundary.restart_broker(case, result)
        require(type(restarted) is dict and restarted.get('restart_count') == 1 and
                all(restarted.get(k) is True for k in ('old_reaped', 'ready', 'query_alive', 'same_data')),
                'owned broker restart incomplete')
        result = boundary.execute_phase(case, 'after_restart')
        require(result.get('commit_known') is True and result.get('next_offset') == 2
                and result.get('query_alive') is True, 'same query recovery incomplete')
    _teardown_verified(boundary.teardown(case, phase))
    require(boundary.verify_phase(case, phase, result) is True, 'phase evidence incomplete')
    return result


ACCEPTANCE_FLAGS = (
    'independent_admin_interval', 'producer_journal_checked', 'raw_received_ledger_exact',
    'raw_bytes_timestamp_equal', 'schema_oid_unchanged', 'physical_checkpoint_verified',
    'query_identity_verified', 'finalized_history_verified', 'post_finalize_refused',
    'finalize_already_unchanged', 'ref_audit_passed', 'broker_reaped', 'worker_reaped',
    'gateway_reaped', 'foreign_generation_native_evidence',
)


def phase_paths(case, phase):
    root = case['work'] + '/' + phase
    return {k: root + '/' + name for k, name in dict(
        claim='claim.json', result='result.json', worker_log='worker.log',
        gateway_log='gateway.log', error='query-error.txt').items()}


class PGFactory:
    """직렬화할 상태는 공개 경로·상한·권한 해시뿐이다. 비밀값은 호출 지역변수다."""
    def __init__(self, settings_env_file, pg, authority):
        self.settings_env_file = settings_env_file
        self.pg = {k: pg[k] for k in ('work_mem_bytes', 'maintenance_work_mem_bytes')}
        self.authority = dict(authority)
        self.authority.setdefault('settings_env_file',settings_env_file)
        self.authority.setdefault('pg_session_bounds',dict(self.pg))

    def __call__(self):
        return self.open(NativeProvider())

    def open(self, provider):
        require(self.settings_env_file == self.authority['settings_env_file'] and
                self.pg == self.authority['pg_session_bounds'], 'factory configuration authority mismatch')
        provider.check_factory_authority(self.authority)
        values = provider.read_settings(self.settings_env_file)
        try:
            conn = provider.connect(values)
        finally:
            values.clear()
        try:
            # 해당 factory가 방금 만든 연결에만 session 설정한다.
            conn.execute("SELECT set_config('work_mem', %s, false), "
                         "set_config('maintenance_work_mem', %s, false), "
                         "set_config('statement_timeout','5000',false), "
                         "set_config('lock_timeout','1000',false)",
                         (str(self.pg['work_mem_bytes']) + 'B',
                          str(self.pg['maintenance_work_mem_bytes']) + 'B'))
            return conn
        except BaseException:
            conn.close()
            raise Hold('owned PG session setup failed') from None


def factory_authority(packet, packet_path, decision_path):
    return dict(scope=SCOPE,packet_path=str(packet_path), decision_path=str(decision_path),
                packet_sha256=sha256(packet_path), decision_sha256=sha256(decision_path),
                cgroup=packet['cgroup']['path'],settings_env_file=packet['pg']['settings_env_file'],
                pg_session_bounds={k:packet['pg'][k] for k in ('work_mem_bytes','maintenance_work_mem_bytes')})


class NativeProvider:
    """외부 IO만 모은 지연 경계. 시험 provider는 이 경계만 대체한다."""
    def api(self, name):
        modules = {
            'create_stream_store': 'ingest.stream_store', 'StreamStore': 'ingest.stream_store',
            'stage_stream_records': 'ingest.stream_store', 'commit_stream_batch': 'ingest.stream_store',
            'finalize_stream': 'ingest.stream_store',
            'create_checkpoint_files': 'ingest.stream_checkpoint_io',
            'evaluate_checkpoint_start': 'ingest.stream_checkpoint',
            'observe_checkpoint_files': 'ingest.stream_checkpoint_io',
            'start_kafka_query': 'ingest.stream_query',
            'make_raw_preserving_foreach_batch': 'ingest.stream_raw',
            'publish_raw_kafka_batch': 'ingest.stream_raw', 'raw_partition_name': 'ingest.stream_raw',
            'normalize_kafka_batch': 'ingest.stream_input',
            'run_interval_producer': 'ingest.stream_controller',
            'capture_replay_end': 'ingest.stream_admin', 'read_producer_manifest': 'ingest.stream_manifest',
            'source_event_id': 'ingest.identity', 'iter_bronze_replay_rows': 'ingest.stream_bronze',
            'input_fingerprint': 'ingest.fault_identity', 'audit_stream_snapshot': 'ingest.stream_reference',
            'LocalBackend': 'lake_io.local', 'DatasetPolicy': 'lake_io.policy',
            'PartitionLock': 'lake_io.lock',
        }
        return getattr(importlib.import_module(modules[name]), name)

    def clock_us(self):
        return time.time_ns() // 1000

    def monotonic(self):
        return time.monotonic()

    def sleep(self, seconds):
        time.sleep(seconds)

    def read_settings(self, path):
        # 이 메서드는 승인된 PGFactory 호출 내부에서만 도달한다.
        values = {}
        for line in Path(path).read_text(encoding='utf-8').splitlines():
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            if line.startswith('export '):
                line = line[7:]
            key, separator, raw = line.partition('=')
            require(separator and re.fullmatch(r'[A-Z_][A-Z_0-9]*', key.strip()), 'settings syntax')
            if key.strip() not in ('POSTGRES_DB', 'POSTGRES_USER', 'POSTGRES_PASSWORD', 'POSTGRES_PORT'):
                continue
            # 변수 확장·명령 실행은 하지 않는다. 값은 출력/환경/객체에 남기지 않는다.
            parsed = shlex.split(raw, comments=True)
            require(len(parsed) <= 1 and key.strip() not in values, 'settings duplicate/syntax')
            values[key.strip()] = parsed[0] if parsed else ''
        require(all(values.get(k) for k in ('POSTGRES_DB', 'POSTGRES_USER', 'POSTGRES_PASSWORD')),
                'required PG settings absent')
        return values

    def connect(self, values):
        require(values.get('POSTGRES_PORT','55432') == '55432', 'existing PG endpoint mismatch')
        import psycopg
        try:
            return psycopg.connect(host='127.0.0.1', port=values.get('POSTGRES_PORT', '55432'),
                dbname=values['POSTGRES_DB'], user=values['POSTGRES_USER'],
                password=values['POSTGRES_PASSWORD'], autocommit=True, connect_timeout=5)
        except psycopg.Error:
            raise Hold('PG connection failed; details redacted') from None

    def check_factory_authority(self, authority):
        require(authority['packet_path'] == FINAL_PACKET and authority['decision_path'] == FINAL_DECISION,
                'factory final authority paths')
        require(sha256(FINAL_PACKET) == authority['packet_sha256'] and
                sha256(FINAL_DECISION) == authority['decision_sha256'], 'factory authority bytes changed')
        packet = read_json(FINAL_PACKET)
        require(packet['pg']['settings_env_file'] == authority['settings_env_file'] and
                {k:packet['pg'][k] for k in ('work_mem_bytes','maintenance_work_mem_bytes')} ==
                authority['pg_session_bounds'], 'factory PG configuration changed')
        decision = read_json(FINAL_DECISION)
        require(decision.get('allow') is True and decision.get('scope') == SCOPE and
                decision.get('packet_sha256') == authority['packet_sha256'] and
                self_cgroup() == authority['cgroup'], 'factory authority denied')

    def snapshot(self, conn, store):
        from psycopg import sql
        from psycopg.rows import dict_row
        # 동일 트랜잭션에서 현재 관측을 읽는다. callback 완료 뒤 호출하므로
        # 이 worker의 다음 callback과 경쟁하지 않는다.
        result = {}
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                for name in TABLES:
                    limit = 9 if name == 'batch_ledger' else 5 if name == 'stream_metrics' else 3
                    ordering = ('commit_seq',) if name == 'batch_ledger' else \
                               ('window_start_us','metric','dim') if name == 'stream_metrics' else \
                               ('query_name',) if name == 'progress' else \
                               ('batch_id','offset') if name == 'stage_batch' else ('offset',)
                    cur.execute(sql.SQL('SELECT {} FROM {} ORDER BY {} LIMIT %s').format(
                        sql.SQL(',').join(sql.Identifier(column) for column in SNAPSHOT_COLUMNS[name].split()),
                        sql.Identifier(store.schema,name),
                        sql.SQL(',').join(sql.Identifier(column) for column in ordering)), (limit,))
                    rows = [dict(r) for r in cur.fetchall()]
                    require(len(rows) < limit, 'PG snapshot cap exceeded')
                    result[name] = rows
        require(len(result['progress']) == 1, 'progress identity missing')
        return result

    def pg_identity(self, conn, store):
        from psycopg.rows import dict_row
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT n.oid AS schema_oid,pg_get_userbyid(n.nspowner) AS owner,"
                        "obj_description(n.oid,'pg_namespace') AS marker,c.relname,c.oid "
                        "FROM pg_namespace n JOIN pg_class c ON c.relnamespace=n.oid "
                        "WHERE n.nspname=%s AND c.relkind='r' ORDER BY c.relname", (store.schema,))
            rows = [dict(r) for r in cur.fetchall()]
        expected = dict(schema_oid=store.schema_oid, owner=store.owner, marker=store.marker)
        require(len(rows) == len(TABLES) and all(all(r[k] == v for k, v in expected.items()) for r in rows)
                and {r['relname']: r['oid'] for r in rows} == store.relation_oids,
                'owned schema/OID identity changed')
        return expected

    def physical_checkpoint(self, case):
        public = self.api('observe_checkpoint_files')(case['generation_dir'])
        root = canonical_path(case['generation_dir'] + '/checkpoint')
        logs = {}
        for name in ('offsets', 'commits'):
            directory = root / name
            numbers = sorted(int(p.name) for p in directory.iterdir() if p.name.isdecimal()) if directory.exists() else []
            require(len(numbers) <= CAPS['max_batches'] and all(n >= 0 for n in numbers), 'checkpoint cap')
            logs[name] = {}
            for number in numbers:
                path = canonical_path(str(directory / str(number)))
                require(path.stat().st_size <= 65536, 'checkpoint file cap')
                logs[name][str(number)] = path.read_text(encoding='utf-8')
        metadata = root / 'metadata'
        query_id = read_json(str(metadata))['id'] if metadata.exists() else None
        return dict(public=public, logs=logs, query_id=query_id)

    def backend(self, case):
        return self.api('LocalBackend')(case['lake'], policy=self.api('DatasetPolicy')('real'))

    @contextmanager
    def query_callback(self, factory):
        # worker 프로세스의 start_kafka_query가 callback을 구성하는 동안만 교체.
        module = importlib.import_module('ingest.stream_query')
        original = module.make_raw_preserving_foreach_batch
        module.make_raw_preserving_foreach_batch = factory
        try:
            yield
        finally:
            module.make_raw_preserving_foreach_batch = original

    def start_spark(self, packet, case, phase, record):
        from pyspark import SparkConf, SparkContext
        from pyspark.sql import SparkSession
        import pyspark.java_gateway as gm
        import pyspark
        import py4j
        site = Path(packet['runtime']['spark_python_root']).resolve(strict=True)
        require(Path(pyspark.__file__).resolve().parent == site / 'pyspark' and
                Path(py4j.__file__).resolve().parent == site / 'py4j', 'unpinned Spark install')
        require(SparkContext._gateway is None and SparkContext._active_spark_context is None,
                'existing Spark gateway forbidden')
        conf = SparkConf().setAll([
            ('spark.master', 'local[1]'), ('spark.app.name', case['query_name']),
            ('spark.driver.memory', '512m'), ('spark.executor.memory', '512m'),
            ('spark.ui.enabled', 'false'), ('spark.driver.host', '127.0.0.1'),
            ('spark.driver.bindAddress', '127.0.0.1'), ('spark.sql.session.timeZone', 'UTC'),
            ('spark.jars', ','.join(packet['runtime']['connector_jars'])),
            ('spark.driver.extraClassPath', ':'.join(packet['runtime']['connector_jars'])),
            ('spark.task.maxFailures', '1'), ('spark.stage.maxConsecutiveAttempts', '1'),
            ('spark.stage.maxAttempts', '1'), ('spark.sql.shuffle.partitions', '1'),
            ('spark.sql.streaming.stopTimeout', '20000'),
            ('spark.sql.warehouse.dir', case['work'] + '/warehouse')])
        log = Path(phase_paths(case, phase)['gateway_log']).open('xb', buffering=0)
        original = gm.Popen
        def owned_popen(*args, **kwargs):
            proc = original(*args, **kwargs)
            record(dict(stage='gateway:spawned', **public_identity(process_identity(proc.pid)),
                        argv=list(args[0]), reaped=False))
            return proc
        gm.Popen = owned_popen
        try:
            gateway = gm.launch_gateway(conf, popen_kwargs=dict(stdout=log, stderr=log))
        finally:
            gm.Popen = original
            log.close()
        require(gateway.proc is not None, 'must own new gateway')
        SparkContext._gateway, SparkContext._jvm = gateway, gateway.jvm
        spark = SparkSession.builder.config(conf=conf).getOrCreate()
        require(spark.sparkContext.master == 'local[1]' and not spark.streams.active, 'Spark context mismatch')
        require(gateway.jvm.org.apache.kafka.common.utils.AppInfoParser.getVersion() == '3.9.2',
                'Kafka SDK version mismatch')
        return spark, gateway, gateway.proc

    def make_factory(self, packet, authority):
        return PGFactory(packet['pg']['settings_env_file'], packet['pg'], authority)

    def verify_factory(self, factory):
        import pyspark.cloudpickle as cloudpickle
        import builtins
        previous = builtins.__import__
        paths = list(sys.path)
        def source_only_import(name, *args, **kwargs):
            require(name.split('.')[0] != 'tests', 'factory depends on tests')
            return previous(name, *args, **kwargs)
        try:
            sys.path[:] = [s for s in paths if Path(s).name != 'tests']
            builtins.__import__ = source_only_import
            restored = cloudpickle.loads(cloudpickle.dumps(factory))
            require(callable(restored) and vars(restored) == vars(factory), 'factory roundtrip mismatch')
        finally:
            builtins.__import__ = previous
            sys.path[:] = paths
        return True

    def write_json(self, path, value):
        exclusive_json(path, disk_value(value))

    def read_json(self, path):
        return read_json(path)

    def fixture(self, packet):
        from ingest.stream_wire import _utc_us, _ORIGINAL_TIME
        rows = list(csv.reader(io.StringIO(Path(INPUT).read_text(encoding='utf-8')), strict=True))
        require(sha256(INPUT) == INPUT_SHA256, 'worker input bytes changed')
        raw = []
        originals = [_utc_us(r[0], _ORIGINAL_TIME, fractional=False) for r in rows[1:]]
        bounds = [min(originals), max(originals) + 1]
        require(len(originals) == 2 and originals[1] - originals[0] == 1200000000, 'fixture interval')
        for index, values in enumerate(rows[1:], 1):
            raw.append(dict(zip(rows[0], values), source_file_id=INPUT_SHA256, source_record_no=index,
                source_event_id=self.api('source_event_id')(INPUT_SHA256, index), event_date=values[0][:10]))
        return list(self.api('iter_bronze_replay_rows')(raw, source_file_id=INPUT_SHA256,
                                                     time_range_original_us=bounds)), bounds

    def write_error(self, path, text):
        with canonical_path(path).open('x', encoding='utf-8') as stream:
            stream.write(text); stream.flush(); os.fsync(stream.fileno())

    def gateway_identity(self, proc):
        return public_identity(process_identity(proc.pid))

    def raw_readback(self, spark, backend, **kwargs):
        return verify_raw_readback(spark, backend, **kwargs)

    def raw_versions_match(self, receipts, versions):
        return all(versions.get(key) == value['version'] for key, value in receipts.items())

    def parent_preflight(self, packet, authority):
        # 호출 권한을 확인한 다음 단계만 고정 코드로 기록한다.
        self.preflight_stage = 'authority'
        preflight_event(getattr(self, 'failure_record', None), 'BEGIN', self.preflight_stage,
                        os.getpid(), 'driver')
        self.check_factory_authority(authority)
        _check_pg(packet)
        pg = packet['pg']
        self.preflight_stage = 'resource'
        preflight_event(getattr(self, 'failure_record', None), 'BEGIN', self.preflight_stage,
                        os.getpid(), 'driver')
        # 준비와 동일한 해시 검사/bytes compile/API를 쓰되 실기동 직전 메모리를 새로 읽는다.
        budget = resource_admission(packet, record=getattr(self, 'failure_record', None))
        connections = sum(pg[k] for k in ('driver_connections', 'executor_connections', 'lock_connections'))
        # 기존 PG 서비스의 상태만 고정 docker inspect로 읽는다. 자동 kill은 없다.
        inspect_argv = pg['inspect_argv']
        require(type(inspect_argv) is list and len(inspect_argv) == 7 and
                Path(inspect_argv[0]).is_absolute() and inspect_argv[1:] ==
                ['inspect', '--type', 'container', '--format', PG_INSPECT_FORMAT, 'elp-stage0-postgres-1'] and
                inspect_argv[0] in packet['pins'], 'PG inspect argv not pinned')
        self.preflight_stage = 'pg_identity'
        preflight_event(getattr(self, 'failure_record', None), 'BEGIN', self.preflight_stage,
                        os.getpid(), 'driver')
        self.preflight_stream = Path(packet['outputs']['preflight_log']).open('x', encoding='utf-8')
        pre_record = jsonl_recorder(self.preflight_stream)
        pre_record(dict(stage='pg-inspect:before_launch',argv=inspect_argv))
        proc = subprocess.Popen(inspect_argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                stdin=subprocess.DEVNULL, env={'PATH': '/usr/bin:/bin'})
        pre_record(dict(stage='pg-inspect:launched',**public_identity(process_identity(proc.pid)),reaped=False))
        events = []
        def inspect_record(value):
            events.append(value); pre_record(value)
        require(wait_owned(proc, timeout=20, stage='pg-inspect', record=inspect_record) and proc.returncode == 0,
                'PG baseline inspect failed')
        raw = proc.stdout.read(65537); proc.stdout.close()
        require(len(raw) <= 65536, 'PG inspect output cap')
        observed = json.loads(raw, object_pairs_hook=_pairs)
        baseline = pg['baseline']
        require(observed['Id'] == baseline['container_id'] and observed['RestartCount'] == baseline['restart_count'] and
                observed['State']['StartedAt'] == baseline['started_at'] and
                observed['State']['Running'] is True and observed['State']['OOMKilled'] is False,
                'existing PG service baseline changed')
        # 실제 UID/PID/startticks/명령/unit/연속 parentchain으로 입증된 launcher만 제외한다.
        self.preflight_stage = 'related_process_scan'
        preflight_event(getattr(self, 'failure_record', None), 'BEGIN', self.preflight_stage,
                        os.getpid(), 'driver')
        scan_related_processes(packet, record=getattr(self, 'failure_record', None))
        self.preflight_stage = 'ports'
        preflight_event(getattr(self, 'failure_record', None), 'BEGIN', self.preflight_stage,
                        os.getpid(), 'driver')
        for port in (19096, 19097):
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', port))
        # 연결은 새 권한 확인 뒤에만 연다. CREATE는 worker의 실제 공개 API만 한다.
        self.preflight_stage = 'schema_collision'
        preflight_event(getattr(self, 'failure_record', None), 'BEGIN', self.preflight_stage,
                        os.getpid(), 'driver')
        factory = self.make_factory(packet, authority)
        with factory.open(self) as conn:
            names = [c['schema'] for c in packet['cases']]
            require(not conn.execute('SELECT nspname FROM pg_namespace WHERE nspname=ANY(%s)', (names,)).fetchall(),
                    'owned schema name collision')
        self.admission = dict(budget=budget,inspect_events=events,
            pg_role_maxima={k:pg[k] for k in ('driver_connections','executor_connections','lock_connections')},
            pg_simultaneous_max=2,budgeted_connections=connections,
            work_mem_bytes=pg['work_mem_bytes'],maintenance_work_mem_bytes=pg['maintenance_work_mem_bytes'],
            requested_growth_reserve_bytes=pg['growth_reserve_bytes'])
        pre_record(dict(stage='preflight:complete',admission=self.admission))
        self.preflight_stream.close()
        return True

    def launch(self, argv, *, env, cwd, log, pass_fds=()):
        return subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=log, stderr=log,
                                cwd=cwd, env=env, pass_fds=pass_fds)

    def cli(self, packet, case, name, record):
        path = case['work'] + '/' + name + '.log'
        with Path(path).open('xb', buffering=0) as log:
            argv = packet['commands'][str(case['fault_point'])][name]
            record(dict(stage=name+':before_launch', argv=argv))
            proc = self.launch(argv, env=runtime_env(packet, case), cwd=case['work'], log=log)
            record(dict(stage=name+':launched', **public_identity(process_identity(proc.pid)), argv=argv, reaped=False))
            proc.stdin.close()
            record(dict(stage=name+':stdin_closed', pid=proc.pid))
            require(wait_owned(proc, timeout=20, stage=name, record=record) and proc.returncode == 0,
                    'owned CLI failed/timeout')
        if name == 'topic_describe':
            text = Path(path).read_text()
            require('PartitionCount: 1' in text and 'LogAppendTime' in text and
                    'retention.ms=-1' in text and 'retention.bytes=-1' in text,
                    'actual Kafka topic configuration mismatch')

    def start_broker(self, packet, case, record, *, deadline=None):
        if deadline is not None:
            require(self.monotonic() < deadline,'worker90 exhausted before broker restart')
        config = case['work']+'/broker.properties'
        require(sha256(config) == packet['broker_configs'][str(case['fault_point'])]['sha256'],
                'broker restart config changed')
        metadata = canonical_path(case['work']+'/broker-data/meta.properties')
        raw_metadata = metadata.read_bytes()
        require(len(raw_metadata) <= 65536, 'broker metadata cap')
        props = {}
        for line in raw_metadata.decode('utf-8').splitlines():
            if line.strip() and not line.lstrip().startswith('#'):
                key,sep,value = line.partition('=')
                require(sep and key not in props, 'broker metadata syntax')
                props[key] = value
        require(props.get('cluster.id') == packet['cluster_ids'][str(case['fault_point'])] and
                props.get('node.id') == '1', 'broker retained cluster identity mismatch')
        proof = dict(path=str(metadata),sha256=hashlib.sha256(raw_metadata).hexdigest(),cluster_id=props['cluster.id'])
        if not hasattr(self,'storage_proofs'):
            self.storage_proofs = {}
        require(case['fault_point'] not in self.storage_proofs or
                self.storage_proofs[case['fault_point']] == proof, 'broker retained data metadata changed')
        self.storage_proofs[case['fault_point']] = proof
        record(dict(stage='broker:storage_verified',fault_point=case['fault_point'],storage=proof))
        path = case['work'] + '/broker-' + str(self.clock_us()) + '.log'
        with Path(path).open('xb', buffering=0) as log:
            argv = packet['commands'][str(case['fault_point'])]['start']
            record(dict(stage='broker:before_launch', argv=argv))
            proc = self.launch(argv, env=runtime_env(packet, case), cwd=case['work'], log=log)
        initial = process_identity(proc.pid)
        record(dict(stage='broker:launched', **public_identity(initial), argv=argv, reaped=False))
        proc.stdin.close()
        deadline = min(self.monotonic()+30,deadline) if deadline is not None else self.monotonic()+30
        while True:
            require(proc.poll() is None and self.monotonic() < deadline, 'broker ready30 timeout/exited')
            try:
                with socket.create_connection(('127.0.0.1',19096), timeout=min(0.2,deadline-self.monotonic())):
                    pass
                identity = process_identity(proc.pid)
                require(all(identity[k] == initial[k] for k in ('pid','startticks','ppid','cgroup')) and
                        identity['ppid'] == os.getpid() and identity['cgroup'] == packet['cgroup']['path'] and
                        b'kafka.Kafka' in identity['argv'] and config.encode() in identity['argv'],
                        'broker configargv/cgroup ownership unknown')
                record(dict(stage='broker:ready', **public_identity(identity), reaped=False,
                            config_sha256=sha256(config)))
                return proc, identity
            except (ConnectionError, TimeoutError, OSError):
                self.sleep(0.1)

    def stop_live_broker(self, proc, identity, case, record, *, deadline=None):
        # 유일한 case3 계획 장애. worker/gateway 회수 전 종료의 유일한 예외다.
        require(case['fault_point'] == 3 and process_identity(proc.pid) == identity and
                identity['ppid'] == os.getpid() and b'kafka.Kafka' in identity['argv'] and
                (case['work']+'/broker.properties').encode() in identity['argv'], 'live broker ownership mismatch')
        record(dict(stage='broker:planned_restart_before_SIGTERM', **public_identity(identity), reaped=False))
        remaining = int(deadline-self.monotonic()) if deadline is not None else 30
        require(remaining > 0,'worker90 exhausted before broker stop')
        proc.terminate()
        require(wait_owned(proc, timeout=min(30,remaining), stage='broker-restart', record=record) and
                proc.returncode in (0,143,-15), 'live broker normal stop/reap unknown')
        return True

    def confirm_reaped(self, identity):
        try:
            now = process_identity(identity['pid'])
        except FileNotFoundError:
            return True
        require(now['startticks'] != identity['startticks'], 'owned gateway still exists')
        return True

    def confirm_alive(self, identity):
        now = public_identity(process_identity(identity['pid']))
        require(now == identity, 'owned live gateway identity changed')
        return True

    def foreign_generation_evidence(self, packet):
        descriptor = packet.get('foreign_generation_evidence')
        if not descriptor:
            return False
        path = canonical_path(descriptor['path'])
        require(packet['pins'].get(str(path)) == descriptor['sha256'] == sha256(path), 'foreign evidence pin mismatch')
        proof = read_json(str(path))
        # 부모가 채택하는 기존 native 증거의 정확한 JSON pointer와 기대값도 packet에 고정한다.
        for name in descriptor['key_path']:
            proof = proof[name]
        require(proof == descriptor['expected'] and descriptor['expected'] is True and
                descriptor.get('kind') == 'existing_native_foreign_generation_refusal',
                'foreign generation native refusal not proven')
        return True


def runtime_env(packet, case):
    runtime = packet['runtime']
    return dict(PATH=runtime['java_home']+'/bin:/usr/bin:/bin', JAVA_HOME=runtime['java_home'],
        HOME=case['work']+'/home', TMPDIR=case['work']+'/tmp', LANG='C.UTF-8', TZ='UTC',
        PYTHONPATH=packet['source_root'], PYTHONNOUSERSITE='1', PYTHONDONTWRITEBYTECODE='1',
        PYSPARK_PYTHON=runtime['python'], PYSPARK_DRIVER_PYTHON=runtime['python'],
        SPARK_LOCAL_IP='127.0.0.1', SPARK_LOCAL_DIRS=case['work']+'/spark-local',
        KAFKA_HEAP_OPTS='-Xms256m -Xmx512m', KAFKA_LOG_DIR=case['work']+'/kafka-log',
        JAVA_TOOL_OPTIONS='-Djava.io.tmpdir='+case['work']+'/tmp')


def fd_identity(fd):
    observed = os.fstat(fd)
    return dict(dev=observed.st_dev, ino=observed.st_ino, mode=stat.S_IFMT(observed.st_mode))


def jsonl_recorder(stream):
    lock = threading.RLock()
    identities = {}
    def record(value):
        with lock:
            if 'pid' in value:
                cached = identities.get(value['pid'], {})
                if 'startticks' in value:
                    identities[value['pid']] = {k: value[k] for k in ('pid','ppid','startticks','cgroup') if k in value}
                value = dict(cached, **value)
            data = (json.dumps(dict(at_us=time.time_ns()//1000, **value),
                               ensure_ascii=True, allow_nan=False)+'\n').encode()
            require(os.write(stream.fileno(), data) == len(data), 'runtime JSONL short write')
            os.fsync(stream.fileno())
    return record


def send_pipe(fd, value):
    data = (json.dumps(value, ensure_ascii=True, allow_nan=False)+'\n').encode()
    require(len(data) <= 65536 and os.write(fd, data) == len(data), 'handoff pipe short write')


def receive_pipe(fd, *, deadline, provider):
    raw = bytearray()
    while True:
        remaining = deadline-provider.monotonic()
        require(remaining > 0, 'handoff deadline exhausted')
        ready, _, _ = select.select([fd], [], [], min(1.0, remaining))
        if not ready:
            continue
        byte = os.read(fd, 1)
        require(byte and len(raw) < 65536, 'handoff closed/oversize')
        if byte == b'\n':
            return json.loads(raw, object_pairs_hook=_pairs)
        raw.extend(byte)


def verify_live_worker_context(packet, case, phase):
    require(list(sys.orig_argv) == packet['worker_argv'][f"{case['fault_point']}:{phase}"],
            'standalone real worker argv forbidden')
    claim = read_json(phase_paths(case,phase)['claim'])
    root = read_json(packet['outputs']['claim'])
    parent = process_identity(os.getppid())
    require(claim['parent'] == root['parent'] == public_identity(parent) and
            [a.decode() for a in parent['argv']] == packet['parent_argv'] and
            parent['cgroup'] == self_cgroup() == packet['cgroup']['path'] and
            claim['phase_case'] == f"{case['fault_point']}:{phase}", 'real worker live claim mismatch')
    for key in ('packet_sha256','decision_sha256'):
        require(claim[key] == root[key] == packet['_authority'][key], 'real worker authority changed')
    fd = int(os.environ.get('S5_RECOVERY_RUNTIME_FD','-1'))
    require(fd == claim['runtime_fd'] and fd_identity(fd) == claim['runtime_identity'],
            'real worker runtime FD mismatch')
    return True


def make_case3_wait_hook(*, manifest_path, header, read_manifest, clock_us,
                         after_first_ack, on_hold=None):
    """같은 controller iterator의 두 번째 wait에서만 중단한다.

    기존 sender는 writer.on_event(ack)의 fsync 반환 이후에만 다음 record를
    요청한다. 따라서 이 두 번째 wait는 첫 ACK fsync 뒤이며 attempt2 전이다.
    journal은 공개 reader로만 관측하고 열린 writer를 닫거나 재개하지 않는다.
    """
    calls = 0
    def wait_until_us(target):
        nonlocal calls
        calls += 1
        try:
            require(calls <= 2 and type(target) is int and target <= clock_us(),
                    'case3 finite past replay deadline mismatch')
            if calls == 2:
                observed = read_manifest(manifest_path)
                require(observed['header'] == header and header['source_range']['selected_count'] == 2 and
                        header['start_offset'] == 0 and observed['attempts'] == observed['acks'] == 1 and
                        observed['errors'] == observed['unacked'] == 0 and
                        observed['ack_offsets'] == [0] and observed['end'] is None and
                        observed['capture_complete'] is False, 'first ACK durable journal state not confirmed')
                after_first_ack(observed)
                require(target <= clock_us(), 'clock moved before planned replay deadline')
        except BaseException as exc:
            if on_hold is not None:
                on_hold(exc)
            raise
    return wait_until_us


def _checkpoint_has(physical, name, batch):
    return str(batch) in physical['logs'][name]


def _history(snapshot):
    return dict(commit_seq=snapshot['progress'][0]['commit_seq'],
                metrics=[r for r in snapshot['stream_metrics'] if r['finalized']])


def _store_dict(store):
    return {k: getattr(store, k) for k in ('schema', 'schema_oid', 'owner', 'marker', 'relation_oids',
        'query_name', 'run_generation', 'topic', 'partition', 'window_us', 'horizon_us', 'future_tolerance_us')}


def _same_raw(left, right):
    return {k: v for k, v in left.items() if k != 'public'} == {k: v for k, v in right.items() if k != 'public'}


def real_worker(packet, case, phase, *, provider=None, record=None, handoff=None):
    """실제 생산 API의 합성 두 행 수직 경로. 시험은 외부 provider만 대체한다."""
    p = NativeProvider() if provider is None else provider
    record = (lambda _value: None) if record is None else record
    require(phase in PHASE_AUTHORITY[str(case['fault_point'])], 'real worker unauthorized phase')
    if type(p) is NativeProvider:
        verify_live_worker_context(packet,case,phase)
    authority = packet['_authority']
    factory = p.make_factory(packet, authority)
    require(p.verify_factory(factory) is True, 'factory serialization not source-only')
    conn = factory.open(p)
    spark = gateway = gateway_proc = query = None
    result = None
    teardown_attempted = query_stop_attempted = query_stopped_explicitly = False
    state_path = case['work'] + '/state.json'
    paths = phase_paths(case, phase)
    histories = []
    raw_receipts = {}
    fault = []
    replay_skip = []
    initial = phase != 'planned_resume'
    state = {} if initial else p.read_json(state_path)
    driver_lock = threading.RLock()
    def snapshot():
        with driver_lock:
            return p.snapshot(conn, store)
    try:
        if initial:
            store = p.api('create_stream_store')(conn, schema=case['schema'], owner_token=packet['owner_tokens'][str(case['fault_point'])],
                query_name=case['query_name'], run_generation=case['generation'], topic=case['topic'], start_offset=0,
                window_seconds=60, horizon_seconds=600, future_tolerance_seconds=300)
            p.pg_identity(conn, store)
            p.api('create_checkpoint_files')(case['generation_dir'], identity=dict(
                run_generation=case['generation'], query_name=case['query_name'], topic=case['topic'],
                start_offset=0, serving_schema_oid=store.schema_oid, checkpoint_generation=case['generation']))
        else:
            require(state['fault_point'] == case['fault_point'] and state['planned_fault'] is True,
                    'resume state not a confirmed planned fault')
            store = p.api('StreamStore')(**state['store'])
            p.pg_identity(conn, store)
            histories = [dict(commit_seq=h['commit_seq'],metrics=[dict(row) for row in h['metrics']])
                         for h in state['histories']]
            raw_receipts = {key:dict(value) for key,value in state['raw_receipts'].items()}
        spark, gateway, gateway_proc = p.start_spark(packet, case, phase, record)
        gateway_identity = public_identity(process_identity(gateway_proc.pid)) if provider is None else p.gateway_identity(gateway_proc)
        backend = p.backend(case)
        @contextmanager
        def lock_factory(dataset, partition):
            with factory.open(p) as lock_conn:
                with p.api('PartitionLock')(lock_conn, dataset, partition) as lock:
                    yield lock

        dtos, bounds = p.fixture(packet)
        T0 = p.clock_us() - 1200000000 if initial else state['T0_us']
        replay_options = dict(request_timeout_ms=5000, delivery_timeout_ms=10000, ack_timeout_ms=15000,
                              close_timeout_ms=5000)
        def capture(label):
            value = p.api('capture_replay_end')(gateway.jvm, bootstrap_servers='127.0.0.1:19096',
                run_generation=case['generation'], captured_by=label, clock_us=p.clock_us,
                request_timeout_ms=5000, api_timeout_ms=10000, capture_timeout_ms=15000, close_timeout_ms=5000)
            require(0 <= value['end_offset_exclusive'] <= 2, 'independent Kafka interval outside fixture')
            return value

        checker_start = capture('S5-RRUN-checker-start') if initial else state['checker_start']
        require(checker_start['end_offset_exclusive'] == 0, 'new topic not empty')
        journals = [] if initial else state['journals']
        def send():
            start = 0
            selected_dtos = dtos
            selected = [dict(source_event_id=d['event_id'], original_us=d['original_us']) for d in selected_dtos]
            # sourceRange는 합성 fixture descriptor다. 실 bronze snapshot의 증명이 아니다.
            version = 'synthetic-fixture-' + case['generation']
            manifest_rows = [['bronze_real', 'event_date=2019-10-01', version, Path(INPUT).name, INPUT_SHA256]]
            source_range = dict(source_file_id=INPUT_SHA256, bronze_run_id=version, dataset='bronze_real',
                partitions=[dict(partition='event_date=2019-10-01', version=version, rows=2)],
                input_fingerprint=p.api('input_fingerprint')(manifest_rows),
                time_range_original_us=bounds,
                order='original_us,source_event_id', selected_count=len(selected_dtos),
                selected_ids_sha256=hashlib.sha256('\n'.join(sorted(d['event_id'] for d in selected_dtos)).encode()).hexdigest())
            header = dict(kind='header', version=1, run_generation=case['generation'], topic=case['topic'],
                partition=0, start_offset=start, mode='interval', T0_us=T0, t0_us=bounds[0], num=1, den=1,
                source_range=source_range, fault_config={})
            path = case['work'] + '/producer.jsonl'
            waiter = lambda target: require(target <= p.clock_us(), 'fixture event unexpectedly future')
            if case['fault_point'] == 3:
                waiter = make_case3_wait_hook(manifest_path=path,header=header,
                    read_manifest=p.api('read_producer_manifest'),clock_us=p.clock_us,
                    after_first_ack=first_ack_handoff,on_hold=lambda exc: record(dict(
                        stage='case3:hook_HOLD',error_type=type(exc).__name__,
                        reason=str(exc) if isinstance(exc,Hold) else 'external boundary failed')))
            summary = p.api('run_interval_producer')(gateway.jvm, manifest_path=path, header=header,
                manifest_rows=manifest_rows, selected_events=selected, rows=selected_dtos,
                replay_batch_id=case['generation'],
                attempt_metadata=lambda seq: dict(event_id=selected_dtos[seq]['event_id'], fault_kind='none'),
                wait_until_us=waiter,
                clock_us=p.clock_us, producer_options=dict(bootstrap_servers='127.0.0.1:19096', **replay_options),
                capture_end=lambda: capture('S5-RRUN-producer-end'))
            disk = p.api('read_producer_manifest')(path)
            require(summary['manifest'] == disk and summary['sender'] == dict(
                attempt_count=len(selected_dtos), ack_count=len(selected_dtos), last_ack_offset=start+len(selected_dtos)-1),
                'producer journal/ACK mismatch')
            require(disk['end']['end_offset_exclusive'] == start + len(selected_dtos), 'producer end mismatch')
            journals.append(dict(path=path, manifest=disk))

        prior_resume = snapshot() if not initial else None

        def remember(receipt, batch_id):
            key = str(batch_id)
            require(key not in raw_receipts or
                    {k:v for k,v in raw_receipts[key].items() if k != 'status'} ==
                    {k:v for k,v in receipt.items() if k != 'status'}, 'RAW equivalent version changed')
            raw_receipts[key] = receipt

        def callback_factory(**kwargs):
            real_callback = p.api('make_raw_preserving_foreach_batch')(**kwargs)
            def callback(raw_df, batch_id):
                require(type(batch_id) is int and 0 <= batch_id < CAPS['max_batches'], 'batch cap exceeded')
                nonempty = bool(raw_df.take(1))
                if phase == 'expected_fault' and nonempty and not fault:
                    observed_count = raw_df.limit(3).count()
                    require(1 <= observed_count <= 2, 'first nonempty batch exceeds fixture cap')
                    if case['fault_point'] == 1:
                        receipt = p.api('publish_raw_kafka_batch')(backend, raw_df,
                            run_generation=store.run_generation, query_name=store.query_name,
                            batch_id=batch_id, kafka_partition=0, lock_factory=lock_factory)
                        normalized = p.api('normalize_kafka_batch')(raw_df, run_generation=store.run_generation)
                        row = normalized.orderBy('offset').limit(1).collect()[0].asDict(recursive=True)
                        row = {k: v for k, v in row.items() if k not in ('topic', 'partition')}
                        with factory.open(p) as stage_conn:
                            for _ in range(2):
                                staged = p.api('stage_stream_records')(stage_conn, store, batch_id=batch_id, records=[row])
                                require(staged == dict(status='staged', count=1), 'partial stage unknown')
                    else:
                        value = real_callback(raw_df, batch_id)
                        require(value['sink']['status'] == 'committed', 'fault2 COMMIT not confirmed')
                        receipt = value['raw']
                    remember(receipt, batch_id)
                    snap = snapshot()
                    if case['fault_point'] == 2:
                        histories.append(_history(snap))
                    marker = dict(fixture_only=True,fault_point=case['fault_point'], batch_id=batch_id,
                        planned_fault=True,commit_known=True,observed_count=observed_count,
                        store=_store_dict(store), T0_us=T0,
                        histories=histories, raw_receipts=raw_receipts, checker_start=checker_start,
                        journals=journals, pre_failure_snapshot=snap, executor_retry_observed=False)
                    fault.append(marker)
                    p.write_json(case['work'] + '/fault-marker.json', marker)
                    raise PlannedFault(case['fault_point'], batch_id)
                skip_before = snapshot() if phase == 'planned_resume' and batch_id == state['batch_id'] else None
                value = real_callback(raw_df, batch_id)
                remember(value['raw'], batch_id)
                snap = snapshot()
                current = _history(snap)
                existing = [h for h in histories if h['commit_seq'] == current['commit_seq']]
                if value['sink']['status'] == 'skipped':
                    if batch_id == state.get('batch_id'):
                        require(skip_before == snap, 'same batch replay changed PG snapshot')
                        replay_skip.append(dict(batch_id=batch_id,before=skip_before,after=snap))
                    require(len(existing) == 1 and existing[0] == current, 'replay changed finalized history')
                else:
                    require(not existing and len(histories) < CAPS['max_batches'], 'history sequence duplicate/cap')
                    histories.append(current)
                return value
            return callback

        with p.query_callback(callback_factory):
            query = p.api('start_kafka_query')(spark, conn, store, bootstrap_servers='127.0.0.1:19096',
                generation_dir=case['generation_dir'], backend=backend, lock_factory=lock_factory,
                connection_factory=factory, now_us=p.clock_us(), trigger_interval_ms=1000,
                max_offsets_per_trigger=1 if case['fault_point'] == 3 else 2, stage_batch_size=1)
        query_id, run_id = str(query.id), str(query.runId)
        record(dict(stage='query:started', query_id=query_id, run_id=run_id,
                    **gateway_identity, reaped=False))
        deadline = p.monotonic() + CAPS['query_wait_seconds']
        require(query.isActive is True and query.exception() is None, 'query not ready before replay')
        def observe_until(target=None, expected_fault=False):
            while True:
                error = query.exception()
                if error is not None:
                    p.write_error(paths['error'],str(error))
                    require(expected_fault and len(fault) == 1 and
                            f'S5_RECOVERY_PLANNED_{case["fault_point"]}_{fault[0]["batch_id"]}' in str(error),
                            'unplanned query error; no resume')
                    require(query.isActive is False, 'failed query remains active')
                    return snapshot(), p.physical_checkpoint(case)
                require(query.isActive is True and p.monotonic() < deadline, 'query wait timeout/inactive')
                snap = snapshot()
                if target is not None and snap['progress'][0]['next_offset'] == target:
                    nonempty = [r for r in snap['batch_ledger'] if not r['empty'] and r['hi'] == target-1]
                    latest = query.lastProgress if nonempty else None
                    if latest is not None:
                        completed_batch = latest.batchId
                        require(type(completed_batch) is int and completed_batch >= 0,
                                'invalid public completed batch progress')
                        if completed_batch >= nonempty[-1]['batch_id']:
                            # 최종검사는기존정상stop뒤에한다. 첫ACKhandoff는query를살려둔다.
                            if target == 2:
                                return snap, None
                            physical = p.physical_checkpoint(case)
                            if _checkpoint_has(physical, 'commits', nonempty[-1]['batch_id']):
                                return snap, physical
                p.sleep(0.1)

        def first_ack_handoff(producer_ack):
            # 이 함수는 real sender의 첫 ACK fsync 이후 두 번째 iterator wait 안이다.
            first, first_physical = observe_until(1)
            # physical_checkpoint의 동일 snapshot 안에 실제 공개 observe 결과가 있다.
            observed = first_physical['public']
            progress = first['progress'][0]
            serving = dict(run_generation=progress['run_generation'],query_name=progress['query_name'],
                topic=progress['topic'],start_offset=progress['start_offset'],serving_schema_oid=store.schema_oid,
                checkpoint_generation=progress['checkpoint_generation'])
            verdict = p.api('evaluate_checkpoint_start')(
                manifest_identity=observed['manifest_identity'],serving_identity=serving,
                checkpoint_identity=observed['checkpoint_identity'],
                start_intent=progress['start_intent_us'] is not None,
                spark_metadata_present=observed['spark_metadata_present'],
                ledger_last_batch=max((r['batch_id'] for r in first['batch_ledger']),default=None),
                checkpoint_last_batch=observed['checkpoint_last_batch'],
                ledger_empty=not first['batch_ledger'],stream_events_empty=not first['stream_events'],
                finalized=progress['status']=='finalized',
                checkpoint_offsets_batch0_present=observed['checkpoint_offsets_batch0_present'])
            require(verdict == 'resume' and query.isActive is True and query.exception() is None,
                    'case3 actual checkpoint guard/query HOLD')
            p.pg_identity(conn,store)
            require(handoff is not None, 'owned broker handoff missing')
            record(dict(stage='case3:first_ack_checkpoint_verified',checkpoint_guard=verdict,
                        next_offset=1,producer_ack=producer_ack))
            handoff(dict(kind='first_commit',query_id=query_id,run_id=run_id,
                physical=first_physical,public_observation=observed,pg_snapshot=disk_value(first),
                producer_ack=producer_ack,checkpoint_guard=verdict,next_offset=1,
                query_alive=query.isActive,gateway=gateway_identity))
            require(query.isActive is True and query.exception() is None, 'query lost during broker restart')
        if initial:
            send()
        if phase == 'expected_fault':
            snap, physical = observe_until(expected_fault=True)
            batch = fault[0]['batch_id']
            require(_checkpoint_has(physical, 'offsets', batch) and not _checkpoint_has(physical, 'commits', batch),
                    'fault checkpoint window not observed')
            ledger = [r for r in snap['batch_ledger'] if r['batch_id'] == batch]
            prior_ledger_ids = {r['batch_id'] for r in snap['batch_ledger'] if r['batch_id'] != batch}
            require({int(key) for key in physical['logs']['commits']} == prior_ledger_ids and
                    physical['query_id'] == query_id, 'fault L/C/query identity mismatch')
            if case['fault_point'] == 1:
                require(len([r for r in snap['stage_batch'] if r['batch_id'] == batch]) == 1 and
                        not ledger and not snap['received_records'], 'partial stage/COMMIT facts mismatch')
            else:
                require(len(ledger) == 1 and len(snap['received_records']) == fault[0]['observed_count'] and
                        snap['progress'][0]['next_offset'] == fault[0]['observed_count'], 'post-COMMIT fault facts mismatch')
            p.pg_identity(conn, store)
            state = dict(fault[0], query_id=query_id, run_id=run_id, physical=physical)
            p.write_json(state_path, state)
            result = dict(fixture_only=True,planned_fault=True, fault_point=case['fault_point'], batch_id=batch,
                commit_known=True, next_offset=snap['progress'][0]['next_offset'],
                fault_evidence=dict(marker=True, query_error=True, pg_snapshot=snap,
                                    physical=physical), store=_store_dict(store))
        else:
            snap, physical = observe_until(2)
            checker_end = capture('S5-RRUN-checker-end')
            live_before_stop = query.isActive
            require(live_before_stop is True and query.exception() is None,'query not live at final offset')
            query_stop_attempted = True
            query.stop()
            require(query.isActive is False, 'query stop unknown')
            query_stopped_explicitly = True
            record(dict(stage='query:stopped', query_id=query_id, run_id=run_id))
            # writer종료후에도query동일성/목표batchcommit검사는생략하지않는다.
            physical = p.physical_checkpoint(case)
            require(checker_end['end_offset_exclusive'] == 2 and physical['query_id'] == query_id,
                    'checker/query physical identity mismatch')
            nonempty = [r for r in snap['batch_ledger'] if not r['empty'] and r['hi'] == 1]
            require(nonempty and _checkpoint_has(physical, 'commits', nonempty[-1]['batch_id']),
                    'target batch not checkpoint committed')
            before_final = snapshot()
            # 마지막 callback이 종료한 후 history 전부와 PG commit_seq를 다시 대조한다.
            require(len(histories) == before_final['progress'][0]['commit_seq'], 'history incomplete')
            finalized = p.api('finalize_stream')(conn, store, end_offset_exclusive=2)
            require(finalized == dict(status='finalized'), 'finalize not ready')
            final_snapshot = snapshot()
            require(p.api('finalize_stream')(conn, store, end_offset_exclusive=2) == dict(status='already')
                    and snapshot() == final_snapshot, 'finalize already mutated data')
            refused = False
            next_batch = max((r['batch_id'] for r in final_snapshot['batch_ledger']), default=-1) + 1
            try:
                p.api('commit_stream_batch')(conn, store, batch_id=next_batch,
                                            driver_min=None, driver_max=None, driver_count=0)
            except ValueError as exc:
                require(str(exc) == 'finalized generation rejects a new batch', 'unexpected finalize refusal')
                refused = True
            require(refused and snapshot() == final_snapshot, 'post-finalize refusal not observed')
            p.pg_identity(conn, store)
            raw_records = []
            raw_versions = {}
            for key, receipt in raw_receipts.items():
                partition = p.api('raw_partition_name')(case['generation'], int(key), 0)
                readback = p.raw_readback(spark, backend, reader_id='s5-audit-'+case['generation']+'-'+key,
                                         physical_partition=partition)
                raw_versions[key] = readback['version']
                raw_records.extend(readback['rows'])
            require(p.raw_versions_match(raw_receipts,raw_versions), 'post-finalize RAW versions changed')
            audit = p.api('audit_stream_snapshot')(raw_records=raw_records,
                progress=final_snapshot['progress'][0], received_records=final_snapshot['received_records'],
                stream_events=final_snapshot['stream_events'], stream_metrics=final_snapshot['stream_metrics'],
                batch_ledger=final_snapshot['batch_ledger'], finalized_history=histories,
                start_offset=checker_start['end_offset_exclusive'], end_offset_exclusive=checker_end['end_offset_exclusive'],
                query_name=case['query_name'], run_generation=case['generation'], window_us=store.window_us,
                horizon_us=store.horizon_us, future_tolerance_us=store.future_tolerance_us,
                post_finalize_refused=refused, max_records=2, max_batches=CAPS['max_batches'])
            require(audit.get('status') == 'PASS_REFERENCE_SNAPSHOT_ONLY', 'REF audit failed')
            result = dict(fixture_only=True,planned_fault=False, fault_point=case['fault_point'], commit_known=True,
                next_offset=2, batch_id=state.get('batch_id'), query_id=query_id, run_id=run_id,
                physical=physical, final_snapshot=final_snapshot, histories=histories,
                checker_start=checker_start, checker_end=checker_end, journals=journals, raw_versions=raw_versions,
                audit=audit, post_finalize_refused=refused, finalize_already_unchanged=True,
                schema_oid_unchanged=True,query_alive=live_before_stop if case['fault_point'] == 3 else False,
                query_alive_before_stop=live_before_stop)
            if not initial:
                require(query_id == state['query_id'] and run_id != state['run_id'], 'resume query/run identity mismatch')
                require(_checkpoint_has(physical, 'commits', state['batch_id']), 'resumed batch not checkpoint committed')
                same_counts = len(replay_skip) == 1 and replay_skip[0]['before'] == replay_skip[0]['after']
                if case['fault_point'] == 2:
                    require(same_counts,'same failed batch ledger skip not observed')
                result.update(same_checkpoint=True, same_query_id=True, different_run_id=True,
                    raw_version_reused=p.raw_versions_match(state['raw_receipts'], raw_versions),
                    ledger_skipped=case['fault_point'] == 2 and same_counts,replay_skip_evidence=replay_skip,
                    counts_delta=0 if same_counts else len(before_final['received_records'])-len(prior_resume['received_records']),
                    metrics_delta=0 if same_counts else 1, history_unchanged=histories[:len(state['histories'])] == state['histories'])
        teardown_attempted = True
        require(teardown_native(spark,gateway,gateway_proc,timeout=20,record=record,
                query=None if query_stopped_explicitly else query),
                'worker gateway teardown unknown')
        result.update(query_stopped=True, gateway_reaped=True, gateway_exit=0, gateway=gateway_identity)
        conn.close()
        return result
    except BaseException:
        # 미확인 COMMIT/예외에서는 재개하지 않는다. 명시적으로 소유한 query와
        # gateway 정상 정리만 시도하고 실패하면 worker_entry가 stdin 보유 상태로 남는다.
        if (not teardown_attempted and not (query_stop_attempted and not query_stopped_explicitly)
                and spark is not None and gateway is not None and gateway_proc is not None):
            teardown_attempted = True
            teardown_native(spark,gateway,gateway_proc,timeout=20,record=record,
                            query=None if query_stopped_explicitly else query)
        try:
            conn.close()
        except BaseException:
            pass
        raise


class NativeBoundary:
    """새 결정으로 묶인 parent만 실제 broker/worker를 순차 소유한다."""
    def __init__(self, packet=None, packet_path=FINAL_PACKET, decision_path=FINAL_DECISION, *, provider=None):
        self.packet = packet
        self.packet_path, self.decision_path = str(packet_path), str(decision_path)
        self.native_mode = provider is None
        self.provider = NativeProvider() if provider is None else provider
        self.record = None
        self.workers = {}
        self.brokers = {}
        self.results = {}
        self.restarts = 0
        self.failure_stream = None
        self._broker_cleanup = {}

    def record_preflight_failure(self, error):
        """권한 확인 뒤 연 독점 로그에 고정 값만 fsync하고 닫는다."""
        stream = self.failure_stream
        if stream is None or stream.closed:
            return
        reason = error.reason_code if isinstance(error, PreflightHold) else 'CHECK_FAILED'
        stage = (error.stage if isinstance(error, PreflightHold)
                 else getattr(self.provider, 'preflight_stage', 'unknown'))
        pid = error.pid if isinstance(error, PreflightHold) else os.getpid()
        ownership = error.ownership if isinstance(error, PreflightHold) else 'driver'
        mismatch_fields = error.mismatch_fields if isinstance(error, PreflightHold) else None
        preflight_event(jsonl_recorder(stream), reason, stage, pid, ownership, mismatch_fields)
        stream.close()
        self.provider.failure_record = None

    def preflight(self, packet):
        self.packet = packet
        actual_argv = list(sys.orig_argv) if type(self.provider) is NativeProvider else packet['parent_argv']
        validated, _ = validate_authority(self.packet_path, self.decision_path, actual_argv)
        require(validated == packet, 'parent validated packet differs')
        # 새 결정·전체 pin·argv 검증 후에만 소유 로그를 독점 생성한다.
        self.failure_stream = canonical_path(packet['outputs']['failure_log']).open('x', encoding='utf-8')
        self.provider.failure_record = jsonl_recorder(self.failure_stream)
        self.provider.preflight_stage = 'cgroup'
        preflight_event(self.provider.failure_record, 'BEGIN', 'cgroup', os.getpid(), 'driver')
        check_cgroup(packet)
        require(self.provider.parent_preflight(packet, factory_authority(packet, self.packet_path, self.decision_path)) is True,
                'external preflight did not complete')
        preflight_event(self.provider.failure_record, 'OK', 'complete', os.getpid(), 'driver')
        self.failure_stream.close()
        self.provider.failure_record = None
        identity = process_identity(os.getpid())
        self.authority = factory_authority(packet, self.packet_path, self.decision_path)
        exclusive_json(packet['outputs']['claim'], dict(parent=public_identity(identity),
            **self.authority, argv=packet['parent_argv']))
        self.runtime = canonical_path(packet['outputs']['runtime_log']).open('x', encoding='utf-8', buffering=1)
        self.record = jsonl_recorder(self.runtime)
        self.record(dict(stage='parent:claimed', **public_identity(identity), reaped=False))
        return True

    def _start_case(self, case):
        Path(case['work']).mkdir(exist_ok=False)
        for name in ('tmp', 'home', 'spark-local', 'checkpoints', 'kafka-log', 'broker-data'):
            (Path(case['work']) / name).mkdir(exist_ok=False)
        descriptor = self.packet['broker_configs'][str(case['fault_point'])]
        with canonical_path(descriptor['path']).open('x', encoding='utf-8') as stream:
            stream.write(descriptor['bytes']); stream.flush(); os.fsync(stream.fileno())
        require(sha256(descriptor['path']) == descriptor['sha256'], 'owned broker bytes changed')
        self.provider.cli(self.packet, case, 'format', self.record)
        broker, identity = self.provider.start_broker(self.packet, case, self.record)
        self.brokers[case['fault_point']] = (broker, identity)
        self.provider.cli(self.packet, case, 'topic_create', self.record)
        self.provider.cli(self.packet, case, 'topic_describe', self.record)

    def execute_phase(self, case, phase):
        require(self.record is not None and self.packet is not None, 'parent preflight/claim missing')
        index = case['fault_point']
        require(case in self.packet['cases'] and (phase in PHASE_AUTHORITY[str(index)] or
                index == 3 and phase == 'after_restart' and self.restarts == 1), 'parent phase unauthorized')
        if phase != 'after_restart':
            if phase != 'planned_resume':
                self._start_case(case)
            else:
                prior = self.results[(index, 'expected_fault')]
                require(prior.get('planned_fault') is True and prior.get('worker_reaped') is True and
                        prior.get('gateway_reaped') is True, 'resume before fault evidence/reap')
            paths = phase_paths(case, phase)
            Path(paths['claim']).parent.mkdir(exist_ok=False)
            read_to_worker, write_to_worker = os.pipe()
            read_from_worker, write_from_worker = os.pipe()
            parent = process_identity(os.getpid())
            self._owner_identity = parent
            self._runtime_identity = fd_identity(self.runtime.fileno())
            claim = dict(parent=public_identity(parent), phase_case=f'{index}:{phase}',
                packet_sha256=self.authority['packet_sha256'], decision_sha256=self.authority['decision_sha256'],
                runtime_fd=self.runtime.fileno(), runtime_identity=fd_identity(self.runtime.fileno()),
                pipe_read=read_to_worker, pipe_write=write_from_worker,
                pipe_read_identity=fd_identity(read_to_worker), pipe_write_identity=fd_identity(write_from_worker))
            exclusive_json(paths['claim'], claim)
            env = runtime_env(self.packet, case)
            env.update(S5_RECOVERY_RUNTIME_FD=str(self.runtime.fileno()),
                       S5_RECOVERY_READ_FD=str(read_to_worker), S5_RECOVERY_WRITE_FD=str(write_from_worker))
            log = Path(paths['worker_log']).open('xb', buffering=0)
            argv = self.packet['worker_argv'][f'{index}:{phase}']
            self.record(dict(stage='worker:before_launch', argv=argv, phase=phase, fault_point=index))
            worker = self.provider.launch(argv, env=env, cwd=case['work'], log=log,
                pass_fds=(self.runtime.fileno(), read_to_worker, write_from_worker))
            os.close(read_to_worker); os.close(write_from_worker); log.close()
            identity = process_identity(worker.pid)
            require(identity['ppid'] == os.getpid() and identity['cgroup'] == self.packet['cgroup']['path'],
                    'worker ownership mismatch')
            self.record(dict(stage='worker:launched', **public_identity(identity), argv=argv, reaped=False))
            worker.stdin.close()
            self.record(dict(stage='worker:stdin_closed', pid=worker.pid))
            self.workers[index] = dict(proc=worker, identity=identity, phase=phase,
                read_fd=read_from_worker, write_fd=write_to_worker,
                deadline=self.provider.monotonic()+90)
            if index == 3:
                marker = receive_pipe(read_from_worker, deadline=self.workers[index]['deadline'], provider=self.provider)
                require(marker.get('kind') == 'first_commit' and marker.get('next_offset') == 1 and
                        marker.get('query_alive') is True and marker.get('checkpoint_guard') == 'resume' and
                        marker.get('producer_ack',{}).get('ack_offsets') == [0] and
                        marker.get('producer_ack',{}).get('acks') == 1 and
                        marker.get('producer_ack',{}).get('end') is None and
                        marker.get('gateway', {}).get('cgroup') == identity['cgroup'],
                        'case3 first commit handoff invalid')
                self.workers[index]['first_marker'] = marker
                return dict(commit_known=True, next_offset=1, checkpoint_committed=True, query_alive=True,
                            handoff=marker)
        owned = self.workers[index]
        remaining = int(owned['deadline']-self.provider.monotonic())
        require(remaining > 0 and wait_owned(owned['proc'], timeout=min(90, remaining), stage='worker', record=self.record),
                'worker90 exhausted; preserve owned resources')
        # poll 추측 대신 실제 wait 성공과 당시 소유 identity를 남긴다.
        owned['confirmed_wait'] = dict(identity=public_identity(owned['identity']),
            exit=owned['proc'].returncode, reaped=True)
        if owned['proc'].returncode != 0:
            # child 오류는 진단 항목이며 부모의 기존 Hold를 대체하지 않는다.
            try:
                path = phase_paths(case, owned['phase'])['result']
                digest = sha256(path)
                failed = read_json(path)
                require(sha256(path) == digest, 'worker failure metadata changed')
                error_type = failed.get('error_type')
                if (failed.get('status') == 'HOLD' and failed.get('fault_point') == index
                        and type(error_type) is str
                        and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,79}', error_type)):
                    owned['worker_error_type'] = error_type
            except Exception:
                owned['failure_metadata_status'] = 'HOLD'
            require(False, 'worker failed; no next phase')
        result_path = phase_paths(case,owned['phase'])['result']
        result_sha256 = sha256(result_path)
        result = read_json(result_path)
        require(sha256(result_path) == result_sha256,'worker result bytes changed during read')
        self.record(dict(stage='worker:result_verified',pid=owned['proc'].pid,
                         result_path=result_path,result_sha256=result_sha256,phase=owned['phase']))
        require(result.get('gateway_reaped') is True and result.get('gateway_exit') == 0, 'gateway exit unknown')
        self.provider.confirm_reaped(result['gateway'])
        result['worker_reaped'] = True
        os.close(owned['read_fd']); os.close(owned['write_fd'])
        self.results[(index, owned['phase'])] = result
        return result

    def teardown(self, case, phase):
        value = self.results[(case['fault_point'], phase)]
        return {k: value[k] for k in ('query_stopped', 'worker_reaped', 'gateway_reaped', 'gateway_exit')}

    def verify_phase(self, case, phase, result):
        require(result.get('fault_point') == case['fault_point'], 'worker case mismatch')
        if phase == 'expected_fault':
            facts = result['fault_evidence']
            require(facts['marker'] is True and facts['query_error'] is True, 'planned marker/error absent')
            batch = result['batch_id']
            require(_checkpoint_has(facts['physical'], 'offsets', batch) and
                    not _checkpoint_has(facts['physical'], 'commits', batch), 'failed checkpoint evidence absent')
        else:
            require(result['audit']['status'] == 'PASS_REFERENCE_SNAPSHOT_ONLY' and
                    result['checker_end']['end_offset_exclusive'] == 2, 'worker acceptance absent')
        return True

    def restart_broker(self, case, result):
        require(case['fault_point'] == 3 and self.restarts == 0 and result['next_offset'] == 1,
                'only one owned case3 restart authorized')
        owned = self.workers[3]
        require(owned['proc'].poll() is None, 'case3 live worker lost')
        marker = owned['first_marker']
        self.provider.confirm_alive(marker['gateway'])
        broker, identity = self.brokers[3]
        # 이 유일한 장애 phase에서는 query와 worker를 유지한 채 broker만 종료한다.
        require(self.provider.stop_live_broker(broker,identity,case,self.record,deadline=owned['deadline']), 'case3 broker stop unknown')
        self.restarts += 1
        new_broker,new_identity = self.provider.start_broker(self.packet,case,self.record,deadline=owned['deadline'])
        require(new_identity['pid'] != identity['pid'] or new_identity['startticks'] != identity['startticks'],
                'broker restart identity unchanged')
        self.brokers[3] = (new_broker, new_identity)
        self.provider.confirm_alive(marker['gateway'])
        send_pipe(owned['write_fd'], dict(kind='broker_ready', restart_count=1, broker=public_identity(new_identity),
            config_sha256=sha256(case['work']+'/broker.properties'), first_query_id=marker['query_id']))
        return dict(restart_count=1, old_reaped=True, ready=True, query_alive=True, same_data=True)

    def _cleanup_reap_evidence(self, owned):
        """동일 소유 FD의 제한된 로그와 실제 worker wait를 함께 검증한다."""
        saved = owned['identity']
        worker = public_identity(saved)
        confirmed = owned.get('confirmed_wait', {})
        require(saved['ppid'] == os.getpid() and
                saved['cgroup'] == self.packet['cgroup']['path'] and
                owned['proc'].pid == saved['pid'] and
                confirmed.get('identity') == worker and confirmed.get('reaped') is True and
                type(confirmed.get('exit')) is int and
                confirmed['exit'] == owned['proc'].returncode,
                'confirmed owned worker wait missing')
        self.runtime.flush()
        path = canonical_path(self.packet['outputs']['runtime_log'])
        require(str(path) == str(self.runtime.name), 'runtime log name mismatch')
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            before = os.fstat(descriptor)
            fields = ('st_dev', 'st_ino', 'st_mode', 'st_uid', 'st_nlink',
                      'st_size', 'st_mtime_ns', 'st_ctime_ns')
            require(fd_identity(descriptor) == self._runtime_identity ==
                    fd_identity(self.runtime.fileno()) and stat.S_ISREG(before.st_mode) and
                    before.st_uid == os.getuid() and before.st_nlink == 1 and
                    0 < before.st_size <= 2 * 1024 * 1024, 'owned runtime log unknown')
            with os.fdopen(os.dup(descriptor), 'rb') as stream:
                data = stream.read(before.st_size + 1)
            after = os.fstat(descriptor)
            named = os.stat(path, follow_symlinks=False)
            writer = os.fstat(self.runtime.fileno())
            require(len(data) == before.st_size and data.endswith(b'\n') and
                    all(getattr(before, key) == getattr(after, key) ==
                        getattr(named, key) == getattr(writer, key) for key in fields),
                    'runtime log changed during evidence read')
        finally:
            os.close(descriptor)
        lines = data.splitlines()
        require(len(lines) <= 16384, 'runtime evidence line bound exceeded')
        selected = []
        for line in lines:
            value = json.loads(line, object_pairs_hook=_pairs,
                parse_constant=lambda _: require(False, 'nonfinite runtime evidence'))
            require(type(value) is dict, 'runtime event object required')
            if (value.get('stage') in ('worker:launched', 'worker:after_wait',
                                     'gateway:spawned', 'gateway:after_wait') and
                    (value.get('pid') == saved['pid'] or value.get('ppid') == saved['pid'])):
                selected.append(value)
        def event(stage):
            matches = [value for value in selected if value.get('stage') == stage]
            require(len(matches) == 1, 'runtime ownership event missing/ambiguous')
            return matches[0]
        def identity(value):
            keys = ('pid', 'startticks', 'ppid', 'cgroup')
            require(all(key in value for key in keys) and
                    all(type(value[key]) is int and value[key] > 0
                        for key in ('pid', 'startticks', 'ppid')) and
                    type(value['cgroup']) is str, 'runtime public identity incomplete')
            return {key: value[key] for key in keys}
        launched, waited = event('worker:launched'), event('worker:after_wait')
        spawned, reaped = event('gateway:spawned'), event('gateway:after_wait')
        gateway = identity(spawned)
        require(identity(launched) == identity(waited) == worker and
                waited.get('reaped') is True and type(waited.get('exit')) is int and
                waited['exit'] == confirmed['exit'] and
                gateway['ppid'] == worker['pid'] and gateway['cgroup'] == worker['cgroup'] and
                gateway['pid'] != worker['pid'] and identity(reaped) == gateway and
                reaped.get('reaped') is True and type(reaped.get('exit')) is int and
                reaped['exit'] == 0 and
                selected.index(launched) < selected.index(waited) and
                selected.index(spawned) < selected.index(reaped) < selected.index(waited),
                'worker/gateway runtime reap evidence mismatch')
        require(self.provider.confirm_reaped(gateway) is True, 'gateway disappearance unknown')
        return True

    def _cleanup_case_broker(self, index):
        """원 owning parent의 증거가 모두 맞을 때 기존 종료 guard를 한 번 쓴다."""
        broker, identity = self.brokers[index]
        key = (index, identity['pid'], identity['startticks'])
        if key in self._broker_cleanup:
            return self._broker_cleanup[key]
        try:
            require(process_identity(os.getpid()) == self._owner_identity,
                    'original owning parent identity changed')
            require(self._cleanup_reap_evidence(self.workers[index]) is True,
                    'owned worker/gateway reap unknown')
            # 종료 시도가 불명으로 끝나도 재신호하지 않는다.
            self._broker_cleanup[key] = False
            clean = stop_owned_broker(broker, identity=identity, worker_reaped=True,
                gateway_reaped=True, timeout=CAPS['broker_wait_seconds'], record=self.record)
            self._broker_cleanup[key] = clean is True
            return clean is True
        except Exception:
            return False

    def cleanup_after_failure(self) -> dict:
        """불명 소유 자원은 보존하고 고정 cleanup 항목만 반환한다."""
        brokers = [dict(fault_point=index, cleaned=self._cleanup_case_broker(index))
                   for index in sorted(self.brokers)]
        clean = all(item['cleaned'] is True for item in brokers)
        return dict(status=('CLEANED' if brokers else 'NOT_NEEDED') if clean else 'HOLD',
                    cleaned=clean, brokers=brokers)

    def finish_case(self, case, result):
        require(self._cleanup_case_broker(case['fault_point']) is True, 'broker teardown incomplete')
        require(self.provider.foreign_generation_evidence(self.packet) is True,
                'existing native foreign-generation refusal evidence missing; no scope expansion')
        flags = {key: True for key in ACCEPTANCE_FLAGS}
        # 모든 flag는 아래 증거를 함께 보존한다. boolean result를 근거로 감사하지 않는다.
        flags['evidence'] = dict(query=result['query_id'], run_id=result['run_id'],
            checker_start=result['checker_start'], checker_end=result['checker_end'], journals=result['journals'],
            physical=result['physical'], raw_versions=result['raw_versions'], audit=result['audit'],
            final_snapshot=result['final_snapshot'], histories=result['histories'])
        self.record(dict(stage='case:complete', fault_point=case['fault_point'], evidence=disk_value(flags['evidence'])))
        return flags


    def complete(self, outcome):
        self.record(dict(stage='parent:complete' if outcome['status'] != 'HOLD' else 'parent:HOLD',
                         status=outcome['status'],pid=os.getpid()))
        exclusive_json(self.packet['outputs']['result'],disk_value(outcome))
        self.runtime.close()


def run_parent(packet, packet_path, decision_path, *, boundary=None):
    """3case를 한 번씩 순차 제어한다. doubles 결과는 준비 관측만 반환한다.

    외부 boundary 주입은 이 함수의 순수 제어 시험용이다. CLI는 주입하지 않는다.
    NativeBoundary는 실제 authority/독점 출력/자원/PG 검사 뒤 broker와 worker를
    소유한다. 주입 boundary/provider의 boolean 결과는 Native 성공 근거가 아니다.
    """
    require(packet.get('scope') == SCOPE and packet.get('phase_authority') == PHASE_AUTHORITY,
            'parent scope/phase mismatch')
    require(packet.get('cases') == _case_ids(), 'parent exact cases required')
    boundary = NativeBoundary(packet,packet_path,decision_path) if boundary is None else boundary
    results = []
    try:
        require(boundary.preflight(packet) is True, 'native preflight incomplete')
        for case in packet['cases']:
            phases = []
            for phase in PHASE_AUTHORITY[str(case['fault_point'])]:
                current = worker_phase(packet, case, phase, boundary=boundary)
                if phase == 'planned_resume':
                    failed = phases[0]
                    require(current.get('batch_id') == failed['batch_id'], 'resume must process actual failed batch')
                    require(current.get('same_checkpoint') is True and current.get('same_query_id') is True
                            and current.get('different_run_id') is True and current.get('raw_version_reused') is True,
                            'physical resume identity/version evidence incomplete')
                    if case['fault_point'] == 2:
                        require(current.get('ledger_skipped') is True and current.get('counts_delta') == 0
                                and current.get('metrics_delta') == 0 and current.get('history_unchanged') is True,
                                'committed replay mutated PG/history')
                phases.append(current)
            evidence = boundary.finish_case(case, phases[-1])
            require(all(evidence.get(k) is True for k in ACCEPTANCE_FLAGS), 'case acceptance incomplete')
            results.append(dict(fault_point=case['fault_point'], phases=phases, evidence=evidence))
        native = type(boundary) is NativeBoundary and boundary.native_mode
        outcome = dict(status='partial',fixture_only=True,scope=SCOPE,native_executed=native,
                       prepared_boundary_cases=results,native_acceptance=False,
                       native_case_acceptance=native,caller_must_confirm_driver_reap=native,driver_reaped=False)
        if native:
            outcome['driver'] = public_identity(process_identity(os.getpid()))
        if type(boundary) is NativeBoundary:
            boundary.complete(outcome)
        return outcome
    except Exception as exc:
        # root primary 오류는 cleanup/기록 실패나 child 오류로 덮지 않는다.
        held = dict(status='HOLD',fixture_only=True, scope=SCOPE, native_executed=bool(getattr(boundary,'native_mode',False) and getattr(boundary,'workers',{})),
                    completed_cases=results,error_type=type(exc).__name__,reason='authority/observation/cleanup incomplete')
        if type(boundary) is NativeBoundary:
            try:
                boundary.record_preflight_failure(exc)
            except Exception as failure:
                held['failure_record_error_type'] = type(failure).__name__
            try:
                held['cleanup'] = boundary.cleanup_after_failure()
            except Exception as failure:
                held['cleanup'] = dict(status='HOLD', cleaned=False, brokers=[],
                                       error_type=type(failure).__name__)
            child_errors = [owned['worker_error_type'] for owned in boundary.workers.values()
                            if 'worker_error_type' in owned]
            if child_errors:
                held['worker_error_type'] = child_errors[-1]
            if boundary.record is not None:
                try:
                    boundary.complete(held)
                except Exception as failure:
                    held['completion_error_type'] = type(failure).__name__
        return held


def checkpoint_failure_diagnostic(exc, *, phase, runner_sha256, observed_at_monotonic_ns) -> dict | None:
    """다음 실패의 고정 관측만 남기며 예외 본문이나 원경로는 읽지 않는다."""
    modules = {
        'ingest.stream_checkpoint_io': ('checkpoint_io', (
            '_path_parts', '_open_dir', '_walk', '_stamp', '_read_file', '_pairs',
            '_constant', '_json', '_read_identity', '_write_identity', '_same_root',
            'create_checkpoint_files', '_metadata', '_lines', '_commit_log',
            '_offset_log', '_logs', 'observe_checkpoint_files', 'start_from_checkpoint_files')),
        'ingest.stream_checkpoint': ('checkpoint', (
            '_int64', '_identity_valid', 'evaluate_checkpoint_start', 'start_guarded_query')),
    }
    kind = type(exc)
    if kind.__name__ != 'CheckpointHoldError' or kind.__module__ not in modules:
        return None
    if (type(phase) is not str or phase not in (
            'expected_fault', 'planned_resume', 'broker_restart', 'after_restart')
            or type(runner_sha256) is not str
            or re.fullmatch('[0-9a-f]{64}', runner_sha256) is None
            or type(observed_at_monotonic_ns) is not int
            or observed_at_monotonic_ns < 0):
        return None
    diagnostic = dict(reason_code='CHECKPOINT_FAILURE_OBSERVED',
        error_type='CheckpointHoldError', origin_module='UNKNOWN',
        origin_function=None, origin_line=None, caller_boundary=None, caller_line=None,
        underlying_error_type=None, phase=phase, runner_sha256=runner_sha256,
        observed_at_monotonic_ns=observed_at_monotonic_ns)
    runner_modules = ('__main__', 'run_s5_stream_recovery_001',
                      'scripts.run_s5_stream_recovery_001')
    frame_tb = exc.__traceback__
    # 끝까지 도달한 실제 허용 predicate만 선택한다. _hold와 _boundary는 제외한다.
    for _ in range(32):
        if frame_tb is None:
            break
        frame = frame_tb.tb_frame
        module = frame.f_globals.get('__name__')
        function = frame.f_code.co_name
        line = frame_tb.tb_lineno
        if type(module) is str and type(function) is str and type(line) is int and line > 0:
            allowed = modules.get(module)
            if allowed is not None and function in allowed[1]:
                diagnostic.update(origin_module=allowed[0], origin_function=function, origin_line=line)
            if ((module in runner_modules and function in ('physical_checkpoint', 'observe_until'))
                    or (module == 'ingest.stream_query' and function == 'start_kafka_query')
                    or (module in modules and function == 'start_from_checkpoint_files')):
                diagnostic.update(caller_boundary=function, caller_line=line)
        frame_tb = frame_tb.tb_next
    # 즉시 context의 고정 IO/parse 클래스만 확인하고 연쇄 예외는 따라가지 않는다.
    context_kind = type(exc.__context__)
    if context_kind in (OSError, FileNotFoundError, PermissionError, IsADirectoryError,
            NotADirectoryError, FileExistsError, BlockingIOError, InterruptedError,
            TimeoutError, ConnectionError, BrokenPipeError, ConnectionAbortedError,
            ConnectionRefusedError, ConnectionResetError, EOFError, ValueError,
            UnicodeDecodeError, UnicodeEncodeError, UnicodeTranslateError):
        diagnostic['underlying_error_type'] = context_kind.__name__
    elif context_kind.__module__ == 'json.decoder' and context_kind.__name__ == 'JSONDecodeError':
        diagnostic['underlying_error_type'] = 'JSONDecodeError'
    return diagnostic


def worker_entry(packet_path, decision_path, actual_argv, *, provider=None):
    """부모의 exact claim·FD·phase 검사를 통과한 worker만 Native API를 연다."""
    require(str(packet_path) == FINAL_PACKET and str(decision_path) == FINAL_DECISION,
            'worker final paths required')
    packet = prepare_check(packet_path, worker_owned=True)
    matches = [key for key, value in packet['worker_argv'].items() if value == list(actual_argv)]
    require(len(matches) == 1, 'worker argv not bound')
    decision = read_json(decision_path)
    require(decision.get('allow') is True and packet['execution_allowed'] is True and
            decision.get('scope') == SCOPE and decision.get('decision_path') == FINAL_DECISION and
            decision.get('packet_sha256') == sha256(packet_path), 'worker decision denied/hash mismatch')
    for key in ('systemd_launcher', 'command', 'worker_argv', 'phase_authority', 'outputs', 'caps'):
        require(decision.get(key) == packet[key], 'worker decision binding mismatch')
    check_cgroup(packet)
    index_text, phase = matches[0].split(':', 1)
    case = packet['cases'][int(index_text)-1]
    require(phase in PHASE_AUTHORITY[index_text], 'worker phase/case mismatch')
    root_claim = read_json(packet['outputs']['claim'])
    claim = read_json(phase_paths(case, phase)['claim'])
    parent = process_identity(os.getppid())
    require(claim.get('parent') == root_claim.get('parent') == public_identity(parent) and
            parent['cgroup'] == self_cgroup(), 'parent PID/startticks/PPID/cgroup claim mismatch')
    require([a.decode() for a in parent['argv']] == packet['parent_argv'], 'parent argv mismatch')
    for item in (claim, root_claim):
        require(item.get('packet_sha256') == sha256(packet_path) and
                item.get('decision_sha256') == sha256(decision_path), 'worker claim authority hash mismatch')
    require(claim.get('phase_case') == matches[0], 'worker claim phase mismatch')
    fd = int(os.environ.get('S5_RECOVERY_RUNTIME_FD', '-1'))
    read_fd = int(os.environ.get('S5_RECOVERY_READ_FD', '-1'))
    write_fd = int(os.environ.get('S5_RECOVERY_WRITE_FD', '-1'))
    require(len({fd,read_fd,write_fd}) == 3 and min(fd,read_fd,write_fd) >= 3, 'inherited handles missing')
    require(claim.get('runtime_fd') == fd and claim.get('runtime_identity') == fd_identity(fd), 'runtime FD mismatch')
    path_stat = canonical_path(packet['outputs']['runtime_log']).stat()
    require(fd_identity(fd) == dict(dev=path_stat.st_dev,ino=path_stat.st_ino,mode=stat.S_IFREG),
            'runtime path/FD not bound')
    for handle, name in ((read_fd,'pipe_read'),(write_fd,'pipe_write')):
        require(claim.get(name) == handle and claim.get(name+'_identity') == fd_identity(handle) and
                fd_identity(handle)['mode'] == stat.S_IFIFO, 'parent pipe FD mismatch')
    for key in ('result','gateway_log','error'):
        destination = canonical_path(phase_paths(case, phase)[key])
        require(not destination.exists(), 'worker output already exists')
    p = NativeProvider() if provider is None else provider
    packet['_authority'] = factory_authority(packet, packet_path, decision_path)
    # JVM/PG import와 환경 로드는 여기 이후에만 가능하다. 비밀을 환경에 주입하지 않는다.
    sys.pycache_prefix = case['work']+'/tmp/pycache'
    sys.path.insert(0,packet['source_root'])
    os.environ.clear(); os.environ.update(runtime_env(packet,case))
    os.environ.update(S5_RECOVERY_RUNTIME_FD=str(fd),S5_RECOVERY_READ_FD=str(read_fd),
                      S5_RECOVERY_WRITE_FD=str(write_fd))
    deadline = p.monotonic()+90
    with os.fdopen(os.dup(fd),'w',buffering=1) as runtime:
        write_record = jsonl_recorder(runtime)
        gateway_unknown = False
        def record(value):
            nonlocal gateway_unknown
            if value.get('stage') == 'gateway:spawned':
                gateway_unknown = True
            if value.get('stage') == 'gateway:after_wait' and value.get('reaped') is True:
                gateway_unknown = False
            write_record(value)
        record(dict(stage='worker:entered', **public_identity(process_identity(os.getpid())), reaped=False))
        def handoff(marker):
            require(case['fault_point'] == 3 and phase == 'broker_restart', 'handoff case mismatch')
            send_pipe(write_fd,marker)
            response = receive_pipe(read_fd,deadline=deadline,provider=p)
            broker = response.get('broker',{})
            require(response.get('kind') == 'broker_ready' and response.get('restart_count') == 1 and
                    response.get('first_query_id') == marker['query_id'] and
                    response.get('config_sha256') == packet['broker_configs']['3']['sha256'] and
                    broker.get('ppid') == parent['pid'] and broker.get('cgroup') == parent['cgroup'],
                    'broker handoff authority mismatch')
            p.confirm_alive(broker)
            return response
        try:
            result = real_worker(packet,case,phase,provider=p,record=record,handoff=handoff)
            p.write_json(phase_paths(case,phase)['result'],result)
            return result
        except BaseException as exc:
            checkpoint_diagnostic = None
            # 진단 생성이나 기록 실패로 원 primary 예외와 기존 HOLD 경로를 덮지 않는다.
            try:
                checkpoint_diagnostic = checkpoint_failure_diagnostic(exc, phase=phase,
                    runner_sha256=packet['pins'][SELF], observed_at_monotonic_ns=time.monotonic_ns())
            except BaseException:
                pass
            if checkpoint_diagnostic is not None:
                try:
                    record(dict(stage='worker:checkpoint_failure', checkpoint_diagnostic=checkpoint_diagnostic))
                except BaseException:
                    pass
            record(dict(stage='worker:HOLD',error_type=type(exc).__name__,gateway_unknown=gateway_unknown))
            p.write_json(phase_paths(case,phase)['result'],dict(status='HOLD',error_type=type(exc).__name__,
                gateway_reaped=not gateway_unknown, commit_known=False, fault_point=case['fault_point'],
                **({'checkpoint_diagnostic': checkpoint_diagnostic} if checkpoint_diagnostic is not None else {})))
            if gateway_unknown and provider is None:
                # stdin과 소유 관계를 보존한다. 강제 종료나 재기동하지 않는다.
                record(dict(stage='worker:preserved',pid=os.getpid(),reaped=False,status='HOLD'))
                threading.Event().wait()
            raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--packet', required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--prepare-check', action='store_true')
    mode.add_argument('--decision')
    parser.add_argument('--worker-case', choices=('1', '2', '3'), help=argparse.SUPPRESS)
    parser.add_argument('--worker-phase', help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        if args.prepare_check:
            require(args.worker_case is None and args.worker_phase is None, 'prepare worker forbidden')
            prepare_check(args.packet)
            print(json.dumps(dict(status='PREPARED_ONLY', native_execution=False,
                                  native_implementation_complete=NATIVE_IMPLEMENTATION_COMPLETE)))
            return 0
        require((args.worker_case is None) == (args.worker_phase is None), 'worker phase/case pair required')
        if args.worker_case is not None:
            worker_entry(args.packet, args.decision, list(sys.orig_argv))
            return 0
        else:
            packet, _decision = validate_authority(args.packet, args.decision, list(sys.orig_argv))
            result = run_parent(packet, args.packet, args.decision)
            # 경로·예외 원문에 비밀이 포함될 가능성을 피한다.
            print(json.dumps(dict(status=result['status'], native_execution=result['native_executed'])))
            return 0 if result.get('native_case_acceptance') is True else 2
        return 2
    except Exception as exc:
        print(json.dumps(dict(status='HOLD', error_type=type(exc).__name__)), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())

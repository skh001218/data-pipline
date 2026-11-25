"""실 admission을 통해 UI의 확정 부재와 최소 세 거부 조건을 확인한다."""
import ast
import copy
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
CONTROLLER = ROOT / 'scripts/run_stage3_scheduler_012.py'
KICKOFF = Path('/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff')
DRAFT = KICKOFF / 'S3-helper-runtime-012-preparation/packet-DRAFT.json'
SETTINGS = [
    ('maintenance_work_mem', '65536', 'kB'),
    ('max_connections', '100', None),
    ('shared_buffers', '16384', '8kB'),
    ('work_mem', '4096', 'kB'),
]


class SettingsCursor:
    """PG에 연결하지 않고 원 baseline 네 설정 조회만 허용한다."""

    def __init__(self):
        self.calls = []

    def execute(self, sql, params):
        expected = 'SELECT name,setting,unit FROM pg_settings WHERE name=ANY(%s) ORDER BY name'
        if sql != expected or params != (['shared_buffers', 'work_mem', 'maintenance_work_mem', 'max_connections'],):
            raise AssertionError('고정 baseline 외 PG 조회 금지')
        self.calls.append((sql, params))

    def fetchall(self):
        if len(self.calls) != 1:
            raise AssertionError('설정 조회는 정확히 한 번이어야 한다')
        return list(SETTINGS)


class RetainedServiceLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.packet = json.loads(DRAFT.read_text())
        self.assertEqual(self.packet['PG_memory_settings'], [list(row) for row in SETTINGS])
        # 원 helper는 실행하지 않고 SERVICES 리터럴만 읽어 이름과 순서를 보존한다.
        tree = ast.parse(Path(self.packet['guard_helper']).read_text())
        values = [ast.literal_eval(node.value) for node in tree.body
                  if isinstance(node, ast.Assign)
                  and any(isinstance(target, ast.Name) and target.id == 'SERVICES'
                          for target in node.targets)]
        self.assertEqual(len(values), 1)
        self.units = values[0]
        self.assertEqual(self.units, [
            'elp-stage3-local-ui-001.scope',
            'elp-stage3-backfill-C1-v2-api-001.service',
            'elp-stage3-contextfix-v5-api-001.service',
        ])
        spec = importlib.util.spec_from_file_location('retained_candidate_under_test', CONTROLLER)
        self.controller = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.controller)
        # 아래 PID는 전부 합성 숫자이며 실제 프로세스를 생성하거나 조회하지 않는다.
        self.observations = {}
        for index, unit in enumerate(self.units):
            self.observations[unit] = {
                'state': {
                    'LoadState': 'loaded', 'ActiveState': 'active', 'SubState': 'running',
                    'ControlGroup': '/synthetic-retained/' + unit,
                    'MainPID': str(910000001 + index),
                    'MemoryMax': '1073741824', 'MemorySwapMax': '0',
                },
                'cgroup_exists': True,
                'member_pids': [910000001 + index],
                'kernel_bounds': {'memory.max': '1073741824', 'memory.swap.max': '0'},
                'ownership_valid': True,
                'observation_complete': True,
            }
        self.observations[self.units[0]] = {
            'state': {
                'LoadState': 'not-found', 'ActiveState': 'inactive', 'SubState': 'dead',
                'ControlGroup': '', 'MainPID': '',
                'MemoryMax': 'infinity', 'MemorySwapMax': 'infinity',
            },
            'cgroup_exists': False, 'member_pids': [], 'kernel_bounds': {},
            'ownership_valid': True, 'observation_complete': True,
        }
        self.observer_calls = []
        self.legacy_calls = []
        self.docker_calls = []
        self.cursor = SettingsCursor()
        # PR68 외부 guard와 실수식은 대체하지 않고 정본 소스의 모듈을 그대로 쓴다.
        self.source_path = str(Path(self.packet['source_archive']) / 'src')
        self.path_patch = patch.object(sys, 'path', [self.source_path, *sys.path])
        self.path_patch.start()
        self.addCleanup(self.path_patch.stop)
        self.env_patch = patch.dict(os.environ, {
            'ELP_STAGE3_EXECUTION_GUARD_JSON': json.dumps(self.packet['PG_guard_baseline']),
        })
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)
        self.controller.observe_retained_service = self.fake_observe
        self.run_patch = patch.object(subprocess, 'run', side_effect=self.fake_external_run)
        self.run_patch.start()
        self.addCleanup(self.run_patch.stop)

    def fake_observe(self, unit):
        """외부 관측만 합성 자료로 바꾸며 실 admission/guard는 그대로 호출한다."""
        self.observer_calls.append(unit)
        return copy.deepcopy(self.observations[unit])

    def fake_external_run(self, argv, **kwargs):
        if argv[:4] == ['systemctl', '--user', 'show', self.units[0]] or (
                len(argv) >= 4 and argv[:3] == ['systemctl', '--user', 'show']
                and argv[3] in self.units):
            # observe가 없는 부모에서도 동일 state를 기존 show 형식으로 투영한다.
            if hasattr(self.controller, 'check_retained_services'):
                raise AssertionError('새 guard는 설치한 외부 관측함수를 호출해야 한다')
            unit = argv[3]
            self.legacy_calls.append(unit)
            properties = next(arg.split('=', 1)[1].split(',') for arg in argv
                              if arg.startswith('--property='))
            state = self.observations[unit]['state']
            return subprocess.CompletedProcess(argv, 0, '\n'.join(
                name + '=' + state.get(name, '') for name in properties) + '\n', '')
        if argv[:3] == ['docker', 'inspect', '--type']:
            baseline = self.packet['PG_guard_baseline']
            if argv[-1] != baseline['container_id']:
                raise AssertionError('고정 PG identity 외 docker 조회 금지')
            self.docker_calls.append(list(argv))
            observed = {
                'Id': baseline['container_id'], 'RestartCount': baseline['restart_count'],
                'State': {'Running': True, 'OOMKilled': False,
                          'StartedAt': baseline['started_at']},
            }
            return subprocess.CompletedProcess(argv, 0, json.dumps(observed), '')
        raise AssertionError('허용하지 않은 외부 명령: ' + repr(argv))

    def admission(self):
        return self.controller.prospective_admission(
            self.cursor, self.packet, {'SERVICES': self.units})

    def test_absent_ui_and_two_active_bounded_apis_admitted(self):
        """정확한 부재 UI와 기존 bounded API 둘은 실제 admission을 통과해야 한다."""
        result = self.admission()
        self.assertEqual(self.observer_calls, self.units)
        self.assertEqual(list(result['services']), self.units)
        self.assertEqual(len(self.cursor.calls), 1)
        self.assertEqual(len(self.docker_calls), 1)
        self.assertEqual(self.legacy_calls, [])
        self.assertEqual(result['N_connections'], 4)
        self.assertEqual(result['PG_memory_settings'], SETTINGS)
        self.assertEqual(result['bound_enforcement'], self.packet['enforcement'])
        self.assertEqual(result['client_cap'], self.packet['enforcement']['cap_bytes'])
        # 핀 검증 및 원 PR68 API/수식을 다시 호출해 실제 반환 예산을 비교한다.
        expected = self.controller.resource_budget(self.packet, result['resource_inputs'], fresh=True)
        self.assertEqual(result['actual_resource_budget'], expected)
        self.assertEqual(result['R_pg'], expected['pg_growth_bytes'])

    def assert_ui_held(self):
        with self.assertRaises(RuntimeError):
            self.admission()
        self.assertEqual(self.observer_calls, [self.units[0]])
        self.assertEqual(len(self.cursor.calls), 1)
        self.assertEqual(len(self.docker_calls), 1)
        self.assertEqual(self.legacy_calls, [])

    def test_inactive_ui_with_remaining_member_held(self):
        """비활성이어도 합성 회원 PID가 남으면 부재로 인정하지 않는다."""
        self.observations[self.units[0]]['member_pids'] = [910000099]
        self.assert_ui_held()

    def test_active_ui_with_infinite_cap_held(self):
        """활성 UI는 실제 회원과 소유권이 있어도 무제한 상한이면 거부한다."""
        ui = copy.deepcopy(self.observations[self.units[1]])
        ui['state']['ControlGroup'] = '/synthetic-retained/' + self.units[0]
        ui['state']['MemoryMax'] = 'infinity'
        ui['kernel_bounds']['memory.max'] = 'max'
        self.observations[self.units[0]] = ui
        self.assert_ui_held()

    def test_incomplete_observation_held(self):
        """부재 모양이어도 관측이 완료되지 않으면 HOLD한다."""
        self.observations[self.units[0]]['observation_complete'] = False
        self.assert_ui_held()


if __name__ == '__main__':
    unittest.main(verbosity=2)

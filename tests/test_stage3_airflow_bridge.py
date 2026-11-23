"""Airflow와 dbt 환경을 섞지 않고 실제 별도 Python CLI 경계를 실행한다."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pendulum
from dags import daily_batch as module


ROOT = Path(__file__).resolve().parents[1]
SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')


class WorkerBridgeTest(unittest.TestCase):
    def test_actual_dag_calls_separate_worker_with_fixture_boundaries(self):
        """실제 SDK Operator→별도 Python→실제 run_day를 연결하며 PG/dbt만 대역으로 둔다."""
        with tempfile.TemporaryDirectory(prefix='s3-worker-bridge-', dir=SCRATCH) as directory:
            tmp = Path(directory)
            conf = dict(run_id='airflow-worker-fixture', lake_root=str(tmp/'lake'),
                        output_dir=str(tmp/'output'), range_end_date='2019-10-31')
            original_popen = subprocess.Popen
            calls = []
            code = '''
from pathlib import Path
import sys
import pytest
from test_stage3_day_run import boundaries
from ingest import stage3_day_run
patcher = pytest.MonkeyPatch()
state = boundaries.__wrapped__(Path(sys.argv[1]), patcher)
patcher.setattr(stage3_day_run, '_settings', state.load_settings)
args = sys.argv[2:]
raise SystemExit(stage3_day_run.main(args))
'''
            def fixture_child(argv, **kwargs):
                calls.append(argv)
                self.assertEqual(Path(argv[0]), ROOT/'.venv/bin/python')
                self.assertEqual(argv[1:4], ['-B', '-m', 'ingest.stage3_day_run'])
                child_env = dict(kwargs['env'])
                child_env['PYTHONPATH'] = str(ROOT/'src')+os.pathsep+str(ROOT/'tests')
                kwargs['env'] = child_env
                return original_popen([argv[0], '-B', '-c', code, str(tmp), *argv[4:]], **kwargs)
            start = pendulum.datetime(2019,10,2,tz='UTC')
            task, = module.dag.tasks
            with patch.object(subprocess, 'Popen', side_effect=fixture_child):
                result = task.prepare_for_execution().execute({
                    'dag_run': SimpleNamespace(conf=conf),
                    'data_interval_start': start, 'data_interval_end':start.add(days=1),
                })
            self.assertEqual(len(calls), 1)
            self.assertEqual(result['status'], 'published')
            self.assertEqual(result['processed_date'], '2019-10-02')
            self.assertEqual(result['silver']['receipt']['counts']['silver'], 1)
            self.assertEqual(json.loads((tmp/'output/receipt.json').read_text()), result)

    def test_capture_error_reaps_child_without_kill_or_retry(self):
        """예외 경로에서도 자식 회수를 기다리고 강제종료·재시도를 하지 않는다."""
        from unittest.mock import Mock
        child = Mock()
        child.communicate.side_effect = OSError('fixture capture failure')
        child.wait.return_value = 1
        with patch.object(subprocess, 'Popen', return_value=child) as launch:
            with self.assertRaises(OSError):
                module._call_runner(lake_root=Path('/fixture/lake'), output_dir=Path('/fixture/out'),
                    run_id='fixture', processed_date=pendulum.date(2019,10,2),
                    range_end_date=pendulum.date(2019,10,31))
        launch.assert_called_once()
        child.wait.assert_called_once()
        child.kill.assert_not_called()


if __name__ == '__main__':
    unittest.main()

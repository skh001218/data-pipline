"""월분할 SDK 태스크가 외부 worker 실패를 한 번만 처리하는지 검증한다."""

from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.definitions.timetables.simple import NullTimetable
from airflow.sdk.exceptions import AirflowFailException

from dags import monthly_split


class MonthlySplitTest(unittest.TestCase):
    def test_manual_monthly_task_fails_without_retry(self):
        dag = monthly_split.dag
        task, = dag.tasks
        self.assertIsInstance(dag, DAG)
        self.assertEqual(dag.dag_id, "monthly_split")
        self.assertIsInstance(dag.timetable, NullTimetable)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertTrue(dag.is_paused_upon_creation)
        self.assertIsInstance(task, PythonOperator)
        self.assertEqual(task.retries, 0)

        directory = self.enterContext(TemporaryDirectory())
        lake = Path(directory) / "lake"
        conf = {
            "lake_root": str(lake),
            "month": "2019-10",
            "source_file_id": "a" * 64,
            "expected_run_id": "monthly-dag-fixture",
        }
        project = Path(monthly_split.__file__).resolve().parents[1]
        argv = [
            str(project / ".venv/bin/python"), "-B", "-m", "ingest.stage3_monthly",
            "--lake-root", conf["lake_root"], "--month", conf["month"],
            "--source-file-id", conf["source_file_id"], "--expected-run-id", conf["expected_run_id"],
        ]
        failure = subprocess.CalledProcessError(1, argv)
        worker = self.enterContext(patch.object(monthly_split.subprocess, "run", side_effect=failure))

        with self.assertRaisesRegex(AirflowFailException, "월 worker"):
            task.prepare_for_execution().execute({"dag_run": SimpleNamespace(conf=conf)})

        worker.assert_called_once()
        self.assertEqual(worker.call_args.args, (argv,))
        environment = worker.call_args.kwargs["env"]
        self.assertEqual(environment["PYTHONPATH"], str(project / "src"))
        self.assertNotIn("PYTHONHOME", environment)
        self.assertFalse(lake.exists())

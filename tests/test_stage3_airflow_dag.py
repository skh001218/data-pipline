"""설치된 Airflow에서 daily_batch 태스크와 Python 실행 경계를 확인한다."""

import json
import sys
import unittest
from datetime import date, timedelta
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from unittest.mock import Mock, patch

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronDataIntervalTimetable
from airflow.sdk.api.datamodels._generated import DagRun
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.encoders import encode_timetable
from airflow.timetables.base import TimeRestriction

from dags.daily_batch import _call_runner, dag


class DailyBatchTest(unittest.TestCase):
    def setUp(self):
        self.task, = dag.tasks
        self.start = pendulum.datetime(2019, 10, 2, tz="UTC")
        self.conf = {
            "lake_root": "/offline/bronze-silver",
            "output_dir": "/offline/output",
            "run_id": "approved_day_01",
            "range_end_date": "2019-10-31",
        }
        self.receipt = {"status": "published", "processed_date": "2019-10-02"}
        handler = ModuleType("ingest.stage3_day_run")
        self.settings_provider = Mock(name="offline_settings_provider")
        self.run_day = Mock(return_value=self.receipt)
        # 운영 설정을 읽지 않도록 A의 실행 경계에 대역 설정 공급자를 연결한다.
        handler.run_day = partial(self.run_day, settings_provider=self.settings_provider)
        self.enterContext(patch.dict(sys.modules, {handler.__name__: handler}))
        # 날짜·실패 처리 시험에서는 새 외부 CLI 경계만 대역으로 교체한다.
        self.enterContext(patch('dags.daily_batch._call_runner', handler.run_day))

    def execute_interval(self, start, end):
        # 실제 SDK 실행 컨텍스트에서 사용하는 DAG 실행 모델에 설정을 넣는다.
        run = DagRun(
            dag_id=dag.dag_id,
            run_id="airflow_fixture",
            logical_date=end,
            data_interval_start=start,
            data_interval_end=end,
            run_after=end,
            start_date=None,
            end_date=None,
            run_type="scheduled",
            state="running",
            conf=self.conf,
            consumed_asset_events=[],
            partition_key=None,
        )
        return self.task.prepare_for_execution().execute(
            {"dag_run": run, "data_interval_start": start, "data_interval_end": end}
        )

    def test_dag_properties_and_first_two_data_intervals(self):
        self.assertIsInstance(dag, DAG)
        self.assertEqual(dag.dag_id, "daily_batch")
        self.assertEqual(dag.start_date, self.start)
        self.assertEqual(dag.timezone.name, "UTC")
        self.assertTrue(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertTrue(dag.is_paused_upon_creation)
        self.assertIsInstance(self.task, PythonOperator)
        self.assertTrue(self.task.depends_on_past)
        self.assertTrue(self.task.ignore_first_depends_on_past)
        self.assertEqual(self.task.retries, 0)
        self.assertIsInstance(dag.timetable, CronDataIntervalTimetable)

        # 직렬화된 스케줄에서 Airflow가 첫 두 논리 날짜를 연속 생성하는지 확인한다.
        timetable = decode_timetable(encode_timetable(dag.timetable))
        restriction = TimeRestriction(dag.start_date, dag.end_date, dag.catchup)
        previous = None
        for day in (2, 3):
            info = timetable.next_dagrun_info(
                last_automated_data_interval=previous, restriction=restriction
            )
            expected_start = pendulum.datetime(2019, 10, day, tz="UTC")
            self.assertEqual(info.data_interval.start, expected_start)
            self.assertEqual(info.data_interval.end, expected_start.add(days=1))
            self.assertEqual(info.run_after, info.data_interval.end)
            previous = info.data_interval

    def test_run_day_receives_explicit_settings_and_interval_start_date(self):
        first_receipt = self.execute_interval(self.start, self.start.add(days=1))
        self.assertEqual(json.loads(json.dumps(first_receipt)), self.receipt)
        self.run_day.assert_called_once_with(
            lake_root=Path("/offline/bronze-silver"),
            output_dir=Path("/offline/output"),
            run_id="approved_day_01",
            processed_date=date(2019, 10, 2),
            range_end_date=date(2019, 10, 31),
            settings_provider=self.settings_provider,
        )

        self.run_day.reset_mock()
        self.conf["run_id"] = "approved_day_02"
        self.execute_interval(self.start.add(days=1), self.start.add(days=2))
        self.run_day.assert_called_once_with(
            lake_root=Path("/offline/bronze-silver"),
            output_dir=Path("/offline/output"),
            run_id="approved_day_02",
            processed_date=date(2019, 10, 3),
            range_end_date=date(2019, 10, 31),
            settings_provider=self.settings_provider,
        )

    def test_only_matching_date_passes_prior_to_worker_cli(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        prior = "stage3-d20191002-001"
        rows = {}
        for offset, suffix in ((0, "002"), (1, "001")):
            day = self.start.add(days=offset).date()
            run_id = f"stage3-d{day:%Y%m%d}-{suffix}"
            output_dir = root / run_id
            output_dir.mkdir()
            row = dict(self.conf, lake_root=str(root / "lake"), output_dir=str(output_dir),
                       run_id=run_id)
            (output_dir / "receipt.json").write_text(json.dumps({
                "status": "published", "run_id": run_id, "processed_date": day.isoformat(),
                "range_end_date": row["range_end_date"],
            }))
            rows[day.isoformat()] = row
        rows["2019-10-02"]["equivalence_prior_run"] = prior
        self.conf = {"daily_inputs": rows}

        # 실제 SDK 태스크와 argv 조립을 실행하고 worker 프로세스 경계만 대역으로 둔다.
        with patch("dags.daily_batch._call_runner", _call_runner):
            with patch("dags.daily_batch.subprocess.Popen") as spawn:
                spawn.return_value.wait.return_value = 0
                for offset in (0, 1):
                    start = self.start.add(days=offset)
                    self.execute_interval(start, start.add(days=1))

        self.assertEqual(spawn.call_count, 2)
        first, second = [call.args[0] for call in spawn.call_args_list]
        option = "--equivalence-prior-run"
        self.assertEqual(first.count(option), 1)
        self.assertEqual(first[first.index(option) + 1], prior)
        self.assertEqual(first[first.index("--processed-date") + 1], "2019-10-02")
        self.assertEqual(second[second.index("--processed-date") + 1], "2019-10-03")
        self.assertNotIn(option, second)
        self.assertNotIn(prior, second)

    def test_rejects_invalid_utc_interval_before_calling_handler(self):
        for start, end in (
            (self.start, self.start + timedelta(hours=23)),
            (self.start.add(hours=1), self.start.add(days=1, hours=1)),
        ):
            with self.subTest(start=start, end=end):
                with self.assertRaisesRegex(AirflowFailException, "UTC"):
                    self.execute_interval(start, end)
        self.run_day.assert_not_called()

    def test_requires_explicit_run_id_and_paths(self):
        for key in ("run_id", "lake_root", "output_dir"):
            with self.subTest(absent=key):
                value = self.conf.pop(key)
                try:
                    with self.assertRaisesRegex(AirflowFailException, key):
                        self.execute_interval(self.start, self.start.add(days=1))
                finally:
                    self.conf[key] = value
        self.run_day.assert_not_called()

    def test_requires_explicit_range_end_date(self):
        for value in (None, "2019-10-32", "20191003"):
            with self.subTest(range_end_date=value):
                self.conf["range_end_date"] = value
                with self.assertRaisesRegex(AirflowFailException, "range_end_date"):
                    self.execute_interval(self.start, self.start.add(days=1))
        self.run_day.assert_not_called()

    def test_propagates_original_handler_failure_once(self):
        failure = RuntimeError("offline handler failure")
        self.run_day.side_effect = failure
        with self.assertRaises(RuntimeError) as error:
            self.execute_interval(self.start, self.start.add(days=1))
        self.assertIs(error.exception, failure)
        self.run_day.assert_called_once()

    def test_nonpublished_receipts_fail_the_task(self):
        for status in ("unpublished", "hold"):
            with self.subTest(status=status):
                self.run_day.reset_mock()
                self.run_day.return_value = {"status": status}
                with self.assertRaisesRegex(AirflowFailException, status):
                    self.execute_interval(self.start, self.start.add(days=1))
                self.run_day.assert_called_once()


if __name__ == "__main__":
    unittest.main()

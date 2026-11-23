"""알프가 확정한 날짜별 입력과 30개 UTC 구간을 실제 SDK에서 확인한다."""
import unittest
from datetime import date
from unittest.mock import Mock, patch
from types import SimpleNamespace
import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.encoders import encode_timetable
from airflow.timetables.base import TimeRestriction
from dags import daily_batch as module


class ExplicitMappingTest(unittest.TestCase):
    def test_scheduled_interval_selects_only_explicit_date(self):
        """conf가 없는 예약 실행도 명시 매핑을 선택하고 없는 날짜는 worker 전 차단한다."""
        item = dict(run_id='stage3-d20191002-001', lake_root='/fixture/lake',
                    output_dir='/fixture/stage3-d20191002-001', range_end_date='2019-10-31')
        inputs = {'2019-10-02': item}
        task, = module.dag.tasks
        start = pendulum.datetime(2019,10,2,tz='UTC')
        context = {'dag_run':SimpleNamespace(conf={}), 'params':{'daily_inputs':inputs},
                   'data_interval_start':start,'data_interval_end':start.add(days=1)}
        with patch.object(module, '_call_runner', return_value={'status':'published'}) as worker:
            task.prepare_for_execution().execute(context)
            self.assertEqual(worker.call_args.kwargs['run_id'], item['run_id'])
            self.assertEqual(worker.call_args.kwargs['processed_date'],date(2019,10,2))
            self.assertEqual(worker.call_args.kwargs['range_end_date'],date(2019,10,31))
            worker.reset_mock()
            context.update(data_interval_start=start.add(days=1),data_interval_end=start.add(days=2))
            with self.assertRaises(AirflowFailException):task.prepare_for_execution().execute(context)
            worker.assert_not_called()

    def test_scheduler_config_is_explicit_json_only(self):
        """정적 DAG 설정을 제공할 수 있고 잘못된 JSON은 파싱 단계에서 거부한다."""
        import os
        configured={'2019-10-02':{'run_id':'stage3-d20191002-001'}}
        import json
        with patch.dict(os.environ, {'ELP_STAGE3_DAILY_INPUTS_JSON':json.dumps(configured)}):
            self.assertEqual(module._declared_inputs(), configured)
        with patch.dict(os.environ, {'ELP_STAGE3_DAILY_INPUTS_JSON':'[]'}):
            with self.assertRaises(AirflowFailException):module._declared_inputs()

    def test_scheduler_enumerates_exact_approved_dates(self):
        """실제 timetable이 10/2~10/31만 생성하며 10/1과 11월을 실행하지 않는다."""
        timetable = decode_timetable(encode_timetable(module.dag.timetable))
        restriction = TimeRestriction(module.dag.start_date,module.dag.end_date,True)
        dates=[]; previous=None
        for _ in range(32):
            info=timetable.next_dagrun_info(last_automated_data_interval=previous,restriction=restriction)
            if info is None:break
            dates.append(info.data_interval.start.date().isoformat());previous=info.data_interval
        self.assertEqual(dates,[f'2019-10-{n:02d}' for n in range(2,32)])


if __name__=='__main__':unittest.main()

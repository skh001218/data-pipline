"""기존 Spark 일별 정제기를 월간 caller가 순서대로 연결하는 최소 확인. 실제 Spark/lake/DB는 실행하지 않는다."""
import importlib.util
import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

HERE=Path(__file__).resolve().parents[1]
# 병합된 저장소에서는 자체 src를 사용하고, 부모의 분리 후보 확인 때만 기존 component 경로를 명시한다.
DEPENDENCY=Path(os.environ.get('ELP_S4_COMPONENT_SOURCE',str(HERE/'src')))
sys.path.insert(0,str(DEPENDENCY))

class MonthlyConnectionTests(unittest.TestCase):
    def load_caller(self):
        path=HERE/'src/ingest/spark_monthly.py'
        self.assertTrue(path.is_file(),'월간 정제 caller가 없어 기존 일별 Spark 구현을 실월간 입력에 연결하지 못함')
        spec=importlib.util.spec_from_file_location('monthly_candidate',path)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        return module.prepare_spark_month_candidates

    def inputs(self):
        from datetime import date,timedelta
        days=[date(2019,10,1)+timedelta(days=i) for i in range(31)]
        counts={d.isoformat():1 for d in days}
        outputs=[SimpleNamespace(dataset='bronze_real',partition='event_date='+d.isoformat(),version='bronze-001',rows=1) for d in days]
        run=SimpleNamespace(run_id='bronze-001',source_file_id='a'*64,row_total_verified=True,outputs=outputs)
        return counts,run

    def test_existing_day_processor_is_connected_for_whole_month(self):
        caller=self.load_caller();counts,run=self.inputs();seen=[];backend=object();spark=object()
        def prepare(b,s,**kwargs):
            self.assertIs(b,backend);self.assertIs(s,spark);seen.append(kwargs)
            return {'quality_counts':{'input_count':1,'silver_count':1,'quarantine_count':0,'retransmission_count':0},'paths':{}}
        with patch('lake_io.bronze_runs.active_bronze_run',return_value=run),patch('ingest.spark_silver_pipeline.prepare_spark_silver_candidates',side_effect=prepare):
            result=caller(backend,spark,run_id='spark-oct-001',reader_id='month-reader',source_file_id='a'*64,expected_run_id='bronze-001',day_counts=counts,batch_size=2,allowed_event_types=('view','cart','purchase','remove_from_cart'))
        self.assertEqual([x['day'].isoformat() for x in seen],sorted(counts))
        self.assertEqual(len({x['run_id'] for x in seen}),31)
        self.assertEqual(result['counts'],{'input_count':31,'silver_count':31,'quarantine_count':0,'retransmission_count':0})
        self.assertFalse(result['published'])

    def test_failed_day_stops_without_retry_or_cleanup(self):
        caller=self.load_caller();counts,run=self.inputs();seen=[];failure=RuntimeError('synthetic-day-failure')
        def prepare(*args,**kwargs):
            seen.append(kwargs['day'].isoformat())
            if len(seen)==2:raise failure
            return {'quality_counts':{'input_count':1,'silver_count':1,'quarantine_count':0,'retransmission_count':0},'paths':{}}
        with patch('lake_io.bronze_runs.active_bronze_run',return_value=run),patch('ingest.spark_silver_pipeline.prepare_spark_silver_candidates',side_effect=prepare):
            with self.assertRaises(RuntimeError) as caught:
                caller(object(),object(),run_id='spark-oct-001',reader_id='month-reader',source_file_id='a'*64,expected_run_id='bronze-001',day_counts=counts,batch_size=2,allowed_event_types=('view',))
        self.assertIs(caught.exception,failure);self.assertEqual(seen,['2019-10-01','2019-10-02'])

if __name__=='__main__':unittest.main()

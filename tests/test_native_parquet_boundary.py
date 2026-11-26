"""실제 후보 함수의 Parquet→유한 Arrow 연결 정상/늦은 혼입 거부 최소 확인. Spark 실행만 double이다."""
import importlib.util,os,sys,tempfile,unittest
from collections import Counter
from contextlib import contextmanager
from datetime import date,datetime,timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql.types import DecimalType

ROOT=Path(__file__).resolve().parents[1]
SOURCE=Path(os.environ.get('ELP_S4_COMPONENT_SOURCE',str(ROOT/'src')))
sys.path.insert(0,str(SOURCE))
from lake_io import LocalBackend,DatasetPolicy
from ingest.silver import _ORIGINAL_FIELDS

class NativeParquetBoundary(unittest.TestCase):
    def invoke(self,bad=False):
        path=Path(os.environ.get('ELP_S4_TRANSFER_MODULE',str(ROOT/'src/ingest/spark_silver_pipeline.py')))
        spec=importlib.util.spec_from_file_location('native_parquet_candidate',path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        day=date(2019,10,2);sid='a'*64;held=[False];calls=[]
        rows=[]
        for i in range(3):
            row={n:'value' for n in _ORIGINAL_FIELDS}
            row.update(event_time='2019-10-02 00:00:00 UTC',price=Decimal('1.20'),price_raw='1.20',source_file_id=sid,source_record_no=i+1,source_event_id=str(i+1),event_date=day,data_origin='real',event_ts_utc=datetime(2019,10,2,tzinfo=timezone.utc),session_key='session',quality_flags=[],brand_normalized='brand',category_code_normalized='category')
            rows.append(row)
        if bad:rows[-1]['data_origin']='fault_test'
        class Frame:
            schema={'price':SimpleNamespace(dataType=DecimalType(6,2))}
            sparkSession=SimpleNamespace(conf=SimpleNamespace(get=lambda key:'16'))
            def __init__(self,kind):self.kind=kind
            def repartition(self,count):return self
            def toLocalIterator(self,*a,**k):raise AssertionError('JVM_TASK_RESULT_TRANSFER_FORBIDDEN')
            @property
            def write(self):return self
            def mode(self,value):
                assert value=='errorifexists';return self
            def parquet(self,target):
                assert held[0];folder=Path(target);folder.mkdir(exist_ok=False)
                schema=schemas[self.kind];values=rows if self.kind=='silver_events' else []
                pq.write_table(pa.Table.from_pylist(values,schema=schema),folder/'part-00000.parquet')
                calls.append(self.kind)
        result=SimpleNamespace(silver_rows=Frame('silver_events'),quarantine_rows=Frame('quarantine_silver'),input_count=3,silver_count=3,quarantine_count=0,retransmission_count=0,quarantine_reason_counts={},original_field_missing_counts={n:0 for n in _ORIGINAL_FIELDS})
        schemas=module._schemas(result)
        bronze=SimpleNamespace(input_count=3,run_id='bronze-test',source_file_id=sid,day=day)
        @contextmanager
        def reader(*a,**k):
            held[0]=True
            try:yield {'bronze':bronze,'silver':result}
            finally:held[0]=False
        scratch=Path(os.environ['TMPDIR'])
        with tempfile.TemporaryDirectory(dir=scratch) as tmp:
            backend=LocalBackend(Path(tmp)/'lake',policy=DatasetPolicy('real'))
            # 공개 staging API로 실제 lake와 같은 파일시스템의 빈 data 루트만 준비한다.
            for ds in schemas:backend.staging_dir(ds,'event_date='+day.isoformat(),'candidate')
            spill=Path(tmp)/'scratch';spill.mkdir()
            with patch.dict(os.environ,{'TMPDIR':str(spill)}),patch('ingest.spark_silver.reading_spark_silver_day',reader):
                if bad:
                    with self.assertRaisesRegex(ValueError,'입력 ID 불일치'):
                        module.prepare_spark_silver_candidates(backend,object(),run_id='candidate',reader_id='reader',source_file_id=sid,expected_run_id='bronze-test',day=day,allowed_event_types=('view',),expected_input_count=3,batch_size=2)
                    self.assertTrue(list(spill.rglob('*.parquet')),'실패한 중간 출력은 보존되어야 함')
                    for ds in schemas:
                        self.assertFalse((backend.staging_dir(ds,'event_date='+day.isoformat(),'candidate')/'part-000000.parquet').exists())
                else:
                    output=module.prepare_spark_silver_candidates(backend,object(),run_id='candidate',reader_id='reader',source_file_id=sid,expected_run_id='bronze-test',day=day,allowed_event_types=('view',),expected_input_count=3,batch_size=2)
                    with pq.ParquetFile(output['paths']['silver_events']) as f:
                        self.assertEqual(f.schema_arrow,schemas['silver_events']);actual=f.read().to_pylist()
                    key=lambda row:tuple(tuple(row[n]) if isinstance(row[n],list) else row[n] for n in schemas['silver_events'].names)
                    self.assertEqual(Counter(map(key,actual)),Counter(map(key,rows)))
                    self.assertEqual(output['quality_counts']['silver_count'],3)
            self.assertFalse(held[0]);self.assertEqual(calls,['silver_events','quarantine_silver'])

    def test_native_output_then_arrow_preserves_all_columns_and_rows(self):self.invoke()
    def test_late_foreign_origin_retains_intermediate_but_no_final_candidate(self):self.invoke(bad=True)

if __name__=='__main__':unittest.main()

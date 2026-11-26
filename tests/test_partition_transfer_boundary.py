"""실제 _batches의 결과 전송 분할·배치·행 보존만 확인한다. Spark/실데이터/게시 실행 없음."""
import importlib.util
from collections import Counter
from datetime import date
from pathlib import Path
from types import SimpleNamespace
import sys
import pyarrow as pa


def check(source):
    """JVM 전송 경계만 double로 두고 실제 Arrow 변환과 모든 결과 행을 확인한다."""
    sys.path.insert(0,str(Path(sys.argv[2]) if len(sys.argv)>2 else source.parents[1]))
    spec=importlib.util.spec_from_file_location('transfer_boundary_candidate',source)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    day=date(2019,10,1);source_id='a'*64
    rows=[dict(source_event_id=identity,source_record_no=i,source_file_id=source_id,data_origin='real',event_date=day) for i,identity in enumerate(('x','y','z'),1)]
    class Frame:
        def __init__(self):
            self.partitions=None
            self.sparkSession=SimpleNamespace(conf=SimpleNamespace(get=lambda key:'16' if key=='spark.sql.shuffle.partitions' else None))
        def repartition(self,count):
            self.partitions=count
            return self
        def toLocalIterator(self,prefetchPartitions=False):
            assert self.partitions==16,'Arrow 배치 이전의 Spark 결과 전송 분할이 빠져 있음'
            assert prefetchPartitions is False,'동시에 다음 파티션을 선취하지 않음'
            return iter(SimpleNamespace(asDict=lambda row=row:row.copy()) for row in rows)
    schema=pa.schema([pa.field('source_event_id',pa.string()),pa.field('source_record_no',pa.int64())])
    frame=Frame()
    batches=list(module._batches(frame,schema,day=day,source_file_id=source_id,batch_size=2,accepted=False))
    assert [table.num_rows for table in batches]==[2,1]
    actual=[row for table in batches for row in table.to_pylist()]
    assert Counter(tuple(row[name] for name in schema.names) for row in actual)==Counter((r['source_event_id'],r['source_record_no']) for r in rows)
    print('PARTITION_TRANSFER_BOUNDARY_PASS: configured16/no-prefetch/Arrow2+1/all3rows preserved; no native heap-fit claim')

if __name__=='__main__':
    check(Path(sys.argv[1]) if len(sys.argv)>1 else Path(__file__).resolve().parents[1]/'src/ingest/spark_silver_pipeline.py')

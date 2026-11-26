"""폐기된 repartition16 계약 대신 현재 Parquet 파일→Arrow 배치·행 보존 계약만 확인한다. Spark 실행 없음."""
import importlib.util
from collections import Counter
from datetime import date
from pathlib import Path
import sys
import tempfile
import pyarrow as pa
import pyarrow.parquet as pq


def check(source):
    """현재 _batches의 실제 파일 입력과 Arrow 변환을 확인한다. 힙 적합성 시험이 아니다."""
    sys.path.insert(0,str(Path(sys.argv[2]) if len(sys.argv)>2 else source.parents[1]))
    spec=importlib.util.spec_from_file_location('transfer_boundary_candidate',source)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    day=date(2019,10,1);source_id='a'*64
    rows=[dict(source_event_id=identity,source_record_no=i,source_file_id=source_id,data_origin='real',event_date=day) for i,identity in enumerate(('x','y','z'),1)]
    schema=pa.schema([pa.field('source_event_id',pa.string()),pa.field('source_record_no',pa.int64())])
    with tempfile.TemporaryDirectory() as directory:
        path=Path(directory)/'part-00000.parquet'
        pq.write_table(pa.Table.from_pylist(rows),path)
        batches=list(module._batches((path,),schema,day=day,source_file_id=source_id,batch_size=2,accepted=False))
    assert [table.num_rows for table in batches]==[2,1]
    actual=[row for table in batches for row in table.to_pylist()]
    assert Counter(tuple(row[name] for name in schema.names) for row in actual)==Counter((r['source_event_id'],r['source_record_no']) for r in rows)
    print('PARQUET_ARROW_BOUNDARY_PASS: actual file/Arrow2+1/all3rows preserved; retired repartition16 assertion removed; no Spark/heap-fit claim')

if __name__=='__main__':
    check(Path(sys.argv[1]) if len(sys.argv)>1 else Path(__file__).resolve().parents[1]/'src/ingest/spark_silver_pipeline.py')

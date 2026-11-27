"""부모가 확인한 raw silver 연결의 필수 두 접점만 외부효과 대역으로 검사한다."""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
import importlib.util

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('g0_existing_render_helpers', ROOT/'tests/test_generalization_generate.py')
helpers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helpers)


def test_raw_silver_product_uses_legacy_nullable(tmp_path):
    """정제 silver의 원문 상품을 기존 fct_events와 같은 규칙으로 변환해야 한다."""
    from src.generalization.contracts import load_contract
    contract = load_contract(ROOT/'sources/rees46.yaml')
    out = tmp_path/'raw-link'
    helpers._generate(contract, out)
    with duckdb.connect() as db:
        db.execute("""create table g0_common_events as select * from (values
          ('s', ' p ', 'view', timestamp '2019-10-01', 'id1', 'real'),
          ('s', '', 'cart', timestamp '2019-10-01 00:00:01', 'id2', 'real'),
          ('s', null, 'cart', timestamp '2019-10-01 00:00:02', 'id3', 'real')
        ) t(session_key,object_id,action,event_ts_utc,event_id,data_origin)""")
        db.execute("alter table g0_common_events add column attributes json default '{}'")
        expected_sql = helpers._render(out,'g0_compat_events')
        actual = db.execute('select product_id from ('+expected_sql+') order by source_event_id').fetchall()
        # baseline 매크로는 빈/공백만 NULL로 바꾸며 정상 원문 양끝 공백은 보존한다.
        assert actual == [(' p ',),(None,),(None,)]


def test_copy_uses_existing_reader_lifetime_and_typed_copy(tmp_path,monkeypatch):
    """진짜 parquet/기존 load_silver_rows를 연결하되 DB와 공개 lake만 대역 처리한다."""
    from src.generalization import existing_inputs as bridge
    from ingest.pg_load import _COLUMNS
    day = date(2019,10,1)
    monkeypatch.setattr(bridge,'DAYS',((day,1),))
    row = {name:None for name,_ in _COLUMNS}
    row.update(source_file_id=bridge.SOURCE_FILE_ID,source_record_no=1,
               source_event_id='synthetic-id',event_date=day,data_origin='real',
               price=Decimal('12.3400'),quality_flags=[],
               event_ts_utc=datetime(2019,10,1,tzinfo=timezone.utc))
    path = tmp_path/'synthetic.parquet'
    pq.write_table(pa.Table.from_pylist([row]),path)

    @dataclass
    class Manifest:
        dataset:str='silver_events'
        partition:str='event_date=2019-10-01'
        version:str='synthetic-test-only'

    class Backend:
        active=False
        @contextmanager
        def reading(self,reader,dataset,partition,verify):
            assert verify and dataset=='silver_events' and partition==Manifest.partition
            self.active=True
            try:yield Manifest(),[path]
            finally:self.active=False
    backend=Backend()
    captured=[]
    class Cursor:
        def __enter__(self):return self
        def __exit__(self,*args):return False
        def execute(self,query):captured.append(query.as_string())
        @contextmanager
        def copy(self,query):
            class Stream:
                def write_row(self,values):
                    assert backend.active
                    assert values[7]==Decimal('12.3400')
            yield Stream()
    class Connection:
        autocommit=False
        def cursor(self):return Cursor()
    result=bridge.copy_existing_silver(Connection(),backend,schema='t2_synthetic_only',reader_id='synthetic-reader')
    assert result['rows']==1 and not backend.active
    assert len(captured)==2 and captured[1].startswith('CREATE VIEW ')

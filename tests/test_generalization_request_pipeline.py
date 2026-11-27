"""G1의 실제 리더 연결과 기존 원자 포인터의 정상/실패 접점만 검사한다."""
import gzip
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import pytest
from lake_io import DatasetPolicy, LocalBackend, lock_key
from generalization.contracts import load_contract

ROOT = Path(__file__).resolve().parents[1]


def test_reader_stage_counts_and_typed_silver(tmp_path):
    """원본 한 줄씩의 분류와 typed 공통 결과를 실제 소형 파이프라인으로 확인한다."""
    from generalization.request_pipeline import prepare_request_run
    import pyarrow.parquet as pq
    source = tmp_path / 'NASA_access_log_Jul95.gz'
    with gzip.open(source, 'wt', encoding='latin-1') as stream:
        for _ in range(100):
            stream.write('synthetic.invalid - - [31/Jul/1995:23:59:59 -0400] "GET /fixture HTTP/1.0" 200 -\n')
        stream.write('invalid synthetic fixture\n')
    # 정본의 1% 품질 한도 안에서 분류 경로를 확인한다.
    contract = load_contract(ROOT / 'sources/nasa_http.yaml')
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy(mode='real'))
    result = prepare_request_run(backend, source, contract, 'fixture-001', scratch=tmp_path / 'scratch')
    assert (result['source_records'], result['bronze_rows'], result['quarantine_rows'], result['silver_rows']) == (101, 100, 1, 100)
    stage = Path(result['staging_dir'])
    assert pq.read_table(stage / 'bronze/records.parquet').num_rows == 100
    assert pq.read_table(stage / 'quarantine/records.parquet').num_rows == 1
    silver_file = next((stage / 'silver').glob('*.parquet'))
    row = pq.read_table(silver_file).to_pylist()[0]
    assert row['event_date'].isoformat() == '1995-08-01'
    assert row['actor_id'] != 'synthetic.invalid' and len(row['actor_id']) == 64
    assert row['amount'] is None and row['quantity'] is None
    assert backend.manifest('generalization_run', 'source_id=nasa_http') is None


class HeldLock:
    """외부 PG 잠금만 대역화하며 기존 파일 게시 함수는 실제로 실행한다."""
    held = True
    key = lock_key('generalization_run', 'source_id=nasa_http')

    def assert_held(self):
        pass


def test_failed_dbt_and_pointer_replace_preserve_previous(tmp_path):
    """dbt 실패와 포인터 교체 직전 I/O 실패가 실제 직전 포인터를 보호한다."""
    from generalization.request_pipeline import publish_request_run
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy(mode='real'))
    partition = 'source_id=nasa_http'
    first = backend.staging_dir('generalization_run', partition, 'previous', exclusive=True)
    (first / 'proof.json').write_text('{"previous": true}')
    before = backend.publish('generalization_run', partition, 'previous', lock=HeldLock())
    for run in ['dbt-failed', 'replace-failed']:
        stage = backend.staging_dir('generalization_run', partition, run, exclusive=True)
        (stage / 'proof.json').write_text('{"candidate": true}')
    rejected = {'status': 'fail', 'unique_id': 'test.generalization_request.fixture_grain'}
    with pytest.raises(ValueError, match='dbt'):
        publish_request_run(backend, 'nasa_http', 'dbt-failed', test_nodes=[rejected], expected_test_ids={rejected['unique_id']}, lock=HeldLock())
    assert backend.manifest('generalization_run', partition) == before
    passed = dict(rejected, status='pass')
    def fail_replace():
        raise OSError('synthetic pointer replacement failure')
    with pytest.raises(OSError):
        publish_request_run(backend, 'nasa_http', 'replace-failed', test_nodes=[passed], expected_test_ids={passed['unique_id']}, lock=HeldLock(), _hooks={'before_pointer_replace': fail_replace})
    assert backend.manifest('generalization_run', partition) == before
    with backend.reading('fixture-read', 'generalization_run', partition) as (manifest, files):
        assert manifest == before and json.loads(files[0].read_text()) == {'previous': True}

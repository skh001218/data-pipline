"""G2 부모 연결의 정확 Decimal/결측 고객 보존 접점만 확인한다."""
import importlib.util
from pathlib import Path
import sys
from decimal import Decimal

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'src')]


def test_xlsx_pipeline_preserves_decimal_and_missing_customer(tmp_path):
    """실제 소형 XLSX 리더와 typed Arrow 출력을 이어 정밀도 손실을 잡는다."""
    from generalization.transaction_pipeline import prepare_transaction_run
    from generalization.contracts import load_contract
    from lake_io import LocalBackend, DatasetPolicy
    import pyarrow.parquet as pq
    spec = importlib.util.spec_from_file_location('g2_owned_fixture', ROOT / 'tests/test_generalization_xlsx.py')
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    source = helper.fixture(tmp_path / 'fixture.xlsx')
    # 가짜 workbook의 빈 물리 행만 제거해 정본 1% 품질 게이트를 그대로 시험한다.
    helper.rewrite(source, lambda members: members.update({name: content.replace(b'<row r="3"/>', b'') for name, content in members.items()}))
    contract = load_contract(ROOT / 'sources/online_retail_ii.yaml')
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy(mode='real'))
    result = prepare_transaction_run(backend, source, contract, 'g2-fixture-001')
    assert result['source_records'] == result['bronze_rows'] == result['silver_rows'] == 2
    assert result['quarantine_rows'] == 0
    assert result['missing_customer_rows'] == 1
    assert Decimal(result['signed_amount_sum']) == Decimal('-5.0999999999999996')
    stage = Path(result['staging_dir'])
    rows = [row for entry in result['silver_files'] for row in pq.read_table(stage / entry['path']).to_pylist()]
    assert sum((row['amount'] for row in rows), Decimal(0)) == Decimal('-5.0999999999999996')
    cancel = next(row for row in rows if row['action'] == 'cancel')
    assert cancel['actor_id'] is None and cancel['quantity'] == Decimal('-2')
    assert cancel['amount'] == Decimal('-5.0999999999999996')
    assert backend.manifest('generalization_run', 'source_id=online_retail_ii') is None

"""자연키 선택의 결정성·누락거부·시트 간 중복 안전을 합성 XLSX로 확인한다."""
from copy import deepcopy
from hashlib import sha256
import json
import pytest
from generalization.contracts import ContractError, validate_contract
from generalization.xlsx_reader import iter_transaction_records
from test_generalization_xlsx import fixture, contract, rewrite


def keyed():
    c = deepcopy(contract())
    c['identity'] = {'event_id': 'natural_key', 'natural_key': ['Invoice', 'StockCode']}
    return c


def workbook(path, duplicate=False):
    p = fixture(path, rows=[('KEY-A','1','2',''), ('KEY-A' if duplicate else 'KEY-B','2','3','')])
    rewrite(p, lambda m: m.update({k:v.replace(b'<row r="3"/>', b'') for k,v in m.items() if k.startswith('xl/worksheets/')}))
    return p


def test_natural_key_determinism_missing_and_duplicate_refusal(tmp_path):
    c = keyed(); validate_contract(c)
    a = workbook(tmp_path/'a.xlsx'); b = workbook(tmp_path/'b.xlsx')
    # 원본 ZIP bytes가 달라도 원본 키는 동일하다. 파일 SHA/행번호를 자연키에 섞지 않는다.
    rewrite(b,lambda m:m.update({'docProps/synthetic.xml':b'<synthetic/>'}))
    assert sha256(a.read_bytes()).digest() != sha256(b.read_bytes()).digest()
    x=list(iter_transaction_records(a,c)); y=list(iter_transaction_records(b,c))
    keys=[('KEY-A','  FAKE-SKU '),('KEY-B','  FAKE-SKU ')]
    expected=[sha256(b'natural_key:v1:'+json.dumps(['online_retail_ii', [['Invoice',inv],['StockCode',sku]]],ensure_ascii=False,separators=(',',':')).encode()).hexdigest() for inv,sku in keys]
    assert [r['event_id'] for r in x]==[r['event_id'] for r in y]==expected
    assert len(set(expected))==2 and all(r['accepted'] for r in x)
    with pytest.raises(ContractError,match=r'identity\.natural_key'):
        list(iter_transaction_records(workbook(tmp_path/'duplicate.xlsx',True),c))
    p=workbook(tmp_path/'missing.xlsx')
    rewrite(p,lambda m:m.update({k:v.replace(b'KEY-B',b'') for k,v in m.items() if k.startswith('xl/worksheets/')}))
    with pytest.raises(ContractError,match=r'identity\.natural_key'):
        list(iter_transaction_records(p,c))
    bad=keyed();bad['identity']['natural_key']=[]
    with pytest.raises(ContractError,match=r'identity\.natural_key'):validate_contract(bad)


def test_natural_key_pipeline_refuses_duplicate_before_publication(tmp_path, monkeypatch):
    # 실제 prepare/Arrow 출력까지 연결해 중간행을 읽어도 중복 입력을 게시하지 않음을 확인한다.
    from generalization.transaction_pipeline import prepare_transaction_run
    from ingest.identity import source_event_id
    from lake_io.local import LocalBackend
    from lake_io.policy import DatasetPolicy
    import generalization.xlsx_reader as module
    original = module.TemporaryDirectory
    directories = []
    def temporary(*args, **kwargs):
        d=original(*args, **kwargs); directories.append(d.name); return d
    monkeypatch.setattr(module, 'TemporaryDirectory', temporary)
    path=workbook(tmp_path/'repeated-key.xlsx', True)
    # 고유 행키가 없는 소스의 file_record는 같은 송장/품목 반복행을 둘 다 보존한다.
    rows=list(iter_transaction_records(path, contract()))
    digest=sha256(path.read_bytes()).hexdigest()
    assert [r['event_id'] for r in rows]==[source_event_id(digest,1),source_event_id(digest,2)]
    backend=LocalBackend(tmp_path/'lake',policy=DatasetPolicy(mode='real'))
    with pytest.raises(ContractError,match=r'identity\.natural_key'):
        prepare_transaction_run(backend,path,keyed(),'natural-duplicate-fixture')
    assert backend.manifest('generalization_run','source_id=online_retail_ii') is None
    from pathlib import Path
    assert directories and all(not Path(p).exists() for p in directories)

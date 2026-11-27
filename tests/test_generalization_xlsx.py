"""실제 자료 없이 가짜 ZIP/XML만으로 거래 리더 경계를 검사한다."""
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import sys
from zipfile import ZipFile
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'src'))
from generalization.contracts import ContractError, load_contract, validate_contract
from generalization.xlsx_reader import iter_transaction_records, source_sha256
from ingest.identity import source_event_id

HEADERS = ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Price', 'Customer ID', 'Country']
NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'


def fixture(path, rows=None, epoch=False):
    # 고정 시각은 겨울 정오이며 모든 식별자는 합성값이다.
    rows = rows or [('cFAKE', '-2', '2.5499999999999998', ''), ('FAKE', '0', '-1', 'FAKE-CUSTOMER')]
    with ZipFile(path, 'w') as z:
        z.writestr('xl/workbook.xml', f'<workbook xmlns="{NS}" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><workbookPr date1904="{int(epoch)}"/><sheets><sheet name="Year 2009-2010" r:id="r1"/><sheet name="Year 2010-2011" r:id="r2"/></sheets></workbook>')
        z.writestr('xl/_rels/workbook.xml.rels', '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'+''.join(f'<Relationship Id="r{i}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{i}.xml"/>' for i in (1, 2))+'</Relationships>')
        for i in (1, 2):
            header = '<row r="1">'+''.join(f'<c r="{chr(65+j)}1" t="inlineStr"><is><t>{h}</t></is></c>' for j,h in enumerate(HEADERS))+'</row>'
            inv, qty, price, customer = rows[i-1]
            values = [inv, '  FAKE-SKU ', ' fake description ', qty, '2.5' if epoch else '40179.5', price, customer, ' Fake country ']
            cells = ''.join(f'<c r="{chr(65+j)}2"'+('><v>'+v+'</v></c>' if j in (3,4,5) else ' t="inlineStr"><is><t xml:space="preserve">'+v+'</t></is></c>') for j,v in enumerate(values))
            z.writestr(f'xl/worksheets/sheet{i}.xml', f'<worksheet xmlns="{NS}"><sheetData>{header}<row r="2">{cells}</row><row r="3"/></sheetData></worksheet>')
    return path


def contract():
    return load_contract(Path(__file__).resolve().parents[1] / 'sources/online_retail_ii.yaml')


def test_all_rows_exact_values_and_ids(tmp_path):
    path = fixture(tmp_path / 'fake.xlsx')
    records = list(iter_transaction_records(path, contract()))
    assert [r['accepted'] for r in records] == [True, False, True, False]
    assert [r['record_no'] for r in records] == [1,2,3,4]
    assert records == list(iter_transaction_records(path, contract()))
    digest = sha256(path.read_bytes()).hexdigest()
    assert source_sha256(path) == digest
    assert [r['event_id'] for r in records] == [source_event_id(digest,n) for n in range(1,5)]
    a, b = records[0]['common'], records[2]['common']
    assert len(a) == 13 and a['amount'] == Decimal('-5.0999999999999996')
    assert a['quantity'] == Decimal('-2') and a['action'] == 'cancel'
    assert a['actor_id'] is None and 'customer_missing' in a['quality_flags']
    assert b['actor_id'] == sha256(b'FAKE-CUSTOMER').hexdigest()
    assert b['amount'] == 0 and {'quantity_nonpositive','price_nonpositive'} <= set(b['quality_flags'])
    assert a['object_id'] == '  FAKE-SKU '
    assert a['attributes']['invoice'] == 'cFAKE' and a['attributes']['Price'] == '2.5499999999999998'
    assert records[0]['bronze']['raw_record']['Description'] == ' fake description '
    assert records[1]['reason'] == 'missing_required'
    assert a['event_ts_utc'].isoformat() == '2010-01-01T12:00:00+00:00'


def test_epoch_and_bad_numbers(tmp_path):
    r = list(iter_transaction_records(fixture(tmp_path/'epoch.xlsx', epoch=True),contract()))
    assert r[0]['common']['event_ts_utc'].isoformat() == '1904-01-03T12:00:00+00:00'
    r = list(iter_transaction_records(fixture(tmp_path/'bad.xlsx', rows=[('X','NaN','1',''),('X','1','Infinity','')]),contract()))
    assert [x['reason'] for x in r if x['bronze']['xlsx_row']==2] == ['invalid_numeric','invalid_numeric']


def test_bad_zip_and_contract(tmp_path):
    p = tmp_path/'bad.xlsx'; p.write_bytes(b'fake non zip')
    with pytest.raises(ContractError, match='input'):
        list(iter_transaction_records(p,contract()))
    for mutate, path in [(lambda c:c['input']['format'].update(unknown=True),'input.format.unknown'),(lambda c:c['marts'].append('session_summary'),'marts'),(lambda c:c['fields'].pop('actor_id'),'fields.actor_id'),(lambda c:c['slack'].update(llm_dimension_allowlist=['actor_id']),'slack')]:
        c = deepcopy(contract()); mutate(c)
        if path == 'slack': c['fields']['actor_id']['pii']='keep'
        with pytest.raises(ContractError, match=path): validate_contract(c)


def rewrite(path, change):
    # 합성 fixture ZIP만 재작성한다.
    with ZipFile(path) as z: members={name:z.read(name) for name in z.namelist()}
    change(members)
    with ZipFile(path,'w') as z:
        for name,data in members.items(): z.writestr(name,data)
    return path


@pytest.mark.parametrize('problem',['formula','external','missing_sheet','duplicate_header','broken_xml','crc'])
def test_structural_failure_before_any_yield(tmp_path,problem):
    p=fixture(tmp_path/'structural.xlsx')
    def change(m):
        key='xl/worksheets/sheet2.xml'
        if problem=='formula': m[key]=m[key].replace(b'<v>-1</v>',b'<f>1+1</f><v>-1</v>')
        if problem=='external': m['xl/_rels/workbook.xml.rels']=m['xl/_rels/workbook.xml.rels'].replace(b' Id="r2"',b' TargetMode="External" Id="r2"')
        if problem=='missing_sheet': m['xl/workbook.xml']=m['xl/workbook.xml'].replace(b'Year 2010-2011',b'Other')
        if problem=='duplicate_header': m['xl/worksheets/sheet1.xml']=m['xl/worksheets/sheet1.xml'].replace(b'<t>Country</t>',b'<t>Price</t>')
        if problem=='broken_xml': m[key]=m[key][:-5]
    rewrite(p,change)
    if problem=='crc':
        blob=p.read_bytes(); marker=b' fake description '; at=blob.index(marker); p.write_bytes(blob[:at]+b'X'+blob[at+1:])
    with pytest.raises(ContractError,match='input.xlsx'): next(iter_transaction_records(p,contract()))


@pytest.mark.parametrize('naive', ['2010-03-28T01:30:00','2010-10-31T01:30:00'])
def test_dst_no_fold_guess(tmp_path,naive):
    from datetime import datetime
    delta=datetime.fromisoformat(naive)-datetime(1899,12,30)
    with __import__('decimal').localcontext() as ctx:
        ctx.prec=60
        serial=str(Decimal(delta.days)+Decimal(delta.seconds)/Decimal(86400))
    p=fixture(tmp_path/'dst.xlsx')
    rewrite(p,lambda m:m.update({k:v.replace(b'40179.5',serial.encode()) for k,v in m.items()}))
    rows=list(iter_transaction_records(p,contract()))
    assert all(r['reason']=='unparsable_time' for r in rows if r['bronze']['xlsx_row']==2)


def test_shared_strings_and_leap_day(tmp_path):
    p=fixture(tmp_path/'strings.xlsx')
    def change(m):
        m['xl/sharedStrings.xml']=f'<sst xmlns="{NS}"><si><r><t xml:space="preserve">  FAKE</t></r><r><t>-SKU </t></r></si></sst>'.encode()
        for k in list(m):
            if k.startswith('xl/worksheets/'):
                m[k]=m[k].replace(b'<c r="B2" t="inlineStr"><is><t xml:space="preserve">  FAKE-SKU </t></is></c>',b'<c r="B2" t="s"><v>0</v></c>')
    rewrite(p,change)
    assert list(iter_transaction_records(p,contract()))[0]['common']['object_id']=='  FAKE-SKU '
    rewrite(p,lambda m:m.update({k:v.replace(b'40179.5',b'60.5') for k,v in m.items()}))
    assert list(iter_transaction_records(p,contract()))[0]['reason']=='unparsable_time'


def test_sst_eviction_single_pass_and_cleanup(tmp_path,monkeypatch):
    import generalization.xlsx_reader as reader
    p=fixture(tmp_path/'sst-index.xlsx')
    values=[f'  FAKE-{i:03d}  ' for i in range(300)]
    def change(m):
        m['xl/sharedStrings.xml']=(f'<sst xmlns="{NS}">'+''.join(f'<si><t xml:space="preserve">{v}</t></si>' for v in values)+'</sst>').encode()
    rewrite(p,change)
    calls=[]; instances=[]
    original_elements=reader._elements
    original_init=reader._SharedStrings.__init__
    def counted(z,name,tag):
        if name=='xl/sharedStrings.xml': calls.append(name)
        yield from original_elements(z,name,tag)
    def capture(self,z):
        original_init(self,z)
        instances.append((self,Path(self.directory.name)))
    monkeypatch.setattr(reader,'_elements',counted)
    monkeypatch.setattr(reader._SharedStrings,'__init__',capture)
    with ZipFile(p) as z:
        resolver=reader._SharedStrings(z)
        try:
            assert [resolver(i) for i in range(300)]==values
            assert 0 not in resolver.cache and resolver(0)==values[0]
            assert calls==['xl/sharedStrings.xml']
        finally: resolver.close()
    assert instances[-1][0].connection is None and not instances[-1][1].exists()
    # 정상 EOF·조기 close·행 처리 실패 각각 임시 인덱스를 제거한다.
    list(iter_transaction_records(p,contract()))
    iterator=iter_transaction_records(p,contract()); next(iterator); iterator.close()
    broken=deepcopy(contract()); broken['input']['format']['sheets']=['Missing']
    with pytest.raises(ContractError): list(iter_transaction_records(p,broken))
    def bad_row(m): m['xl/worksheets/sheet1.xml']=m['xl/worksheets/sheet1.xml'].replace(b'r="A2"',b'r="A9"')
    rewrite(p,bad_row)
    with pytest.raises(ContractError): list(iter_transaction_records(p,contract()))
    assert all(obj.connection is None and not directory.exists() for obj,directory in instances)

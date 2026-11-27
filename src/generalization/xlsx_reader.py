"""stdlib ZIP/XML로 원문 숫자와 물리 행을 보존하는 거래 리더."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, DecimalException, InvalidOperation, localcontext
from collections import OrderedDict
import sqlite3
from tempfile import TemporaryDirectory
from hashlib import sha256
from pathlib import Path
import posixpath
import re
from xml.etree import ElementTree as ET
from zipfile import ZipFile, BadZipFile
from zoneinfo import ZoneInfo

from ingest.identity import source_event_id, natural_event_id
from .contracts import ContractError
from .transaction_contract import HEADERS, validate_transaction_contract

NS = '{http://schemas.openxmlformats.org/spreadsheetml/2006/main}'
REL = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id'
NUMBER = re.compile(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[Ee][+-]?[0-9]+)?\Z')


def _error(message):
    # 예외에 원본 셀 값이나 고객 번호를 넣지 않는다.
    raise ContractError('input.xlsx: ' + message)


def source_sha256(path):
    """압축 XLSX 전체 바이트를 스트리밍 SHA256으로 식별한다."""
    digest = sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''): digest.update(block)
    return digest.hexdigest()


def _elements(z, name, tag):
    """완료된 반복 요소를 부모에서 제거하여 행 트리를 누적하지 않는다."""
    with z.open(name) as stream:
        stack = []
        for event, element in ET.iterparse(stream, events=('start','end')):
            if event == 'start':
                stack.append(element)
            else:
                if element.tag == tag:
                    yield element
                    if len(stack)>1: stack[-2].remove(element)
                    element.clear()
                stack.pop()


def _preflight(z):
    # CRC와 XML EOF를 먼저 확인하여 뒷부분 손상으로 일부 행만 성공하지 않게 한다.
    names = z.namelist()
    if len(names)!=len(set(names)): _error('중복 ZIP 항목')
    if any(n.startswith('/') or '..' in n.split('/') for n in names): _error('안전하지 않은 ZIP 경로')
    if z.testzip() is not None: _error('CRC 오류')
    for name in names:
        if not name.endswith(('.xml','.rels')): continue
        with z.open(name) as stream:
            stack=[]
            for event, el in ET.iterparse(stream,events=('start','end')):
                if event=='start':
                    stack.append(el)
                    if el.tag.rsplit('}',1)[-1]=='Relationship' and el.get('TargetMode','').lower()=='external': _error('외부 relationship 금지')
                    if el.tag == NS+'f': _error('수식 셀 금지')
                else:
                    if len(stack)>1: stack[-2].remove(el)
                    el.clear(); stack.pop()


def _metadata(z, sheets):
    book = ET.fromstring(z.read('xl/workbook.xml'))
    prop = book.find(NS+'workbookPr')
    epoch = prop is not None and prop.get('date1904','0') in ('1','true')
    relations={}
    for el in ET.fromstring(z.read('xl/_rels/workbook.xml.rels')):
        rid=el.get('Id')
        if rid in relations: _error('중복 relationship')
        target=el.get('Target','')
        if ':' in target or '\\' in target: _error('잘못된 relationship 경로')
        resolved=posixpath.normpath(target.lstrip('/') if target.startswith('/') else 'xl/'+target)
        if not resolved.startswith('xl/') or resolved not in z.namelist(): _error('누락되거나 잘못된 relationship')
        relations[rid]=(resolved,el.get('Type','').rsplit('/',1)[-1])
    entries={}
    for el in book.findall(NS+'sheets/'+NS+'sheet'):
        name=el.get('name')
        if name in entries: _error('중복 시트명')
        relation=relations.get(el.get(REL))
        if relation is None or relation[1]!='worksheet': _error('시트 relationship 오류')
        entries[name]=relation[0]
    if any(name not in entries for name in sheets): _error('기대 시트 누락')
    return epoch,[entries[name] for name in sheets]


class _SharedStrings:
    """SST를 한 번 읽고 TMPDIR 임시 인덱스로 원문을 조회한다."""

    def __init__(self, z):
        self.cache = OrderedDict()
        self.directory = None
        self.connection = None
        if 'xl/sharedStrings.xml' not in z.namelist():
            return
        try:
            # tempfile의 TMPDIR 선택을 따르며 실제 데이터베이스는 열지 않는다.
            self.directory = TemporaryDirectory(prefix='g2-retail-sst-')
            self.connection = sqlite3.connect(str(Path(self.directory.name) / 'strings.sqlite3'))
            self.connection.execute('PRAGMA cache_size = -1024')
            self.connection.execute('PRAGMA journal_mode = OFF')
            self.connection.execute('CREATE TABLE strings (id INTEGER PRIMARY KEY, value TEXT NOT NULL)')
            stream = _elements(z, 'xl/sharedStrings.xml', NS+'si')
            try:
                for index, el in enumerate(stream):
                    value = ''.join(t.text or '' for t in el.iter(NS+'t'))
                    self.connection.execute('INSERT INTO strings VALUES (?, ?)', (index, value))
            finally:
                stream.close()
            self.connection.commit()
        except BaseException:
            self.close()
            raise

    def close(self):
        try:
            if self.connection is not None:
                self.connection.close()
                self.connection = None
        finally:
            if self.directory is not None:
                self.directory.cleanup()
                self.directory = None
            self.cache.clear()

    def __call__(self, index):
        if index in self.cache:
            self.cache.move_to_end(index)
            return self.cache[index]
        if index < 0 or self.connection is None:
            _error('sharedStrings 참조 오류')
        row = self.connection.execute('SELECT value FROM strings WHERE id = ?', (index,)).fetchone()
        if row is None:
            _error('sharedStrings 인덱스 오류')
        self.cache[index] = row[0]
        if len(self.cache) > 256:
            self.cache.popitem(last=False)
        return row[0]


def _cells(row, resolve):
    values={}
    rownum=row.get('r')
    if rownum is None or not rownum.isdigit() or int(rownum)<1: _error('물리 행 번호 오류')
    for cell in row.findall(NS+'c'):
        ref=cell.get('r','')
        match=re.fullmatch(r'([A-Z]+)([1-9][0-9]*)',ref)
        if match is None or int(match[2])!=int(rownum): _error('셀 주소 오류')
        col=match[1]
        if col in values: _error('중복 셀')
        kind=cell.get('t','n')
        v=cell.find(NS+'v')
        value='' if v is None else (v.text or '')
        if kind=='s':
            if not re.fullmatch('[0-9]+',value): _error('sharedStrings 인덱스 오류')
            value=resolve(int(value))
        elif kind=='inlineStr': value=''.join(t.text or '' for t in cell.iter(NS+'t'))
        elif kind not in ('n','str','b','e','d'): _error('지원하지 않는 셀 타입')
        values[col]=(value,kind)
    return int(rownum),values


def _decimal(raw):
    if not NUMBER.fullmatch(raw): raise ValueError('invalid_numeric')
    try: value=Decimal(raw)
    except InvalidOperation: raise ValueError('invalid_numeric') from None
    if not value.is_finite(): raise ValueError('invalid_numeric')
    return value


def _timestamp(raw,epoch,tz):
    try:
        serial=_decimal(raw)
        if not epoch and 60<=serial<61: raise ValueError('unparsable_time')
        with localcontext() as ctx:
            ctx.prec=max(50,len(serial.as_tuple().digits)+30)
            base=datetime(1904,1,1) if epoch else datetime(1899,12,31)
            adjusted=serial if epoch or serial<60 else serial-1
            naive=base+timedelta(microseconds=int((adjusted*Decimal(86400000000)).to_integral_value()))
        # 왕복 결과가 유일한 UTC일 때만 허용하며 fold를 추측하지 않는다.
        candidates=set()
        for fold in (0,1):
            utc=naive.replace(tzinfo=tz,fold=fold).astimezone(timezone.utc)
            if utc.astimezone(tz).replace(tzinfo=None)==naive: candidates.add(utc)
        if len(candidates)!=1: raise ValueError('unparsable_time')
        return candidates.pop()
    except (ValueError,OverflowError,DecimalException): raise ValueError('unparsable_time') from None


def _common(raw, kinds, contract, epoch, event_id):
    f=contract['fields']
    if any(not raw[f[key]['from']].strip() for key in ('event_time','object_id')): raise ValueError('missing_required')
    # 시각·수량·단가는 숫자 XML 셀만 허용한다. 문자열 숫자로 우회하지 않는다.
    for key in ('event_time','quantity','unit_price','amount'):
        if key in f and kinds[f[key]['from']]!='n': raise ValueError('unparsable_time' if key=='event_time' else 'invalid_numeric')
    ts=_timestamp(raw[f['event_time']['from']],epoch,ZoneInfo(contract['input']['timezone']))
    qty=_decimal(raw[f['quantity']['from']]) if 'quantity' in f else None
    price=_decimal(raw[f['unit_price']['from']]) if 'unit_price' in f else None
    if 'amount' in f: amount=_decimal(raw[f['amount']['from']])
    else:
        try:
            with localcontext() as ctx:
                ctx.prec=max(50,len(qty.as_tuple().digits)+len(price.as_tuple().digits)+2)
                amount=qty*price
        except DecimalException:
            raise ValueError('invalid_numeric') from None
    customer=raw[f['actor_id']['from']]
    flags=[]
    if customer=='': flags.append('customer_missing')
    if qty is not None and qty<=0: flags.append('quantity_nonpositive')
    if price is not None and price<=0: flags.append('price_nonpositive')
    actor=None if customer=='' or f['actor_id']['pii']=='drop' else (sha256(customer.encode('utf-8')).hexdigest() if f['actor_id']['pii']=='hash' else customer)
    return dict(source_id=contract['source_id'],event_id=event_id,event_ts_utc=ts,event_date=ts.date(),actor_id=actor,session_key=None,action='cancel' if raw['Invoice'].lower().startswith('c') else 'sale',object_id=raw[f['object_id']['from']],amount=amount,quantity=qty,attributes={('invoice' if col=='Invoice' else col):raw[col] for col in f['attributes']},quality_flags=flags,data_origin='real')


def iter_transaction_records(path, contract):
    """각 물리 행을 한 번 분류한다. 예외 발생 시 소비자는 실행 전체를 폐기해야 한다.

    rejected는 bronze 원문 참조 하나와 reason 하나만 갖고 common은 None이다.
    원본 파일은 읽기 전용이며 성공 EOF 이전에 게시해서는 안 된다.
    """
    checked=validate_transaction_contract(contract)
    resolve=None
    identity_directory=identity_connection=None
    key_columns=checked['identity'].get('natural_key', [])
    try:
        digest=source_sha256(path)
        if key_columns:
            # 전체 입력·시트 간 자연키 중복은 디스크 인덱스로 거부한다. RAM 집합은 쌓지 않는다.
            identity_directory=TemporaryDirectory(prefix='g2-natural-key-')
            identity_connection=sqlite3.connect(str(Path(identity_directory.name)/'keys.sqlite3'))
            identity_connection.execute('PRAGMA cache_size = -1024')
            identity_connection.execute('PRAGMA journal_mode = OFF')
            identity_connection.execute('CREATE TABLE seen (event_id TEXT PRIMARY KEY)')
        with ZipFile(path) as z:
            _preflight(z)
            epoch,paths=_metadata(z,checked['input']['format']['sheets'])
            resolve=_SharedStrings(z)
            record_no=0
            for sheet_name,sheet_path in zip(checked['input']['format']['sheets'],paths):
                header=None
                for row in _elements(z,sheet_path,NS+'row'):
                    if row.get('r') != str(checked['input']['format']['header_row']): continue
                    _,cells=_cells(row,resolve)
                    header={col:v[0] for col,v in cells.items()}
                    expected=set(HEADERS)|{v['from'] for v in checked['fields'].values() if isinstance(v,dict)}
                    if len(set(header.values()))!=len(header): _error('중복 헤더')
                    if not set(key_columns) <= set(header.values()):
                        raise ContractError('identity.natural_key: 선언한 원본 키 헤더 누락')
                    if not expected <= set(header.values()): _error('필수 헤더 누락')
                    break
                if header is None: _error('헤더 행 누락')
                previous=0
                for row in _elements(z,sheet_path,NS+'row'):
                    rownum,cells=_cells(row,resolve)
                    if rownum<=previous: _error('물리 행 순서 오류')
                    previous=rownum
                    if rownum==checked['input']['format']['header_row']: continue
                    if any(col not in header for col in cells): _error('헤더 없는 열')
                    raw={name:cells.get(col,('','n'))[0] for col,name in header.items()}
                    kinds={name:cells.get(col,('','n'))[1] for col,name in header.items()}
                    record_no+=1
                    if key_columns:
                        if any(not raw[key].strip() for key in key_columns):
                            raise ContractError('identity.natural_key: 원본 키 값 누락')
                        event_id=natural_event_id(checked['source_id'], [(key,raw[key]) for key in key_columns])
                        try:
                            identity_connection.execute('INSERT INTO seen VALUES (?)', (event_id,))
                        except sqlite3.IntegrityError:
                            # 동일 내용이어도 중복을 숨겨 합산하지 않는다. 전체 run은 게시 전에 실패한다.
                            raise ContractError('identity.natural_key: 원본 키 중복; 전체 실행 거부') from None
                    else:
                        event_id=source_event_id(digest,record_no)
                    bronze={**raw,'raw_record':dict(raw),'sheet_name':sheet_name,'xlsx_row':rownum}
                    try:
                        common=_common(raw,kinds,checked,epoch,event_id)
                        reason=None
                    except ValueError as exc:
                        reason=str(exc); common=None
                    yield dict(accepted=common is not None,record_no=record_no,event_id=event_id,bronze=bronze,common=common,reason=reason)
            # 읽는 도중 원본 교체가 있었다면 전체 결과를 실패 처리한다.
            if source_sha256(path)!=digest: _error('읽는 동안 원본 변경')
    except ContractError:
        raise
    except (OSError,BadZipFile,ET.ParseError,KeyError,RuntimeError,EOFError,NotImplementedError,sqlite3.Error):
        _error('ZIP/XML 읽기 실패; 실행 전체 폐기 필요')
    finally:
        try:
            if resolve is not None: resolve.close()
        finally:
            try:
                if identity_connection is not None: identity_connection.close()
            finally:
                if identity_directory is not None: identity_directory.cleanup()

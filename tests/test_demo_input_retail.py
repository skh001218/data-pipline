"""실제 계약과 인라인 문자열 합성 XLSX로만 매핑을 검사한다."""
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from xml.sax.saxutils import escape
from zipfile import ZipFile

import pytest

from generalization.contracts import ContractError, load_contract
from generalization.demo_input_retail import map_retail

ROOT = Path(__file__).resolve().parents[1]
NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
HEADERS = ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate',
           'Price', 'Customer ID', 'Country']


def contract():
    return load_contract(ROOT / 'sources/online_retail_ii.yaml')


def workbook(path, sheets):
    # SST와 자연키 인덱스가 필요 없는 합성 파일이며 물리 행번호는 시트마다 재시작한다.
    names = ['Year 2009-2010', 'Year 2010-2011']
    with ZipFile(path, 'w') as archive:
        archive.writestr('xl/workbook.xml', f'<workbook xmlns="{NS}" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets>' + ''.join(f'<sheet name="{name}" r:id="r{i}"/>'
                for i, name in enumerate(names, 1)) + '</sheets></workbook>')
        archive.writestr('xl/_rels/workbook.xml.rels',
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            + ''.join(f'<Relationship Id="r{i}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{i}.xml"/>'
                      for i in (1, 2)) + '</Relationships>')
        for sheet_no, rows in enumerate(sheets, 1):
            xml_rows = []
            for row_no, values in enumerate([HEADERS, *rows], 1):
                cells = []
                for col, value in enumerate(values):
                    address = f'{chr(65 + col)}{row_no}'
                    value = escape(value)
                    if row_no > 1 and col in (3, 4, 5):
                        cells.append(f'<c r="{address}"><v>{value}</v></c>')
                    else:
                        cells.append(f'<c r="{address}" t="inlineStr"><is><t xml:space="preserve">{value}</t></is></c>')
                xml_rows.append(f'<row r="{row_no}">' + ''.join(cells) + '</row>')
            archive.writestr(f'xl/worksheets/sheet{sheet_no}.xml',
                f'<worksheet xmlns="{NS}"><sheetData>' + ''.join(xml_rows) + '</sheetData></worksheet>')
    return path


def row(invoice=' 001 ', quantity='2', price='2.5499999999999998',
        customer='FAKE-CUSTOMER', timestamp='40179.5', product=' SKU '):
    return [invoice, product, ' mutable description ', quantity, timestamp,
            price, customer, ' synthetic country ']


def test_literal_rows_preserve_keys_types_and_cross_sheet_lines(tmp_path):
    path = workbook(tmp_path / 'synthetic.xlsx', [
        [row(), row(quantity='0', price='0')],
        [row(invoice='C002', quantity='-1', price='-3.00', customer='')]])
    # 기대 행은 reader나 mapper를 실행하지 않고 원본 세 행에서 직접 구성한다.
    # 파일 바이트 의존 식별자만 공개된 SHA256(file_digest:record_no) 규약으로 계산한다.
    digest = sha256(path.read_bytes()).hexdigest()
    event_ids = [sha256(f'{digest}:{n}'.encode()).hexdigest() for n in (1, 2, 3)]
    customer = '1411919e208968000af758c4a29327d94f51174ac5964b206c4e60a05763e4fc'
    created = datetime(2010, 1, 1, 12, tzinfo=timezone.utc)
    expected = {
        'orders': [
            {'order_id': ' 001 ', 'customer_id': customer, 'created_at': created},
            {'order_id': 'C002', 'customer_id': None, 'created_at': created}],
        'order_items': [
            {'order_id': ' 001 ', 'line_no': 1, 'event_id': event_ids[0],
             'product_id': ' SKU ', 'created_at': created,
             'quantity': Decimal('2'), 'unit_price': Decimal('2.5499999999999998')},
            {'order_id': ' 001 ', 'line_no': 2, 'event_id': event_ids[1],
             'product_id': ' SKU ', 'created_at': created,
             'quantity': Decimal('0'), 'unit_price': Decimal('0')},
            {'order_id': 'C002', 'line_no': 3, 'event_id': event_ids[2],
             'product_id': ' SKU ', 'created_at': created,
             'quantity': Decimal('-1'), 'unit_price': Decimal('-3.00')}],
        'customers': [{'customer_id': customer}],
        'products': [{'product_id': ' SKU '}],
    }
    result = map_retail(path, contract())
    assert result == expected
    assert result == map_retail(path, contract())
    assert all(type(item['quantity']) is Decimal and type(item['unit_price']) is Decimal
               for item in result['order_items'])
    assert result['order_items'][2]['unit_price'].as_tuple().exponent == -2
    assert all(item['created_at'].tzinfo is timezone.utc for item in result['order_items'])


@pytest.mark.parametrize(('changes', 'code'), [
    ({'quantity': 'NaN'}, 'invalid_numeric'),
    ({'price': 'Infinity'}, 'invalid_numeric'),
    ({'price': ''}, 'invalid_numeric'),
    ({'invoice': ''}, 'missing_invoice'),
    ({'invoice': '   '}, 'missing_invoice'),
    ({'timestamp': 'bad'}, 'unparsable_time'),
    ({'product': ''}, 'missing_required'),
])
def test_invalid_late_record_rejects_entire_mapping(tmp_path, changes, code):
    path = workbook(tmp_path / 'invalid.xlsx', [[row()], [row(**changes)]])
    with pytest.raises(ValueError) as error:
        map_retail(path, contract())
    assert str(error.value) == code


@pytest.mark.parametrize('changes', [{'customer': ''}, {'customer': 'OTHER'},
                                     {'timestamp': '40180.5'}])
def test_conflicting_invoice_observations_rejected(tmp_path, changes):
    path = workbook(tmp_path / 'conflict.xlsx', [[row()], [row(**changes)]])
    with pytest.raises(ValueError, match='^conflicting_order$'):
        map_retail(path, contract())


def test_optional_dimension_attributes_are_not_invented(tmp_path):
    first = row()
    second = row(invoice='002')
    second[2], second[7] = ' changed description ', ' changed country '
    result = map_retail(workbook(tmp_path / 'optional.xlsx', [[first], [second]]), contract())
    assert result['products'] == [{'product_id': ' SKU '}]
    assert len(result['customers']) == 1
    assert set(result['customers'][0]) == {'customer_id'}


def test_empty_workbook(tmp_path):
    assert map_retail(workbook(tmp_path / 'empty.xlsx', [[], []]), contract()) == {
        'orders': [], 'order_items': [], 'customers': [], 'products': []}


@pytest.mark.parametrize('problem', ['zip', 'xml', 'late_cell'])
def test_reader_failures_remain_contract_errors(tmp_path, problem):
    path = workbook(tmp_path / 'broken.xlsx', [[row()], [row()]])
    if problem == 'zip':
        path.write_bytes(b'synthetic invalid zip')
    else:
        with ZipFile(path) as archive:
            members = {name: archive.read(name) for name in archive.namelist()}
        key = 'xl/worksheets/sheet2.xml'
        if problem == 'xml':
            members[key] = members[key][:-5]
        else:
            members[key] = members[key].replace(b'r="A2"', b'r="A9"')
        with ZipFile(path, 'w') as archive:
            for name, value in members.items():
                archive.writestr(name, value)
    with pytest.raises(ContractError, match='input.xlsx'):
        map_retail(path, contract())


def test_requires_file_record_and_source_measure_columns(tmp_path):
    path = workbook(tmp_path / 'contract.xlsx', [[row()], []])
    checked = contract()
    checked['identity'] = {'event_id': 'natural_key', 'natural_key': ['Invoice']}
    with pytest.raises(ValueError, match='^unsupported_identity$'):
        map_retail(path, checked)
    for field in ('quantity', 'unit_price'):
        checked = contract()
        checked['fields'][field] = {'from': 'Price' if field == 'quantity' else 'Quantity'}
        with pytest.raises(ValueError, match='^missing_source_attributes$'):
            map_retail(path, checked)

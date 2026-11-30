"""합성 입력과 직접 적은 기대 행으로 유한 데모 매핑을 검사한다."""
import csv
import gzip
from datetime import date, datetime, timezone
from decimal import Decimal
from io import StringIO
from pathlib import Path

import pytest

from generalization.contracts import load_contract
from generalization.demo_input_events import map_nasa, map_rees46


ROOT = Path(__file__).resolve().parents[1]
HEADER = 'event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n'
ROW = '2019-10-01 00:00:00 UTC,view,00123,004,electronics, Acme ,01.2300,0007,s1\n'
NASA = 'synthetic.invalid - - [01/Jul/1995:23:59:59 -0400] "GET /fixture?q=synthetic HTTP/1.0" 200 123\n'


def nasa_contract():
    return load_contract(ROOT / 'sources/nasa_http.yaml')


def test_rees46_literal_rows_and_exact_types():
    source = StringIO(HEADER + ROW)
    result = map_rees46(source, '0' * 64)
    assert result == {
        'app_events': [{
            'source_id': 'rees46',
            'event_id': '0014ab94578f46aac267ddc24503efc56ad0d5941c006f8ca0ef7e5a63c8f17f',
            'created_at': datetime(2019, 10, 1, tzinfo=timezone.utc),
            'event_type': 'view', 'product_id': '00123', 'category_id': '004',
            'category_code': 'electronics', 'brand': ' Acme ',
            'price': Decimal('1.2300'), 'user_id': '0007', 'user_session': 's1',
            'session_key': '0007|s1', 'quality_flags': [],
        }],
        'products': [{'source_id': 'rees46', 'product_id': '00123'}],
        'categories': [{'source_id': 'rees46', 'category_id': '004'}],
    }
    assert type(result['app_events'][0]['price']) is Decimal
    assert result['app_events'][0]['price'].as_tuple().exponent == -4
    assert result['app_events'][0]['created_at'].tzinfo is timezone.utc
    assert not source.closed


@pytest.mark.parametrize('bad,code', [
    ('short,row\n', 'column_count_mismatch'),
    (ROW.replace('2019-10-01', '2019-02-30'), 'event_time_unparseable'),
    (ROW.replace(',view,', ',secret-action,'), 'event_type_not_allowed'),
    (ROW.replace(',0007,', ', ,'), 'missing_required_value'),
    (ROW.replace('01.2300', 'secret-price'), 'price_unparseable'),
    (ROW.replace('01.2300', 'NaN'), 'price_unparseable'),
    (ROW.replace('01.2300', 'Infinity'), 'price_unparseable'),
])
def test_rees46_bad_after_good_has_only_fixed_error(bad, code):
    with pytest.raises(ValueError) as error:
        map_rees46(StringIO(HEADER + ROW + bad), '0' * 64)
    assert str(error.value) == f'{code}:2'


def test_rees46_observations_never_choose_dimension_relationships():
    # 같은 상품의 상충하는 관측을 어느 하나의 대표 관계로 바꾸지 않는다.
    other = ROW.replace(',004,electronics,', ',005,other,').replace(' Acme ', 'Different')
    result = map_rees46(StringIO(HEADER + ROW + other), '0' * 64)
    assert result['products'] == [{'source_id': 'rees46', 'product_id': '00123'}]
    assert result['categories'] == [
        {'source_id': 'rees46', 'category_id': '004'},
        {'source_id': 'rees46', 'category_id': '005'},
    ]
    assert [r['category_id'] for r in result['app_events']] == ['004', '005']
    assert result['app_events'][1]['event_id'] == 'c89ef60219d2e1dc45a3d39fd6069216106d49275a4f4fbb856c3ab08ff09002'
    # 다음 호출이나 다른 소스와 상품 사전 상태를 공유하지 않는다.
    assert map_rees46(StringIO(HEADER), '0' * 64) == {
        'app_events': [], 'products': [], 'categories': [],
    }


def test_rees46_optional_attributes_stay_missing_without_defaults():
    row = ROW.replace('004,electronics, Acme ,01.2300', ',,,')
    result = map_rees46(StringIO(HEADER + row), '0' * 64)
    event = result['app_events'][0]
    assert (event['category_id'], event['category_code'], event['brand'], event['price']) == (None, None, None, None)
    assert event['quality_flags'] == ['price_missing']
    assert result['categories'] == []


def test_rees46_csv_parse_and_read_failures_propagate():
    with pytest.raises(csv.Error):
        map_rees46(StringIO(HEADER + ROW + '"unclosed'), '0' * 64)
    with pytest.raises(ValueError, match='header'):
        map_rees46(StringIO('bad header\n'), '0' * 64)


def test_rees46_text_stream_eof_failure_propagates(tmp_path):
    # 가짜 reader 대신 실제 gzip 텍스트 스트림의 잘린 EOF를 사용한다.
    path = tmp_path / 'synthetic.csv.gz'
    path.write_bytes(gzip.compress((HEADER + ROW).encode('utf-8'), mtime=0)[:-4])
    with gzip.open(path, 'rt', encoding='utf-8', newline='') as source:
        with pytest.raises(EOFError):
            map_rees46(source, '0' * 64)


def test_rees46_large_decimal_and_nonpositive_flags():
    exact = '123456789012345678901234567890.123456789012345678900'
    event = map_rees46(StringIO(HEADER + ROW.replace('01.2300', exact)), '0' * 64)['app_events'][0]
    assert event['price'].as_tuple() == Decimal(exact).as_tuple()
    event = map_rees46(StringIO(HEADER + ROW.replace('01.2300', '-0.0100')), '0' * 64)['app_events'][0]
    assert event['price'].as_tuple() == Decimal('-0.0100').as_tuple()
    assert event['quality_flags'] == ['price_nonpositive']


def test_nasa_literal_normalized_row(tmp_path):
    path = tmp_path / 'synthetic.log'
    path.write_text(NASA, encoding='latin-1')
    result = map_nasa(path, nasa_contract())
    assert result == {'access_log': [{
        'source_id': 'nasa_http',
        'event_id': '9c4f42068082b6a93dcd95cfb5a797f8d8b48e27ff809986d47a673c15c113f7',
        'event_ts_utc': datetime(1995, 7, 2, 3, 59, 59, tzinfo=timezone.utc),
        'event_date': date(1995, 7, 2),
        'actor_id': '6c164e5b99c8dd9c75897f600357836d88ab1f42ae09a0649201a4c0ee7d77d0',
        'session_key': None, 'action': '200', 'object_id': '/fixture?q=synthetic',
        'amount': None, 'quantity': None,
        'attributes': {'method': 'GET', 'protocol': 'HTTP/1.0', 'bytes': '123'},
        'quality_flags': [],
    }]}
    assert 'synthetic.invalid' not in repr(result)
    assert 'raw_line' not in repr(result)
    assert result['access_log'][0]['event_ts_utc'].tzinfo is timezone.utc


def test_nasa_refuses_unapproved_actor_policy_before_input_read(tmp_path):
    contract = nasa_contract()
    contract['fields']['actor_id']['pii'] = 'keep'
    # NASA 전용 계약 검증기가 원문 호스트 보존을 입력 열기 전에 거부한다.
    with pytest.raises(ValueError, match=r'^fields\.actor_id\.pii:'):
        map_nasa(tmp_path / 'must-not-open.log', contract)


@pytest.mark.parametrize('bad,code', [
    ('private malformed input\n', 'missing_required'),
    (NASA.replace('01/Jul', '32/Jul'), 'unparsable_time'),
    (NASA.replace(' 200 ', ' 999 '), 'disallowed_value'),
])
def test_nasa_bad_after_good_has_only_fixed_error(tmp_path, bad, code):
    path = tmp_path / 'synthetic.log'
    path.write_text(NASA + bad, encoding='latin-1')
    with pytest.raises(ValueError) as error:
        map_nasa(path, nasa_contract())
    assert str(error.value) == f'{code}:2'


@pytest.mark.parametrize('damage', ['truncated', 'crc', 'trailing'])
def test_nasa_gzip_failures_propagate_after_normal_row(tmp_path, damage):
    raw = gzip.compress(NASA.encode('latin-1'), mtime=0)
    if damage == 'truncated':
        raw = raw[:-4]
    elif damage == 'crc':
        raw = raw[:-8] + bytes([raw[-8] ^ 1]) + raw[-7:]
    else:
        raw += b'bad trailer'
    path = tmp_path / 'synthetic.gz'
    path.write_bytes(raw)
    with pytest.raises(OSError, match='전체 실행 실패'):
        map_nasa(path, nasa_contract())


def test_nasa_missing_bytes_and_protocol_preserve_reader_semantics(tmp_path):
    path = tmp_path / 'synthetic.log'
    path.write_text(NASA.replace(' HTTP/1.0', '').replace('200 123', '200 -'), encoding='latin-1')
    row = map_nasa(path, nasa_contract())['access_log'][0]
    assert row['attributes'] == {'method': 'GET', 'protocol': None, 'bytes': '-'}
    assert row['quality_flags'] == ['bytes_missing']


def test_nasa_empty_and_contract_validation(tmp_path):
    path = tmp_path / 'synthetic.log'
    path.write_bytes(b'')
    assert map_nasa(path, nasa_contract()) == {'access_log': []}
    bad = nasa_contract()
    bad['fields']['actor_id']['pii'] = 'keep'
    with pytest.raises(ValueError):
        map_nasa(path, bad)

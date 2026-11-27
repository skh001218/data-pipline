"""실행 환경에 접근하지 않는 XLSX 거래 계약 검증."""
from copy import deepcopy
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from .request_contract import _keys, _fixed, _text, _fail

HEADERS = ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Price', 'Customer ID', 'Country']
QUALITY = {
    'required': ['event_time', 'object_id'],
    'allowed': {'action': '^(sale|cancel)$'},
    'quarantine_on': ['missing_required', 'unparsable_time', 'invalid_numeric'],
    'flag_on': [
        {'name': 'customer_missing', 'when': 'empty_customer'},
        {'name': 'quantity_nonpositive', 'when': 'quantity <= 0'},
        {'name': 'price_nonpositive', 'when': 'unit_price <= 0'},
    ],
    'block_if_quarantine_ratio_over': 0.01,
}


def validate_transaction_contract(mapping):
    """필수 매핑의 존재와 값의 nullable 의미를 구분한다."""
    _keys(mapping, {'contract_version','source_id','log_type','description','license','input','fields','identity','quality','session','execution','marts','slack'}, '$')
    _fixed(mapping['contract_version'], 1, 'contract_version')
    _fixed(mapping['log_type'], 'transaction', 'log_type')
    if type(mapping['source_id']) is not str or not re.fullmatch(r'[a-z][a-z0-9_]{1,30}', mapping['source_id'], re.ASCII):
        _fail('source_id', '소문자 소스 식별자 형식 위반')
    _text(mapping['description'], 'description')
    _keys(mapping['license'], {'name','attribution','usage_note'}, 'license')
    for k,v in mapping['license'].items(): _text(v, f'license.{k}')
    inp = mapping['input']
    _keys(inp, {'files','format','encoding','timezone'}, 'input')
    if type(inp['files']) is not list or not inp['files']: _fail('input.files','파일명 목록 필요')
    for i,name in enumerate(inp['files']):
        if type(name) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*\.xlsx',name): _fail(f'input.files[{i}]','경로 없는 xlsx 파일명 필요')
    fmt = inp['format']
    _keys(fmt, {'type','sheets','header_row'}, 'input.format')
    _fixed(fmt['type'], 'xlsx', 'input.format.type')
    if type(fmt['sheets']) is not list or not fmt['sheets']: _fail('input.format.sheets','시트명 목록 필요')
    for i,name in enumerate(fmt['sheets']): _text(name,f'input.format.sheets[{i}]')
    if len(set(fmt['sheets'])) != len(fmt['sheets']): _fail('input.format.sheets','중복 시트')
    if type(fmt['header_row']) is not int or fmt['header_row'] < 1: _fail('input.format.header_row','양의 정수 필요')
    _fixed(inp['encoding'],'utf-8','input.encoding')
    _text(inp['timezone'],'input.timezone')
    try: ZoneInfo(inp['timezone'])
    except (ZoneInfoNotFoundError, ValueError): _fail('input.timezone','지원하지 않는 시간대')
    fields = mapping['fields']
    _keys(fields, {'event_time','actor_id','object_id','action','attributes'}, 'fields', {'amount','quantity','unit_price'})
    for key,expected in {'event_time':{'from':'InvoiceDate','format':'excel_serial'},'object_id':{'from':'StockCode'},'action':{'from':'Invoice','cancel_prefix':'C'},'attributes':['Invoice','Price','Description','Country']}.items(): _fixed(fields[key],expected,f'fields.{key}')
    _keys(fields['actor_id'], {'from','pii'}, 'fields.actor_id')
    _fixed(fields['actor_id']['from'],'Customer ID','fields.actor_id.from')
    if fields['actor_id']['pii'] not in ('hash','keep','drop'): _fail('fields.actor_id.pii','지원하지 않는 처리')
    if 'amount' not in fields and not {'quantity','unit_price'} <= fields.keys(): _fail('fields.amount','amount 또는 quantity와 unit_price 필요')
    for key in ('quantity','unit_price','amount'):
        if key in fields:
            _keys(fields[key], {'from'}, f'fields.{key}')
            _text(fields[key]['from'],f'fields.{key}.from')
    # 원본 행키가 있는 거래 소스만 natural_key를 선언한다. 행키를 발명하지 않는다.
    identity = mapping['identity']
    _keys(identity, {'event_id'}, 'identity', {'natural_key'})
    mode = identity['event_id']
    if mode == 'file_record':
        if 'natural_key' in identity: _fail('identity.natural_key', 'file_record와 함께 지정 불가')
    elif mode == 'natural_key':
        keys = identity.get('natural_key')
        if type(keys) is not list or not keys: _fail('identity.natural_key', '원본 키 열 목록 필요')
        for i, key in enumerate(keys):
            _text(key, f'identity.natural_key[{i}]')
            if key in keys[:i]: _fail(f'identity.natural_key[{i}]', '중복 키 열')
    else:
        _fail('identity.event_id', 'file_record 또는 natural_key 필요')
    _fixed(mapping['quality'],QUALITY,'quality')
    _fixed(mapping['session'],{'mode':'none'},'session')
    _fixed(mapping['execution'],{'batch':{'enabled':True,'partition':'day'},'stream':{'enabled':False}},'execution')
    marts = mapping['marts']
    if type(marts) is not list or not marts: _fail('marts','패턴 목록 필요')
    for i,m in enumerate(marts):
        if type(m) is not str or m not in {'daily_activity','daily_revenue','customer_summary','top_objects','action_ratio'} or m in marts[:i]: _fail(f'marts[{i}]','지원하지 않거나 중복된 거래 패턴')
    _keys(mapping['slack'],{'llm_dimension_allowlist'},'slack')
    allow=mapping['slack']['llm_dimension_allowlist']
    if type(allow) is not list: _fail('slack.llm_dimension_allowlist','목록 필요')
    for i,d in enumerate(allow):
        if type(d) is not str or d not in {'actor_id','object_id','action'} or d in allow[:i]: _fail(f'slack.llm_dimension_allowlist[{i}]','지원하지 않거나 중복된 차원')
        if fields[d].get('pii') == 'keep': _fail(f'slack.llm_dimension_allowlist[{i}]','PII keep 차원 금지')
    if mapping['source_id']=='online_retail_ii': _fixed(fields['actor_id']['pii'],'hash','fields.actor_id.pii')
    return deepcopy(dict(mapping))

"""유한한 합성/승인 데모 입력을 메모리의 테이블별 행으로만 변환한다.

전체 입력과 결과가 메모리에 들어가는 호출만 지원한다. 운영용 무한 스트림
처리기나 적재기가 아니다. 입력 순회를 끝낸 뒤에만 결과를 반환한다.
REES46 관측은 상품의 대표 카테고리·브랜드·이름을 입증하지 않으므로 차원에는
원본 ID만 둔다. 카테고리 이름과 상품-카테고리 대표 관계는 미해결이다.
"""
from contextlib import closing
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from io import BytesIO
from pathlib import Path
import re
from typing import TextIO, TypedDict, cast

from ingest.bronze_classification import classify_bronze_record
from ingest.records import _HEADER, iter_csv_records
from ingest.scd2_fixture import _price
from .contracts import _QUALITY
from .request_contract import validate_request_contract
from .request_reader import iter_request_records


class AppEventRow(TypedDict):
    source_id: str
    event_id: str
    created_at: datetime
    event_type: str
    product_id: str
    category_id: str | None
    category_code: str | None
    brand: str | None
    price: Decimal | None
    user_id: str
    user_session: str
    session_key: str
    quality_flags: list[str]


class ProductRow(TypedDict):
    source_id: str
    product_id: str


class CategoryRow(TypedDict):
    source_id: str
    category_id: str


class Rees46Tables(TypedDict):
    app_events: list[AppEventRow]
    products: list[ProductRow]
    categories: list[CategoryRow]


class RequestAttributes(TypedDict):
    method: str | None
    protocol: str | None
    bytes: str


class AccessLogRow(TypedDict):
    source_id: str
    event_id: str
    event_ts_utc: datetime
    event_date: date
    actor_id: str | None
    session_key: str | None
    action: str
    object_id: str
    amount: None
    quantity: None
    attributes: RequestAttributes
    quality_flags: list[str]



class NasaTables(TypedDict):
    access_log: list[AccessLogRow]


def map_rees46(stream: TextIO, source_sha256: str) -> Rees46Tables:
    """호출자 소유 텍스트와 공급된 원본 SHA를 기존 CSV 리더에 연결한다.

    SHA는 원본 파일의 식별자이며 텍스트를 재인코딩한 바이트로 재계산하지 않는다.
    선택 속성의 빈 값은 None, 누락 가격은 기존 price_missing 플래그로 표시한다.
    해석 불가능한 가격과 필수 속성 오류는 고정 코드와 논리 번호만 반환한다.
    """
    result: Rees46Tables = {'app_events': [], 'products': [], 'categories': []}
    products: set[str] = set()
    categories: set[str] = set()
    # 기존 리더는 바이너리를 받는다. 유한 텍스트를 연결하며 호출자 스트림은 닫지 않는다.
    with BytesIO(stream.read().encode('utf-8')) as binary:
        with closing(iter_csv_records(binary, source_sha256)) as records:
            for record in records:
                classified = classify_bronze_record(record)
                ordinal = record.source_record_no
                if classified.reason_code is not None:
                    raise ValueError(f'{classified.reason_code}:{ordinal}')
                fields = dict(zip(_HEADER, record.fields, strict=True))
                if any(not fields[key].strip() for key in _QUALITY['required']):
                    raise ValueError(f'missing_required_value:{ordinal}')
                if re.fullmatch(_QUALITY['allowed']['action'], fields['event_type']) is None:
                    raise ValueError(f'event_type_not_allowed:{ordinal}')
                try:
                    # 기존 순수 스키마 검증은 Decimal 유한성과 문자열 타입을 검사한다.
                    price = _price(None if fields['price'] == '' else fields['price'])
                except (ValueError, InvalidOperation):
                    raise ValueError(f'price_unparseable:{ordinal}') from None
                flags = (['price_missing'] if price is None else
                         ['price_nonpositive'] if price <= 0 else [])

                # 결측 치환 외의 공백 정리·차원 정규화·기본 이름 생성은 하지 않는다.
                category = fields['category_id'] if fields['category_id'].strip() else None
                event: AppEventRow = {
                    'source_id': 'rees46', 'event_id': record.source_event_id,
                    # 형식·달력은 위의 기존 bronze 분류기가 이미 확인했다.
                    'created_at': datetime.fromisoformat(
                        fields['event_time'].removesuffix(' UTC')).replace(tzinfo=timezone.utc),
                    'event_type': fields['event_type'], 'product_id': fields['product_id'],
                    'category_id': category,
                    'category_code': fields['category_code'] if fields['category_code'].strip() else None,
                    'brand': fields['brand'] if fields['brand'].strip() else None,
                    'price': price, 'user_id': fields['user_id'],
                    'user_session': fields['user_session'],
                    'session_key': f"{fields['user_id']}|{fields['user_session']}",
                    'quality_flags': flags,
                }
                result['app_events'].append(event)
                # 사전은 호출별·소스별로 격리하며 관계의 상충 여부와 무관하게 ID만 보존한다.
                product = fields['product_id']
                if product not in products:
                    products.add(product)
                    result['products'].append({'source_id': 'rees46', 'product_id': product})
                if category is not None and category not in categories:
                    categories.add(category)
                    result['categories'].append({'source_id': 'rees46', 'category_id': category})
    return result


def map_nasa(path: str | Path, contract: dict) -> NasaTables:
    """호출자가 고정한 계약으로 유한 NASA 파일을 끝까지 검증한다.

    기존 공통 행의 UTC·이벤트 ID·호스트 해시·속성 타입을 그대로 보존한다.
    계약의 object_id는 request_path이므로 쿼리를 임의로 제거하지 않는다.
    bronze의 호스트나 원문은 출력하지 않으며 파싱·EOF 오류를 가로채지 않는다.
    """
    checked = validate_request_contract(contract)
    if checked['source_id'] != 'nasa_http':
        raise ValueError('unsupported_source')

    result: NasaTables = {'access_log': []}
    with closing(iter_request_records(path, checked)) as records:
        for record in records:
            if not record['accepted']:
                raise ValueError(f"{record['reason']}:{record['record_no']}")
            # 기존 리더의 기본 real 표시는 이 매핑 입력의 출처를 입증하지 않는다.
            row = dict(record['common'])
            row.pop('data_origin')
            result['access_log'].append(cast(AccessLogRow, row))
    return result

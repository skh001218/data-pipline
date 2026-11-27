"""유한한 합성·데모 XLSX를 네 테이블의 메모리 행으로 매핑한다.

기존 거래 계약과 reader만 사용하며 DB 연결이나 쓰기를 수행하지 않는다.
한 workbook의 EOF까지 읽은 뒤에만 반환한다. 입력 크기만큼 메모리를 쓰므로
무제한 입력이나 운영용 스트리밍 적재를 위한 인터페이스가 아니다.

원본에 line_no는 없다. 모든 시트에 걸친 reader의 record_no를 한 workbook
범위의 기술적 line_no로 사용하고 file_record event_id도 각 품목행에 보존한다.
created_at은 기존 계약 시간대로 reader가 변환한 UTC 관측 시각이며 별도 시각
가정을 추가하지 않는다. 실제 주문 생성·결제·취소 생애주기를 추론하지 않는다.

paid_at/cancelled_at/status/tier/total_amount 및 이력·매출 업무 정의는 원본에서
확인할 수 없어 만들지 않는다. Description과 Country도 변할 수 있으므로
고객·상품 차원에는 키만 둔다. 고객 null은 주문에 보존하고 null 차원행은 없다.
"""
from datetime import datetime
from decimal import Decimal
from os import PathLike
from typing import TypedDict

from .transaction_contract import validate_transaction_contract
from .xlsx_reader import iter_transaction_records


class RetailOrder(TypedDict):
    order_id: str
    customer_id: str | None
    created_at: datetime


class RetailOrderItem(TypedDict):
    order_id: str
    line_no: int
    event_id: str
    product_id: str
    created_at: datetime
    quantity: Decimal
    unit_price: Decimal


class RetailCustomer(TypedDict):
    customer_id: str


class RetailProduct(TypedDict):
    product_id: str


class RetailTables(TypedDict):
    orders: list[RetailOrder]
    order_items: list[RetailOrderItem]
    customers: list[RetailCustomer]
    products: list[RetailProduct]


def map_retail(path: str | PathLike[str], file_record: dict) -> RetailTables:
    """기존 소스 계약을 받아 원본 관측만 매핑한다. 오류 시 부분 반환하지 않는다.

    개별 행 오류는 원문 없는 고정 코드 ValueError로 거부한다. reader의 계약·
    ZIP/XML·EOF 실패는 그대로 전파한다. 반환 순서는 최초 관측 순서이다.
    """
    checked = validate_transaction_contract(file_record)
    if checked['identity'] != {'event_id': 'file_record'}:
        raise ValueError('unsupported_identity')
    fields = checked['fields']
    # 계약이 허용하는 다른 계산식으로 수량이나 원본 단가를 대체하지 않는다.
    if (fields.get('quantity') != {'from': 'Quantity'}
            or fields.get('unit_price') != {'from': 'Price'}):
        raise ValueError('missing_source_attributes')

    orders: dict[str, RetailOrder] = {}
    items: list[RetailOrderItem] = []
    customers: dict[str, RetailCustomer] = {}
    products: dict[str, RetailProduct] = {}
    records = iter_transaction_records(path, checked)
    try:
        for record in records:
            if not record['accepted']:
                # reader가 정의한 고정 코드만 허용하여 원문 노출을 막는다.
                reason = record['reason']
                if reason not in {'missing_required', 'unparsable_time', 'invalid_numeric'}:
                    reason = 'invalid_record'
                raise ValueError(reason)
            common = record['common']
            invoice = common['attributes']['invoice']
            if not invoice.strip():
                raise ValueError('missing_invoice')
            order: RetailOrder = {
                'order_id': invoice,
                'customer_id': common['actor_id'],
                'created_at': common['event_ts_utc'],
            }
            # 첫 관측을 임의의 이력이나 대표값으로 선택하지 않는다.
            if invoice in orders and orders[invoice] != order:
                raise ValueError('conflicting_order')
            orders[invoice] = order
            customer_id = common['actor_id']
            if customer_id is not None:
                customers[customer_id] = {'customer_id': customer_id}
            product_id = common['object_id']
            products[product_id] = {'product_id': product_id}
            items.append({
                'order_id': invoice,
                'line_no': record['record_no'],
                'event_id': record['event_id'],
                'product_id': product_id,
                'created_at': common['event_ts_utc'],
                'quantity': common['quantity'],
                # 금액/수량 나눗셈이나 float 변환 없이 원본 단가를 보존한다.
                'unit_price': Decimal(common['attributes']['Price']),
            })
    finally:
        records.close()
    return {
        'orders': list(orders.values()),
        'order_items': items,
        'customers': list(customers.values()),
        'products': list(products.values()),
    }

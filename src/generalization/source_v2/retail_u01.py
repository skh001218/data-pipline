"""Opt-in daily Retail U-01 calculation using the existing XLSX reader."""

from contextlib import closing
from datetime import date, timedelta
from decimal import Decimal, Inexact, localcontext
from fractions import Fraction
from pathlib import Path
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile, ZipFile
from zoneinfo import ZoneInfo

import yaml

from ..contracts import ContractError
from ..request_contract import _fixed
from ..transaction_contract import validate_transaction_contract
from ..xlsx_reader import _metadata, iter_transaction_records


_RAW_SAMPLE_DAYS = 4
_MICROSECONDS_PER_DAY = 86_400_000_000

_APPROVED_SETTINGS = {
    'source_id': 'online_retail_ii',
    'definitions': {
        'invoice_date_interpretation': 'source_local_time',
        'timezone_for_calendar': 'Europe/London',
        'revenue': {'expr': 'Quantity * Price', 'sign': 'preserve_source_sign'},
        'cancellation_amount': {'action': 'cancel', 'sign': 'preserve_source_sign'},
        'order_count': {'mode': 'normal_orders_only', 'distinct': 'Invoice'},
    },
}


def load_retail_u01(source_contract, settings_path):
    """Validate the approved Retail U-01 settings and source mapping."""
    try:
        settings = yaml.safe_load(Path(settings_path).read_text(encoding='utf-8'))
    except (OSError, UnicodeError, yaml.YAMLError):
        raise ContractError('$: U-01 설정 YAML을 읽을 수 없습니다') from None
    _fixed(settings, _APPROVED_SETTINGS, '$')
    definitions = settings['definitions']

    contract = validate_transaction_contract(source_contract)
    _fixed(contract['source_id'], settings['source_id'], 'source_id')
    _fixed(contract['identity'], {'event_id': 'file_record'}, 'identity')
    _fixed(contract['input']['timezone'], definitions['timezone_for_calendar'], 'input.timezone')
    for field, column in (('quantity', 'Quantity'), ('unit_price', 'Price')):
        _fixed(contract['fields'].get(field), {'from': column}, f'fields.{field}')
    if 'amount' in contract['fields']:
        raise ContractError('fields.amount: U-01은 Quantity × Price를 사용합니다')

    return contract, definitions


def _workbook_uses_1904_dates(workbook, sheets):
    try:
        with ZipFile(workbook) as archive:
            epoch_1904, _ = _metadata(archive, sheets)
    except (OSError, BadZipFile, ParseError, KeyError, RuntimeError, EOFError, NotImplementedError):
        raise ContractError('input.xlsx: ZIP/XML 읽기 실패; 실행 전체 폐기 필요') from None
    return epoch_1904


def _raw_business_date(raw_serial, epoch_1904):
    # Excel stores London wall-clock time. Match its microsecond resolution before
    # taking the date, without using the normalized UTC timestamp or a zone conversion.
    serial = Decimal(raw_serial)
    with localcontext() as context:
        context.prec = max(50, len(serial.as_tuple().digits) + 30)
        adjusted = serial if epoch_1904 or serial < 60 else serial - 1
        micros = int((adjusted * _MICROSECONDS_PER_DAY).to_integral_value())
    epoch = date(1904, 1, 1) if epoch_1904 else date(1899, 12, 31)
    return epoch + timedelta(days=micros // _MICROSECONDS_PER_DAY)


def _check_raw_daily_sample(raw_days, result):
    actual_by_day = {row['event_date']: row for row in result}
    for day, (net, cancelled, invoices) in raw_days.items():
        actual = actual_by_day.get(day)
        if actual is None or (
            actual['net_amount'], actual['cancel_amount'], actual['order_count']
        ) != (net, cancelled, len(invoices)):
            raise ContractError(f'input.xlsx: U-01 원시 표본 대조 불일치 ({day})')


def summarize_daily_retail_u01(workbook, source_contract, settings_path):
    """Return sorted London-local daily totals after reading the whole workbook.

    Revenue sums every accepted signed line. Cancellation amount sums signed
    cancellation lines only. Order count is the daily distinct count of nonblank
    normal invoices. Rejected records or a raw sample mismatch fail the run.
    """
    contract, definitions = load_retail_u01(source_contract, settings_path)
    calendar = ZoneInfo(definitions['timezone_for_calendar'])
    cancel_action = definitions['cancellation_amount']['action']
    daily = {}
    raw_days = {}
    epoch_1904 = None
    sheets = contract['input']['format']['sheets']
    with localcontext() as context, closing(iter_transaction_records(workbook, contract)) as records:
        context.prec = 100  # Same accumulation precision as the transaction pipeline.
        context.traps[Inexact] = True
        for record in records:
            if not record['accepted']:
                raise ContractError(f"input.xlsx: {record['reason']}")
            row = record['common']
            day = row['event_ts_utc'].astimezone(calendar).date()
            if day not in daily:
                daily[day] = {
                    'net_amount': Decimal(0),
                    'cancel_amount': Decimal(0),
                    'normal_invoices': set(),
                }
            totals = daily[day]
            totals['net_amount'] += row['amount']
            if row['action'] == cancel_action:
                totals['cancel_amount'] += row['amount']
            else:
                invoice = row['attributes']['invoice']
                if invoice.strip():
                    totals['normal_invoices'].add(invoice)

            # Keep the first few raw dates and include every line for those
            # dates, including lines encountered later or on another sheet.
            if epoch_1904 is None:
                epoch_1904 = _workbook_uses_1904_dates(workbook, sheets)
            raw = record['bronze']['raw_record']
            raw_day = _raw_business_date(raw['InvoiceDate'], epoch_1904)
            if raw_day not in raw_days:
                if len(raw_days) == _RAW_SAMPLE_DAYS:
                    continue
                raw_days[raw_day] = (Fraction(0), Fraction(0), set())
            net, cancelled, invoices = raw_days[raw_day]
            raw_amount = Fraction(raw['Quantity']) * Fraction(raw['Price'])
            raw_invoice = raw['Invoice']
            if raw_invoice[:1] in ('C', 'c'):
                cancelled += raw_amount
            elif raw_invoice.strip():
                invoices.add(raw_invoice)
            raw_days[raw_day] = (net + raw_amount, cancelled, invoices)

    result = [
        {
            'event_date': day,
            'net_amount': totals['net_amount'],
            'cancel_amount': totals['cancel_amount'],
            'order_count': len(totals['normal_invoices']),
        }
        for day, totals in sorted(daily.items())
    ]
    _check_raw_daily_sample(raw_days, result)
    return result

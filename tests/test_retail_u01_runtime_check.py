"""Offline tests of the Retail U-01 return gate with synthetic XLSX rows."""

from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from generalization.contracts import ContractError, load_contract
from generalization.source_v2 import retail_u01


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'sources/online_retail_ii.yaml'
SETTINGS = ROOT / 'sources/online_retail_ii.u01.yaml'
NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
REL = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
SHEETS = ('Year 2009-2010', 'Year 2010-2011')
HEADERS = ('Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate',
           'Price', 'Customer ID', 'Country')
ROWS = (
    ('2010-07-01T00:15', 'S1', '2', '1.1'),
    ('2010-07-01T00:30', 'C1', '-2', '0.5'),
    ('2010-07-02T00:15', 'c2', '1', '0.25'),
    ('2010-07-03T00:15', '  ', '1', '0.75'),
    ('2010-07-04T00:15', 'S3', '-1', '2.5'),
    ('2010-07-05T00:15', 'S4', '1', '1'),
    ('2010-07-01T01:15', 'S1', '1', '0.3'),
)


def write_workbook(path, epoch_1904, rows):
    book = ET.Element('workbook', {'xmlns': NS, 'xmlns:r': REL})
    ET.SubElement(book, 'workbookPr', date1904=str(int(epoch_1904)))
    sheets = ET.SubElement(book, 'sheets')
    relations = ET.Element('Relationships')
    base = datetime(1904, 1, 1) if epoch_1904 else datetime(1899, 12, 30)
    with ZipFile(path, 'w') as archive:
        for index, (name, records) in enumerate(zip(SHEETS, (rows[:4], rows[4:])), 1):
            rel_id = f'rId{index}'
            target = f'worksheets/sheet{index}.xml'
            ET.SubElement(sheets, 'sheet', {'name': name, 'r:id': rel_id})
            ET.SubElement(relations, 'Relationship', Id=rel_id,
                          Type=f'{REL}/worksheet', Target=target)
            sheet = ET.Element('worksheet', xmlns=NS)
            data = ET.SubElement(sheet, 'sheetData')
            values = [HEADERS]
            for stamp, invoice, quantity, price in records:
                delta = datetime.fromisoformat(stamp) - base
                with localcontext() as ctx:
                    ctx.prec = 40
                    serial = Decimal(delta.days) + Decimal(delta.seconds) / 86400
                values.append((invoice, 'SKU', '', quantity, str(serial), price, '', ''))
            for number, fields in enumerate(values, 1):
                row = ET.SubElement(data, 'row', r=str(number))
                for column, value in enumerate(fields):
                    cell = ET.SubElement(row, 'c', r=f'{chr(65 + column)}{number}')
                    if number > 1 and column in (3, 4, 5):
                        ET.SubElement(cell, 'v').text = value
                    else:
                        cell.set('t', 'inlineStr')
                        ET.SubElement(ET.SubElement(cell, 'is'), 't').text = value
            archive.writestr(f'xl/{target}', ET.tostring(sheet))
        archive.writestr('xl/workbook.xml', ET.tostring(book))
        archive.writestr('xl/_rels/workbook.xml.rels', ET.tostring(relations))


class RetailU01RuntimeCheckTest(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(TemporaryDirectory(prefix='retail-u01-'))
        self.workbook = Path(folder) / 'synthetic.xlsx'
        self.contract = load_contract(SOURCE)
        self.enterContext(patch('sqlite3.connect', side_effect=AssertionError('DB forbidden')))

    def summarize(self):
        return retail_u01.summarize_daily_retail_u01(self.workbook, self.contract, SETTINGS)

    def test_returns_london_dates_signed_totals_and_distinct_normal_orders(self):
        expected = [
            (date(2010, 7, 1), Decimal('1.50'), Decimal('-1'), 1),
            (date(2010, 7, 2), Decimal('0.25'), Decimal('0.25'), 0),
            (date(2010, 7, 3), Decimal('0.75'), Decimal('0'), 0),
            (date(2010, 7, 4), Decimal('-2.5'), Decimal('0'), 1),
            (date(2010, 7, 5), Decimal('1'), Decimal('0'), 1),
        ]
        for epoch_1904 in (False, True):
            with self.subTest(epoch_1904=epoch_1904):
                write_workbook(self.workbook, epoch_1904, ROWS)
                result = self.summarize()
                self.assertEqual(expected, [
                    (row['event_date'], row['net_amount'], row['cancel_amount'], row['order_count'])
                    for row in result
                ])

    def test_raw_sample_rejects_wrong_normalized_results(self):
        write_workbook(self.workbook, False, ROWS)
        read = retail_u01.iter_transaction_records

        def alter_common_row(path, contract):
            for index, record in enumerate(read(path, contract)):
                if index == target:
                    mutate(record['common'])
                yield record

        faults = (
            ('date', 2, lambda row: row.update(event_ts_utc=row['event_ts_utc'] + timedelta(days=1))),
            ('signed_amount', 1, lambda row: row.update(amount=abs(row['amount']))),
            ('cancel_action', 2, lambda row: row.update(action='sale')),
            ('distinct_invoice', 6, lambda row: row['attributes'].update(invoice='WRONG')),
        )
        for name, target, mutate in faults:
            with self.subTest(fault=name):
                with patch.object(retail_u01, 'iter_transaction_records', alter_common_row):
                    with self.assertRaisesRegex(ContractError, 'input.xlsx: U-01 원시 표본 대조 불일치'):
                        self.summarize()

    def test_late_invalid_numeric_keeps_existing_failure(self):
        write_workbook(self.workbook, True, (*ROWS[:-1], (*ROWS[-1][:-1], 'NaN')))
        with self.assertRaisesRegex(ContractError, '^input.xlsx: invalid_numeric$'):
            self.summarize()


if __name__ == '__main__':
    unittest.main()

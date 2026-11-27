"""Synthetic XLSX only: demo selection preserves original physical identities."""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from pathlib import Path
import sys
from zipfile import ZipFile

import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'src')]

from generalization import transaction_pipeline as pipeline
from generalization.transaction_contract import HEADERS, QUALITY
from ingest.identity import source_event_id
from lake_io import DatasetPolicy, LocalBackend

WINDOW = (date(2009, 12, 1), date(2009, 12, 8))
SHEETS = ['Year 2009-2010', 'Year 2010-2011']
NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'


def _contract():
    return dict(
        contract_version=1, source_id='online_retail_ii', log_type='transaction',
        description='Synthetic retail boundary test',
        license=dict(name='Synthetic', attribution='Synthetic', usage_note='Synthetic only'),
        input=dict(files=['synthetic.xlsx'], encoding='utf-8', timezone='Europe/London',
                   format=dict(type='xlsx', sheets=SHEETS, header_row=1)),
        fields={
            'event_time': {'from': 'InvoiceDate', 'format': 'excel_serial'},
            'actor_id': {'from': 'Customer ID', 'pii': 'hash'},
            'object_id': {'from': 'StockCode'},
            'action': {'from': 'Invoice', 'cancel_prefix': 'C'},
            'quantity': {'from': 'Quantity'}, 'unit_price': {'from': 'Price'},
            'attributes': ['Invoice', 'Price', 'Description', 'Country'],
        },
        identity=dict(event_id='file_record'), quality=deepcopy(QUALITY),
        session=dict(mode='none'), execution=dict(batch=dict(enabled=True, partition='day'),
                                                stream=dict(enabled=False)),
        marts=['daily_activity', 'daily_revenue', 'customer_summary'],
        slack=dict(llm_dimension_allowlist=['action']),
    )


def _workbook(path, *, reject=False):
    # Winter London is UTC. Non-contiguous row numbers distinguish physical row
    # coordinates from the full-file global record numbers across both sheets.
    start = datetime(2009, 12, 1)
    end = datetime(2009, 12, 8)
    boundaries = [(2, start - timedelta(microseconds=1)), (5, start),
                  (3, end - timedelta(microseconds=1)), (8, end)]

    def row(number, values):
        cells = []
        for index, value in enumerate(values):
            address = f'{chr(65 + index)}{number}'
            content = (f'<v>{value}</v>' if index in (3, 4, 5)
                       else f'<is><t>{value}</t></is>')
            kind = '' if index in (3, 4, 5) else ' t="inlineStr"'
            cells.append(f'<c r="{address}"{kind}>{content}</c>')
        return f'<row r="{number}">{"".join(cells)}</row>'

    header = '<row r="1">' + ''.join(
        f'<c r="{chr(65 + i)}1" t="inlineStr"><is><t>{name}</t></is></c>'
        for i, name in enumerate(HEADERS)) + '</row>'
    with ZipFile(path, 'w') as archive:
        archive.writestr('xl/workbook.xml',
            f'<workbook xmlns="{NS}" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets>' + ''.join(f'<sheet name="{name}" r:id="r{i}"/>'
                                 for i, name in enumerate(SHEETS, 1)) + '</sheets></workbook>')
        archive.writestr('xl/_rels/workbook.xml.rels',
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            + ''.join(f'<Relationship Id="r{i}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{i}.xml"/>'
                      for i in (1, 2)) + '</Relationships>')
        for sheet in (1, 2):
            rows = []
            for index, (physical, timestamp) in enumerate(boundaries[(sheet-1)*2:sheet*2], (sheet-1)*2+1):
                delta = timestamp - datetime(1899, 12, 30)
                with localcontext() as context:
                    context.prec = 60
                    serial = (Decimal(delta.days) + Decimal(delta.seconds) / 86400
                              + Decimal(delta.microseconds) / 86400000000)
                rows.append(row(physical, [f'FAKE-{index}', 'FAKE-SKU', 'Synthetic',
                                          '2', str(serial), '1.25', '', 'Synthetic']))
            if reject and sheet == 2:
                rows.append('<row r="10"/>')
            archive.writestr(f'xl/worksheets/sheet{sheet}.xml',
                f'<worksheet xmlns="{NS}"><sheetData>{header}{"".join(rows)}</sheetData></worksheet>')
    return path


def _outputs(result):
    stage = Path(result['staging_dir'])
    bronze = pq.read_table(stage / 'bronze/records.parquet').to_pylist()
    silver = [row for entry in result['silver_files']
              for row in pq.read_table(stage / entry['path']).to_pylist()]
    return bronze, silver


def test_demo_window_actual_unpublished_output_and_original_ids(tmp_path):
    source = _workbook(tmp_path / 'synthetic.xlsx')
    original = source.read_bytes()
    digest = sha256(original).hexdigest()
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy(mode='real'))
    baseline = pipeline.prepare_transaction_run(backend, source, _contract(), 'baseline')
    explicit_default = pipeline.prepare_transaction_run(backend, source, _contract(), 'default', demo_window=None)
    selected = pipeline.prepare_transaction_run(backend, source, _contract(), 'demo', demo_window=WINDOW)
    baseline_bronze, baseline_silver = _outputs(baseline)
    bronze, silver = _outputs(selected)
    assert _outputs(explicit_default) == (baseline_bronze, baseline_silver)
    assert set(explicit_default) == set(baseline)
    assert not any(key.startswith('demo_') for key in baseline)
    assert [r['source_record_no'] for r in baseline_bronze] == [1, 2, 3, 4]
    assert [r['event_id'] for r in baseline_bronze] == [source_event_id(digest, n) for n in range(1, 5)]
    # Proof comes from typed output, including bronze sheet/physical-row equality,
    # using the SAME original workbook rather than a prefiltered replacement.
    assert bronze == [baseline_bronze[1], baseline_bronze[2]]
    assert [(r['sheet_name'], r['xlsx_row']) for r in bronze] == [(SHEETS[0], 5), (SHEETS[1], 3)]
    assert {r['event_id']: r for r in silver} == {
        r['event_id']: r for r in baseline_silver if WINDOW[0] <= r['event_date'] < WINDOW[1]}
    assert sorted(r['event_ts_utc'] for r in silver) == [
        datetime(2009, 12, 1, tzinfo=timezone.utc),
        datetime(2009, 12, 8, tzinfo=timezone.utc) - timedelta(microseconds=1)]
    assert all(r['source_file_id'] == digest for r in bronze)
    assert selected['source_records'] == 4
    assert selected['bronze_rows'] == selected['silver_rows'] == 2
    assert selected['quarantine_rows'] == 0
    assert selected['quarantine_reasons'] == {}
    assert selected['demo_excluded_records'] == 2
    assert selected['demo_window'] == ['2009-12-01', '2009-12-08']
    assert selected['source_count_equal_bronze_plus_quarantine'] is False
    assert selected['raw_sha_preserved'] is True
    assert Decimal(selected['signed_amount_sum']) == Decimal('5')
    assert json.loads((Path(selected['staging_dir']) / 'input-summary.json').read_text()) == selected
    assert backend.manifest('generalization_run', 'source_id=online_retail_ii') is None
    assert source.read_bytes() == original


@pytest.mark.parametrize('window', [(), [], [*WINDOW], (WINDOW[0],),
    (WINDOW[0], WINDOW[0]), (WINDOW[1], WINDOW[0]), ('2009-12-01', WINDOW[1]),
    (datetime(2009, 12, 1), WINDOW[1]), (WINDOW[0], None)])
def test_demo_window_validates_before_input_or_staging(tmp_path, monkeypatch, window):
    def forbidden(*args, **kwargs):
        pytest.fail('invalid demo_window touched input or staging')
    monkeypatch.setattr(pipeline, 'source_sha256', forbidden)
    with pytest.raises(ValueError, match='demo_window'):
        pipeline.prepare_transaction_run(object(), tmp_path / 'absent.xlsx', _contract(), 'invalid', demo_window=window)


def test_true_rejects_and_original_quality_gate_unchanged(tmp_path):
    source = _workbook(tmp_path / 'synthetic.xlsx', reject=True)
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy(mode='real'))
    stages = []
    for run, options in [('baseline', {}), ('demo', {'demo_window': WINDOW})]:
        # A real reject remains quarantined and still fails the original 1% gate.
        with pytest.raises(ValueError, match='quality:'):
            pipeline.prepare_transaction_run(backend, source, _contract(), run, **options)
        stages.append(backend.staging_dir('generalization_run', 'source_id=online_retail_ii', run))
    quarantine = [pq.read_table(stage / 'quarantine/records.parquet').to_pylist() for stage in stages]
    assert quarantine[0] == quarantine[1] == [dict(
        source_file_id=sha256(source.read_bytes()).hexdigest(), source_record_no=5,
        event_id=source_event_id(sha256(source.read_bytes()).hexdigest(), 5), reason='missing_required')]
    assert backend.manifest('generalization_run', 'source_id=online_retail_ii') is None


@pytest.mark.parametrize('failure', ['eof', 'rehash'])
def test_demo_still_consumes_eof_and_rehashes(tmp_path, monkeypatch, failure):
    source = _workbook(tmp_path / 'synthetic.xlsx')
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy(mode='real'))
    original_reader = pipeline.iter_transaction_records
    consumed = []

    def tracked(*args):
        for record in original_reader(*args):
            consumed.append(record['record_no'])
            yield record
        if failure == 'eof':
            raise ValueError('synthetic EOF failure')

    monkeypatch.setattr(pipeline, 'iter_transaction_records', tracked)
    original_hash = pipeline.source_sha256
    hashes = []

    def rehash(path):
        hashes.append(path)
        return 'changed' if failure == 'rehash' and len(hashes) == 2 else original_hash(path)

    monkeypatch.setattr(pipeline, 'source_sha256', rehash)
    with pytest.raises(ValueError, match='synthetic EOF failure|input:'):
        pipeline.prepare_transaction_run(backend, source, _contract(), 'failure', demo_window=WINDOW)
    assert consumed == [1, 2, 3, 4]
    assert len(hashes) == (2 if failure == 'rehash' else 1)
    assert backend.manifest('generalization_run', 'source_id=online_retail_ii') is None

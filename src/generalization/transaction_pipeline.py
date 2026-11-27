"""G2 XLSX 분류를 정확 Decimal typed 파일과 기존 소스 단일 게시 단위로 연결한다."""
from collections import Counter, OrderedDict
from datetime import date
from decimal import Decimal, localcontext
import json
from pathlib import Path

import pyarrow as pa
from .request_pipeline import DATASET, _Writer, _partition, QUARANTINE_SCHEMA
from .xlsx_reader import iter_transaction_records, source_sha256

# 원본 숫자 자릿수는 유지한다. NASA의 NULL 금액용 scale=6을 거래에 재사용하지 않는다.
COMMON_SCHEMA = pa.schema([
    ('source_id', pa.string()), ('event_id', pa.string()),
    ('event_ts_utc', pa.timestamp('us', tz='UTC')), ('event_date', pa.date32()),
    ('actor_id', pa.string()), ('session_key', pa.string()), ('action', pa.string()),
    ('object_id', pa.string()), ('amount', pa.decimal256(76, 38)),
    ('quantity', pa.decimal256(76, 38)), ('attributes_json', pa.string()),
    ('quality_flags', pa.list_(pa.string())), ('data_origin', pa.string()),
])
BRONZE_SCHEMA = pa.schema([
    ('source_file_id', pa.string()), ('source_record_no', pa.int64()),
    ('event_id', pa.string()), ('sheet_name', pa.string()), ('xlsx_row', pa.int64()),
    ('raw_record_json', pa.string()),
])


def prepare_transaction_run(backend, source_path, contract, run_id, *, expected_sha256=None,
                            demo_window: tuple[date, date] | None = None):
    """읽기 전용 XLSX를 한 행씩 분류하고 정상 EOF·원본 SHA·수량을 결속한다.

    모든 날짜 writer를 열어두지 않고 최대 8개만 유지한다. 날짜가 재등장하면
    새 part를 써서 입력 순서를 가정하지 않으며, 기존 lake 데이터는 탐색하지 않는다.
    """
    # Explicit UTC output-date [start, end), never an implicit source cutoff.
    # Dec 1 through Dec 7, 2009 in London matches UTC [Dec 1, Dec 8).
    # Reject datetime (a date subclass), strings and malformed ranges before I/O.
    if demo_window is not None:
        if (type(demo_window) is not tuple or len(demo_window) != 2
                or any(type(bound) is not date for bound in demo_window)
                or demo_window[0] >= demo_window[1]):
            raise ValueError('demo_window: expected Python date tuple [start, end) with start < end')
    from .contracts import validate_contract
    checked = validate_contract(contract)
    if checked['log_type'] != 'transaction':
        raise ValueError('log_type: transaction이 필요합니다')
    file_sha = source_sha256(source_path)
    if expected_sha256 is not None and file_sha != expected_sha256:
        raise ValueError('input: XLSX SHA256 불일치')
    stage = backend.staging_dir(DATASET, _partition(checked['source_id']), run_id, exclusive=True)
    bronze = quarantine = None
    active = OrderedDict()
    parts = Counter()
    dates = Counter()
    reasons = Counter()
    flags = Counter()
    files = []
    total = accepted = rejected = silver_rows = missing_customer = 0
    demo_excluded = 0
    signed_amount = Decimal(0)
    cancel_amount = Decimal(0)
    known_customer_amount = Decimal(0)
    try:
        bronze = _Writer(stage / 'bronze/records.parquet', BRONZE_SCHEMA)
        quarantine = _Writer(stage / 'quarantine/records.parquet', QUARANTINE_SCHEMA)
        with localcontext() as context:
            context.prec = 100
            for record in iter_transaction_records(source_path, checked):
                total += 1
                if record['record_no'] != total:
                    raise ValueError('input: XLSX 전체 물리 레코드 순번 누락 또는 중복')
                identity = dict(source_file_id=file_sha, source_record_no=total, event_id=record['event_id'])
                if not record['accepted']:
                    rejected += 1
                    reasons[record['reason']] += 1
                    quarantine.add(dict(identity, reason=record['reason']))
                    continue
                # The reader has already assigned full-file SHA/global identity
                # and sheet/physical row. Exclude only accepted rows, before either
                # bronze or silver staging; continue through EOF and final rehash.
                if demo_window is not None and not (
                        demo_window[0] <= record['common']['event_date'] < demo_window[1]):
                    demo_excluded += 1
                    continue
                accepted += 1
                raw = record['bronze']
                bronze.add(dict(identity, sheet_name=raw['sheet_name'], xlsx_row=raw['xlsx_row'],
                    raw_record_json=json.dumps(raw['raw_record'], ensure_ascii=False, separators=(',', ':'))))
                row = dict(record['common'])
                if row['source_id'] != checked['source_id'] or row['data_origin'] != 'real' or row['session_key'] is not None:
                    raise ValueError('silver: 소스·기원·세션 계약 불일치')
                if not isinstance(row['amount'], Decimal) or not isinstance(row['quantity'], Decimal):
                    raise TypeError('silver: 원본 Decimal 타입이 필요합니다')
                signed_amount += row['amount']
                if row['action'] == 'cancel':
                    cancel_amount += row['amount']
                missing_customer += row['actor_id'] is None
                if row['actor_id'] is not None:
                    known_customer_amount += row['amount']
                flags.update(row['quality_flags'])
                key = row['event_date'].isoformat()
                if key in active:
                    writer, entry = active.pop(key)
                else:
                    if len(active) >= 8:
                        _, (old_writer, _) = active.popitem(last=False)
                        old_writer.close()
                    parts[key] += 1
                    entry = {'path': f'silver/{key}-{parts[key]:05d}.parquet', 'event_date': key, 'rows': 0}
                    files.append(entry)
                    writer = _Writer(stage / entry['path'], COMMON_SCHEMA)
                active[key] = writer, entry
                row['attributes_json'] = json.dumps(row.pop('attributes'), ensure_ascii=False, separators=(',', ':'))
                writer.add(row)
                entry['rows'] += 1
                dates[key] += 1
                silver_rows += 1
        if source_sha256(source_path) != file_sha or total != accepted + rejected + demo_excluded or silver_rows != accepted:
            raise ValueError('input: XLSX 원본 보존 또는 원본=bronze+격리 정합 실패')
        if not total or rejected / total > checked['quality']['block_if_quarantine_ratio_over']:
            raise ValueError('quality: 빈 입력 또는 격리 비율 한도 초과')
    finally:
        # 모든 이미 열린 writer를 닫는다. 실패는 원문 없이 전파하고 staging은 보존한다.
        errors = []
        for writer in [bronze, quarantine, *(pair[0] for pair in active.values())]:
            if writer is not None:
                try:
                    writer.close()
                except Exception as error:
                    errors.append(error)
        if errors:
            raise OSError('staging: 거래 출력 닫기 실패') from None
    result = dict(source_id=checked['source_id'], source_file_id=file_sha, run_id=run_id,
        source_records=total, bronze_rows=accepted, quarantine_rows=rejected, silver_rows=silver_rows,
        missing_customer_rows=missing_customer, signed_amount_sum=str(signed_amount),
        known_customer_signed_amount_sum=str(known_customer_amount),
        signed_cancellation_amount_sum=str(cancel_amount), quarantine_reasons=dict(reasons),
        quality_flags=dict(flags), event_date_rows=dict(sorted(dates.items())), silver_files=files,
        staging_dir=str(stage), raw_sha_preserved=True, source_count_equal_bronze_plus_quarantine=(total == accepted + rejected),
        timezone_interpretation='Europe/London for naive original serial; explicitly an implementation interpretation, not source metadata',
        numeric_handling='original XML lexeme -> Decimal; Decimal256(76,38) storage without scale-six amount rounding')
    # Keep the default manifest shape intact; demo exclusions are selection,
    # not quality rejects, and must not make the original conservation claim true.
    if demo_window is not None:
        result.update(demo_window=[bound.isoformat() for bound in demo_window],
                      demo_excluded_records=demo_excluded)
    with (stage / 'input-summary.json').open('x', encoding='utf-8') as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
    return result

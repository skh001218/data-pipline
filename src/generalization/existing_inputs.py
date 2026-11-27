"""G0의 기존 공개 silver 3일을 기존 COPY API로 새 소유 스키마에 연결한다.

bronze/silver 재정제·재게시나 기존 DW 변경은 하지 않는다. 트랜잭션·자원·
스키마 소유권·deadline은 실행 호출자가 기존 실행 보호로 확보해야 한다.
"""
from dataclasses import asdict
from datetime import date

from psycopg import sql
import pyarrow.parquet as pq

from ingest.pg_load import load_silver_rows

DAYS = ((date(2019, 10, 1), 1244245),
        (date(2019, 10, 2), 1191328),
        (date(2019, 10, 3), 1127303))
SOURCE_FILE_ID = 'cb9a926bfe9317ed07044aa185f44771795e0d00489907bdd036ca434cacc4a8'


def copy_existing_silver(connection, backend, *, schema, reader_id):
    """公開 reader lifetime 안에서 제한된 배치로 읽고 새 테이블/매핑뷰를 만든다.

    같은 이름의 테이블/뷰가 있으면 CREATE가 실패한다. 어느 날짜든 ID·기간·
    행 수가 어긋나면 예외로 호출자의 전체 트랜잭션 rollback을 요구한다.
    """
    if connection.autocommit:
        raise ValueError('호출자 소유 트랜잭션이 필요합니다')
    evidence = []
    tables = []
    for day, expected in DAYS:
        table = 'silver_d' + day.strftime('%Y%m%d')
        partition = 'event_date=' + day.isoformat()
        with backend.reading(reader_id, 'silver_events', partition, verify=True) as (manifest, files):
            if manifest.dataset != 'silver_events' or manifest.partition != partition:
                raise ValueError('기존 silver 공개 identity가 다릅니다')

            def rows():
                # 이 iterator가 소진될 때까지 공개 reader pin을 유지한다.
                for path in files:
                    with pq.ParquetFile(path) as parquet:
                        for batch in parquet.iter_batches(batch_size=16384, use_threads=False):
                            for row in batch.to_pylist():
                                if (row['source_file_id'] != SOURCE_FILE_ID
                                        or row['event_date'] != day
                                        or row['data_origin'] != 'real'):
                                    raise ValueError('G0 원본/일자/real identity가 다릅니다')
                                yield row

            actual = load_silver_rows(connection, rows(), schema=schema, table=table)
            if actual != expected:
                raise ValueError('G0 기존 silver 실측 행 수가 정본과 다릅니다')
            evidence.append({'day': str(day), 'rows': actual, 'manifest': asdict(manifest)})
            tables.append(table)
    # 원문/정제 타입과 기존 ID를 변경하지 않는 매핑뷰만 공통 모델 입력으로 노출한다.
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL('CREATE VIEW {} AS ').format(sql.Identifier(schema, 'silver_existing'))
                       + sql.SQL(' UNION ALL ').join(
                           sql.SQL('SELECT * FROM {}').format(sql.Identifier(schema, table))
                           for table in tables))
    return {'status': 'EXISTING_SILVER_COPIED_TO_NEW_CANDIDATE_ONLY',
            'rows': sum(item['rows'] for item in evidence), 'days': evidence,
            'existing_publication_writes': 0}

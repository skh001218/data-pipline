"""대량 파일 생성 없이 실제 Parquet 파일명의 자릿수 경계를 검증한다."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest.identity import source_event_id
from ingest.intermediate import _SCHEMA
from ingest.pipeline import _read_intermediate
from ingest.records import CSVRecord
from lake_io.staging_reader import StagingFile


@pytest.mark.parametrize("indices", [(999998, 999999), (999999, 1000000), (9999999, 10000000)])
@pytest.mark.parametrize("reverse", [False, True])
def test_intermediate_numeric_file_order(tmp_path, indices, reverse):
    source = "a" * 64
    files, expected = [], []
    # 인덱스 경계의 파일만 만들며 백만 파일 또는 운영 규모 처리를 주장하지 않는다.
    for index in indices:
        records = [CSVRecord(source, index * 2 + offset,
                             source_event_id(source, index * 2 + offset), ["same"])
                   for offset in (1, 2)]
        expected.extend(records)
        path = tmp_path / f"part-{index:06d}.parquet"
        pq.write_table(pa.Table.from_pylist([
            {"source_file_id": row.source_file_id, "source_record_no": row.source_record_no,
             "source_event_id": row.source_event_id, "raw_fields": row.fields}
            for row in records
        ], schema=_SCHEMA), path)
        stat = path.stat()
        files.append(StagingFile(path, stat.st_dev, stat.st_ino, stat.st_size,
                                 stat.st_mtime_ns, stat.st_ctime_ns))
    if reverse:
        files.reverse()
    assert list(_read_intermediate(tuple(files), batch_rows=1)) == expected

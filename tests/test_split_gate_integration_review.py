"""실제 중간·최종 writer와 게시 전 게이트의 같은 run 연결을 검증한다."""
import pytest

from ingest.bronze_output import write_bronze_staging
from ingest.identity import source_event_id
from ingest.intermediate import stage_records
from ingest.records import CSVRecord
from ingest.split_gate import validate_split_staging
from lake_io import DatasetPolicy, LocalBackend


@pytest.mark.parametrize("count", [0, 1], ids=["header-only", "one-row"])
def test_gate_accepts_same_run_intermediate_and_final_staging(tmp_path, count):
    # 중간 Parquet는 보존하되 최종 bronze·격리 결과의 합계에는 합산하지 않는다.
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))
    file_id, run_id = "a" * 64, "integration"
    records = [CSVRecord(file_id, 1, source_event_id(file_id, 1), [
        "2019-10-01 00:00:00 UTC", "view", "1", "2", "", "", "1.00", "3", "session",
    ])] if count else []
    limits = dict(batch_rows=1, max_output_bytes=10**7, min_free_bytes=0)
    middle = stage_records(backend, run_id, file_id, iter(records), **limits)
    outputs = write_bronze_staging(backend, run_id, file_id, iter(records), **limits)
    intermediate_path = backend.staging_dir("bronze_real", f"source_file_id={file_id}", run_id)
    before = (intermediate_path / "part-000000.parquet").read_bytes() if count else None
    result = validate_split_staging(
        backend, run_id, file_id, expected_source_records=middle.row_count,
        expected_partitions=outputs.partitions, memory_limit_bytes=64 * 1024 * 1024,
        spill_dir_name="gate", max_spill_bytes=0,
    )
    assert (result.source_records, result.bronze_rows, result.quarantine_rows) == (count, count, 0)
    if count:
        assert (intermediate_path / "part-000000.parquet").read_bytes() == before
    assert not (backend.data / "_manifests").exists()

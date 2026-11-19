"""작은 Parquet 픽스처로 게시 전 전역 집계와 실패 경계를 검증한다."""
from datetime import date
import hashlib
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lake_io import DatasetPolicy, LocalBackend


SOURCE = "a" * 64
RUN = "run-1"
BRONZE = "bronze_real"
QUARANTINE = "quarantine_bronze_split"
DAY = (BRONZE, "event_date=2020-01-01")
OTHER_DAY = (BRONZE, "event_date=2020-02-01")
REJECTED = (QUARANTINE, "source_file_id=" + SOURCE)
ORIGINAL = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)
IDS = [
    pa.field("source_file_id", pa.string(), nullable=False),
    pa.field("source_record_no", pa.int64(), nullable=False),
    pa.field("source_event_id", pa.string(), nullable=False),
]
BRONZE_SCHEMA = pa.schema([
    *(pa.field(name, pa.string(), nullable=False) for name in ORIGINAL),
    *IDS,
    pa.field("event_date", pa.date32(), nullable=False),
])
QUARANTINE_SCHEMA = pa.schema([
    *IDS,
    pa.field("raw_fields", pa.list_(pa.field("element", pa.string(), nullable=False)), nullable=False),
    pa.field("field_count", pa.int64(), nullable=False),
    pa.field("reason_code", pa.string(), nullable=False),
    pa.field("detected_stage", pa.string(), nullable=False),
    pa.field("run_id", pa.string(), nullable=False),
])


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "storage", policy=DatasetPolicy("real"))


def bronze_row(number, day=date(2020, 1, 1)):
    row = dict.fromkeys(ORIGINAL, "")
    row.update(
        event_time=f"{day.isoformat()} 00:00:00 UTC",
        source_file_id=SOURCE,
        source_record_no=number,
        source_event_id=hashlib.sha256(f"{SOURCE}:{number}".encode()).hexdigest(),
        event_date=day,
    )
    return row


def parquet(backend, key, rows, *, schema=BRONZE_SCHEMA, name="part-0.parquet"):
    file = backend.staging_dir(*key, RUN) / name
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), file)
    return file


def gate(backend, records, partitions, **overrides):
    from ingest.split_gate import validate_split_staging

    kwargs = dict(memory_limit_bytes=64 << 20, max_spill_bytes=32 << 20, spill_dir_name="sql-spill")
    kwargs.update(overrides)
    return validate_split_staging(
        backend, RUN, SOURCE, expected_source_records=records,
        expected_partitions={
            key: SimpleNamespace(rows=rows, file_count=files)
            for key, (rows, files) in partitions.items()
        },
        **kwargs,
    )


def test_duckdb_roundtrip_verifies_known_id_and_does_not_publish(backend, monkeypatch):
    row = bronze_row(1)
    assert row["source_event_id"] == "b275cc3e1fd59369adf26b216d0196140480d9a5c0ec5b25151a8c1bef346cf7"
    file = parquet(backend, DAY, [row])
    original = file.read_bytes()
    manifests = backend.data / "_manifests"
    manifests.mkdir()
    marker = manifests / "already-published"
    marker.write_bytes(b"unchanged")

    def unexpected(*args, **kwargs):
        pytest.fail("검증 함수가 publish를 호출했다")

    monkeypatch.setattr(backend, "publish", unexpected)
    result = gate(backend, 1, {DAY: (1, 1)})
    assert (result.source_records, result.bronze_rows, result.quarantine_rows) == (1, 1, 0)
    assert (result.partitions[DAY].rows, result.partitions[DAY].file_count) == (1, 1)
    assert file.read_bytes() == original
    assert marker.read_bytes() == b"unchanged"
    assert list(manifests.iterdir()) == [marker]
    assert sorted(path.name for path in (backend.data / "_staging" / RUN).iterdir()) == [BRONZE]


def quarantine_row(number):
    return {
        "source_file_id": SOURCE,
        "source_record_no": number,
        "source_event_id": hashlib.sha256(f"{SOURCE}:{number}".encode()).hexdigest(),
        "raw_fields": [],
        "field_count": 0,
        "reason_code": "column_count_mismatch",
        "detected_stage": "bronze_split",
        "run_id": RUN,
    }


def test_aggregates_all_files_dates_and_quarantine(backend):
    parquet(backend, DAY, [bronze_row(1)])
    parquet(backend, DAY, [bronze_row(3)], name="part-1.parquet")
    parquet(backend, OTHER_DAY, [bronze_row(4, date(2020, 2, 1))])
    parquet(backend, REJECTED, [quarantine_row(2)], schema=QUARANTINE_SCHEMA)
    result = gate(backend, 4, {DAY: (2, 2), OTHER_DAY: (1, 1), REJECTED: (1, 1)}, max_spill_bytes=0)
    assert (result.source_records, result.bronze_rows, result.quarantine_rows) == (4, 3, 1)


@pytest.mark.parametrize(
    ("records", "change", "message"),
    [
        ((1, 1), {}, "source_record_no"),
        ((1, 3), {}, "source_record_no"),
        ((0, 2), {}, "source_record_no"),
        ((1, 2), {"source_event_id": "0" * 64}, "source_event_id"),
        ((1, 2), {"source_event_id": "b275cc3e1fd59369adf26b216d0196140480d9a5c0ec5b25151a8c1bef346cf7"},
         "source_event_id"),
        ((1, 2), {"source_file_id": "b" * 64}, "source_file_id"),
    ],
    ids=["duplicate-number", "gap", "zero", "wrong-id", "duplicate-id", "wrong-source"],
)
def test_rejects_global_identity_violations_across_datasets(backend, records, change, message):
    parquet(backend, DAY, [bronze_row(records[0])])
    row = quarantine_row(records[1])
    row.update(change)
    parquet(backend, REJECTED, [row], schema=QUARANTINE_SCHEMA)
    with pytest.raises(ValueError, match=message):
        gate(backend, 2, {DAY: (1, 1), REJECTED: (1, 1)})
    assert not (backend.data / "_manifests").exists()


def test_rejects_matching_global_sum_with_wrong_partition_counts(backend):
    parquet(backend, DAY, [bronze_row(1), bronze_row(2)])
    parquet(backend, REJECTED, [quarantine_row(3)], schema=QUARANTINE_SCHEMA)
    with pytest.raises(ValueError, match="파티션별"):
        gate(backend, 3, {DAY: (1, 1), REJECTED: (2, 1)})


def test_rejects_matching_partition_counts_with_missing_source_rows(backend):
    parquet(backend, DAY, [bronze_row(1)])
    with pytest.raises(ValueError, match="합계"):
        gate(backend, 2, {DAY: (1, 1)})


def test_empty_is_valid_only_for_zero_expected_rows_and_no_output(backend):
    result = gate(backend, 0, {})
    assert (result.source_records, result.bronze_rows, result.quarantine_rows, result.partitions) == (0, 0, 0, {})
    assert not backend.data.exists()
    with pytest.raises(ValueError, match="합계"):
        gate(backend, 1, {})
    parquet(backend, DAY, [bronze_row(1)])
    with pytest.raises(ValueError, match="partitions"):
        gate(backend, 0, {})


@pytest.mark.parametrize("damage", ["int32", "nullable", "order", "element-nullable"])
def test_each_parquet_file_must_match_v13_physical_schema(backend, damage):
    if damage == "element-nullable":
        schema = QUARANTINE_SCHEMA.set(
            3, pa.field("raw_fields", pa.list_(pa.string()), nullable=False),
        )
        key, row = REJECTED, quarantine_row(1)
    else:
        schema = BRONZE_SCHEMA
        if damage == "int32":
            schema = schema.set(10, pa.field("source_record_no", pa.int32(), nullable=False))
        elif damage == "nullable":
            schema = schema.set(11, pa.field("source_event_id", pa.string(), nullable=True))
        else:
            schema = pa.schema([schema.field(1), schema.field(0), *list(schema)[2:]])
        key, row = DAY, bronze_row(1)
    parquet(backend, key, [row], schema=schema)
    with pytest.raises(ValueError, match="스키마"):
        gate(backend, 1, {key: (1, 1)})


def test_bronze_date_is_read_from_file_and_must_match_partition(backend):
    parquet(backend, DAY, [bronze_row(1, date(2020, 1, 2))])
    with pytest.raises(ValueError, match="파티션 값"):
        gate(backend, 1, {DAY: (1, 1)})


@pytest.mark.parametrize(
    "change",
    [{"field_count": 1}, {"reason_code": "invalid"}, {"detected_stage": "other"}, {"run_id": "other"}],
    ids=["field-count", "reason", "stage", "run"],
)
def test_quarantine_fields_match_the_run_and_contract(backend, change):
    row = quarantine_row(1)
    row.update(change)
    parquet(backend, REJECTED, [row], schema=QUARANTINE_SCHEMA)
    with pytest.raises(ValueError, match="파티션 값"):
        gate(backend, 1, {REJECTED: (1, 1)})


def test_empty_run_rejects_unsafe_spill_name(backend):
    with pytest.raises(ValueError, match="staging 경로 이름"):
        gate(backend, 0, {}, spill_dir_name="../elsewhere")
    assert not backend.data.exists()


@pytest.mark.parametrize(
    ("argument", "value"),
    [("memory_limit_bytes", 0), ("memory_limit_bytes", True), ("max_spill_bytes", -1)],
)
def test_limits_are_explicit_and_validated_even_when_empty(backend, argument, value):
    with pytest.raises(ValueError, match=argument):
        gate(backend, 0, {}, **{argument: value})


def test_duckdb_limits_and_run_specific_spill_are_used_and_temp_is_removed(tmp_path, monkeypatch):
    from pathlib import Path

    from ingest import split_gate

    backend = LocalBackend(tmp_path / "lake'quoted", policy=DatasetPolicy("real"))
    parquet(backend, DAY, [bronze_row(1)])
    connect = split_gate.duckdb.connect
    directories = []

    def checked_connect(database, *, config):
        assert database == ":memory:"
        spill = Path(config["temp_directory"])
        assert spill.parent == backend.data / "_staging" / RUN
        assert spill.name.startswith("custom-") and spill.is_dir()
        assert config["memory_limit"] == "67108864B"
        assert config["max_temp_directory_size"] == "4096B"
        directories.append(spill)
        return connect(database, config=config)

    monkeypatch.setattr(split_gate.duckdb, "connect", checked_connect)
    assert gate(backend, 1, {DAY: (1, 1)}, spill_dir_name="custom", max_spill_bytes=4096).bronze_rows == 1
    assert len(directories) == 1 and not directories[0].exists()


def test_fails_if_staging_inventory_changes_after_sql(backend, monkeypatch):
    from ingest import split_gate

    path = parquet(backend, DAY, [bronze_row(1)])
    list_files = split_gate.list_staging_parquets
    scanned_bronze = 0

    def remove_after_sql(lake, run_id, dataset, expected, **kwargs):
        nonlocal scanned_bronze
        if dataset == BRONZE:
            scanned_bronze += 1
            if scanned_bronze == 2:
                path.unlink()
        return list_files(lake, run_id, dataset, expected, **kwargs)

    monkeypatch.setattr(split_gate, "list_staging_parquets", remove_after_sql)
    with pytest.raises(ValueError, match="file_count"):
        gate(backend, 1, {DAY: (1, 1)})
    assert scanned_bronze == 2
    assert [entry.name for entry in (backend.data / "_staging" / RUN).iterdir()] == [BRONZE]


@pytest.mark.parametrize("field", ["source_file_id", "source_record_no", "source_event_id"])
def test_rejects_actual_null_identifier_values(backend, field):
    row = bronze_row(1)
    row[field] = None
    field_index = BRONZE_SCHEMA.get_field_index(field)
    schema = BRONZE_SCHEMA.set(field_index, BRONZE_SCHEMA.field(field_index).with_nullable(True))
    parquet(backend, DAY, [row], schema=schema)
    with pytest.raises(ValueError, match="스키마"):
        gate(backend, 1, {DAY: (1, 1)})


def test_invalid_source_digest_is_rejected_without_accessing_staging(backend):
    from ingest.split_gate import validate_split_staging

    with pytest.raises(ValueError, match="source_file_id"):
        validate_split_staging(
            backend, RUN, "A" * 64, expected_source_records=0, expected_partitions={},
            memory_limit_bytes=64 << 20, max_spill_bytes=0, spill_dir_name="sql-spill",
        )
    assert not backend.data.exists()


@pytest.mark.parametrize(
    "extra_partition", ["source_file_id=" + "b" * 64, "event_date=2020-02-01"],
    ids=["other-source", "unknown-date"],
)
def test_gate_rejects_unexpected_partitions_in_addition_to_current_intermediate(backend, extra_partition):
    parquet(backend, DAY, [bronze_row(1)])
    middle = backend.staging_dir(BRONZE, f"source_file_id={SOURCE}", RUN)
    (middle / "part-000000.parquet").write_bytes(b"preserved")
    backend.staging_dir(BRONZE, extra_partition, RUN)
    with pytest.raises(ValueError, match="partitions"):
        gate(backend, 1, {DAY: (1, 1)})


def test_extra_final_file_is_rejected_even_with_current_intermediate(backend):
    parquet(backend, DAY, [bronze_row(1)])
    parquet(backend, DAY, [bronze_row(2)], name="extra.parquet")
    middle = backend.staging_dir(BRONZE, f"source_file_id={SOURCE}", RUN)
    (middle / "part-000000.parquet").write_bytes(b"preserved")
    with pytest.raises(ValueError, match="file_count"):
        gate(backend, 1, {DAY: (1, 1)})

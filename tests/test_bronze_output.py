"""staging Parquet의 값·스키마와 출력 제한을 임시 입력으로 검증한다."""
from datetime import date

import pyarrow.parquet as pq
import pytest

from ingest.identity import source_event_id
from ingest.records import CSVRecord
from lake_io import DatasetPolicy, LocalBackend


FILE_ID = "a" * 64
RUN = "bronze-test"
BRONZE = "bronze_real"
QUARANTINE = "quarantine_bronze_split"
ORIGINAL = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)
D1 = "2020-01-31 23:59:59 UTC"
D2 = "2020-02-01 00:00:00 UTC"


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "storage", policy=DatasetPolicy("real"))


def record(number, event_time=D1, *, fields=None):
    if fields is None:
        fields = [event_time, " view ", "0007", "0042", "", ' 한글 "상표"\r\n 다음 줄 ', "01.20", "00010", ""]
    return CSVRecord(FILE_ID, number, source_event_id(FILE_ID, number), fields)


def write(backend, records, **overrides):
    from ingest.bronze_output import write_bronze_staging

    limits = {"batch_rows": 2, "max_output_bytes": 10**8, "min_free_bytes": 0}
    limits.update(overrides)
    return write_bronze_staging(backend, RUN, FILE_ID, records, **limits)


def parquet_files(backend, dataset, partition):
    return sorted((backend.data / "_staging" / RUN / dataset / partition).glob("*.parquet"))


def read_rows(files):
    # hive 파티션 추론을 거치지 않고 파일의 실제 날짜 열을 읽는다.
    return [row for path in files for row in pq.ParquetFile(path).read().to_pylist()]


def test_multiple_dates_and_batches_keep_values_and_partition_counts(backend, monkeypatch):
    def unexpected_publish(*args, **kwargs):
        pytest.fail("staging writer가 게시를 호출했다")

    monkeypatch.setattr(backend, "publish", unexpected_publish)
    rows = [record(1), record(2, D2), record(3)]
    result = write(backend, iter(rows))
    assert (result.input_rows, result.bronze_rows, result.quarantine_rows) == (3, 3, 0)
    january = (BRONZE, "event_date=2020-01-31")
    february = (BRONZE, "event_date=2020-02-01")
    assert set(result.partitions) == {january, february}
    stats = result.partitions[january], result.partitions[february]
    assert [(item.rows, item.file_count) for item in stats] == [(2, 2), (1, 1)]
    for key, originals, event_date in ((january, rows[::2], date(2020, 1, 31)), (february, rows[1:2], date(2020, 2, 1))):
        values = read_rows(parquet_files(backend, *key))
        assert [[row[name] for name in ORIGINAL] for row in values] == [row.fields for row in originals]
        assert [row["source_record_no"] for row in values] == [row.source_record_no for row in originals]
        assert [row["source_event_id"] for row in values] == [row.source_event_id for row in originals]
        assert all(row["source_file_id"] == FILE_ID and row["event_date"] == event_date for row in values)
    assert not (backend.data / "_manifests").exists()


def test_all_quarantined_keep_raw_fields_and_reason_precedence(backend):
    normal = record(1).fields
    fields = [
        [],
        ["", *normal[1:], "extra field"],
        ["", *normal[1:]],
        ["２０２０-01-31 23:59:59 UTC", *normal[1:]],
        [D1 + "\n", *normal[1:]],
    ]
    rows = [record(number, fields=original) for number, original in enumerate(fields, 1)]

    result = write(backend, rows)

    assert (result.input_rows, result.bronze_rows, result.quarantine_rows) == (5, 0, 5)
    key = QUARANTINE, f"source_file_id={FILE_ID}"
    assert (result.partitions[key].rows, result.partitions[key].file_count) == (5, 3)
    actual = read_rows(parquet_files(backend, *key))
    reasons = ["column_count_mismatch", "column_count_mismatch", "event_time_missing",
               "event_time_unparseable", "event_time_unparseable"]
    assert actual == [
        {
            "source_file_id": FILE_ID,
            "source_record_no": row.source_record_no,
            "source_event_id": row.source_event_id,
            "raw_fields": row.fields,
            "field_count": len(row.fields),
            "reason_code": reason,
            "detected_stage": "bronze_split",
            "run_id": RUN,
        }
        for row, reason in zip(rows, reasons, strict=True)
    ]


@pytest.mark.parametrize(
    ("attribute", "value", "message"),
    [
        ("source_record_no", 2, "source_record_no"),
        ("source_record_no", True, "source_record_no"),
        ("source_file_id", "b" * 64, "source_file_id"),
        ("source_event_id", "0" * 64, "source_event_id"),
        ("fields", ("a", "b"), "fields"),
        ("fields", [None], "fields"),
    ],
)
def test_bad_records_fail_before_the_batch_is_written(backend, attribute, value, message):
    invalid = record(1)
    setattr(invalid, attribute, value)
    with pytest.raises(ValueError, match=message):
        write(backend, [invalid])
    assert not backend.data.exists()


def test_invalid_source_id_is_rejected_even_with_no_records(backend):
    from ingest.bronze_output import write_bronze_staging

    with pytest.raises(ValueError, match="source_file_id"):
        write_bronze_staging(
            backend, RUN, "A" * 64, (), batch_rows=2, max_output_bytes=10**8, min_free_bytes=0,
        )
    assert not backend.data.exists()


@pytest.mark.parametrize("batch_rows", [False, 0, -1, 2.5])
def test_invalid_batch_rows_is_rejected_before_consumption(backend, batch_rows):
    with pytest.raises(ValueError, match="batch_rows"):
        write(backend, (), batch_rows=batch_rows)
    assert not backend.data.exists()


def test_run_budget_accumulates_across_dates_and_intermediate_files(backend, tmp_path):
    from lake_io.staging_stats import measure_run_staging

    rows = [record(1), record(2, D2)]
    probe = LocalBackend(tmp_path / "probe", policy=DatasetPolicy("real"))
    write(probe, rows)
    parquet_bytes = measure_run_staging(probe, RUN).output_bytes
    intermediate = backend.data / "_staging" / RUN / "intermediate"
    intermediate.mkdir(parents=True)
    existing = intermediate / "records.parquet"
    existing.write_bytes(b"12345")

    with pytest.raises(ValueError, match="출력량"):
        write(backend, rows, max_output_bytes=parquet_bytes + 4)

    assert existing.read_bytes() == b"12345"
    assert len(parquet_files(backend, BRONZE, "event_date=2020-01-31")) == 1
    assert len(parquet_files(backend, BRONZE, "event_date=2020-02-01")) == 1
    assert not (backend.data / "_manifests").exists()


def test_not_enough_free_disk_is_rejected_before_consuming_records(backend, monkeypatch):
    from types import SimpleNamespace
    from lake_io import staging_stats

    monkeypatch.setattr(staging_stats.shutil, "disk_usage", lambda _: SimpleNamespace(free=10))

    def records():
        pytest.fail("쓰기 전 디스크 한도를 넘긴 입력을 소비했다")
        yield

    with pytest.raises(ValueError, match="가용 디스크"):
        write(backend, records(), min_free_bytes=11)
    assert not backend.data.exists()


def test_free_disk_is_measured_after_a_file_is_written(backend, monkeypatch):
    from types import SimpleNamespace
    from lake_io import staging_stats

    def free_space(_):
        files = parquet_files(backend, BRONZE, "event_date=2020-01-31")
        return SimpleNamespace(free=2 if files else 10)

    monkeypatch.setattr(staging_stats.shutil, "disk_usage", free_space)
    with pytest.raises(ValueError, match="가용 디스크"):
        write(backend, [record(1)], min_free_bytes=3)
    assert read_rows(parquet_files(backend, BRONZE, "event_date=2020-01-31"))[0]["source_record_no"] == 1


def test_final_check_counts_staging_files_appearing_when_input_ends(backend):
    def records():
        path = backend.data / "_staging" / RUN / "intermediate"
        path.mkdir(parents=True)
        (path / "late-output").write_bytes(b"123")
        yield from ()

    with pytest.raises(ValueError, match="출력량"):
        write(backend, records(), max_output_bytes=2)


@pytest.mark.parametrize(
    ("field", "value"), [("max_output_bytes", True), ("max_output_bytes", 0), ("min_free_bytes", -1)],
)
def test_budget_limits_must_be_explicit_integers(backend, field, value):
    with pytest.raises(ValueError, match=field):
        write(backend, (), **{field: value})


@pytest.mark.parametrize("mismatch", ["order", "nullability", "metadata"])
def test_arrow_schema_mismatch_stops_before_creating_file(backend, monkeypatch, mismatch):
    from types import SimpleNamespace

    from ingest import bronze_output

    from_pylist = bronze_output.pa.Table.from_pylist

    def wrong_table(rows, *, schema):
        table = from_pylist(rows, schema=schema)
        if mismatch == "order":
            return table.select(list(reversed(table.column_names)))
        if mismatch == "nullability":
            return table.cast(schema.set(0, schema.field(0).with_nullable(True)))
        return table.replace_schema_metadata({b"unexpected": b"schema metadata"})

    monkeypatch.setattr(bronze_output, "pa", SimpleNamespace(Table=SimpleNamespace(from_pylist=wrong_table)))
    with pytest.raises(ValueError, match="schema"):
        write(backend, [record(1)])
    assert not backend.data.exists()


def test_parquet_physical_types_and_required_definition_levels(backend):
    write(backend, [record(1), record(2, fields=[])])
    bronze = pq.ParquetFile(parquet_files(backend, BRONZE, "event_date=2020-01-31")[0])
    quarantine = pq.ParquetFile(parquet_files(backend, QUARANTINE, f"source_file_id={FILE_ID}")[0])

    # Arrow 역변환의 nullable 메타데이터 대신 파일 정의·반복 수준을 확인한다.
    expected_bronze = [
        *((name, "BYTE_ARRAY", "STRING", 0, 0) for name in ORIGINAL),
        ("source_file_id", "BYTE_ARRAY", "STRING", 0, 0),
        ("source_record_no", "INT64", "NONE", 0, 0),
        ("source_event_id", "BYTE_ARRAY", "STRING", 0, 0),
        ("event_date", "INT32", "DATE", 0, 0),
    ]
    expected_quarantine = [
        *expected_bronze[9:12],
        ("raw_fields.list.element", "BYTE_ARRAY", "STRING", 1, 1),
        ("field_count", "INT64", "NONE", 0, 0),
        *((name, "BYTE_ARRAY", "STRING", 0, 0) for name in ("reason_code", "detected_stage", "run_id")),
    ]
    for parquet, expected in ((bronze, expected_bronze), (quarantine, expected_quarantine)):
        columns = (parquet.schema.column(index) for index in range(len(parquet.schema)))
        assert [
            (column.path, column.physical_type, column.logical_type.type,
             column.max_definition_level, column.max_repetition_level)
            for column in columns
        ] == expected


def test_parquet_values_contain_no_nulls_and_keep_empty_field_strings(backend):
    fields = record(1).fields
    fields[5] = ""
    write(backend, [record(1, fields=fields), record(2, fields=[]), record(3, fields=["", " "])])
    bronze = read_rows(parquet_files(backend, BRONZE, "event_date=2020-01-31"))
    quarantine = read_rows(parquet_files(backend, QUARANTINE, f"source_file_id={FILE_ID}"))
    assert bronze[0]["brand"] == bronze[0]["category_code"] == ""
    assert [row["raw_fields"] for row in quarantine] == [[], ["", " "]]
    assert all(value is not None for row in bronze + quarantine for value in row.values())
    assert all(value is not None for row in quarantine for value in row["raw_fields"])


def test_date_boundaries_keep_year_one_and_9999_partitions(backend):
    values = ("0001-01-01 00:00:00 UTC", "9999-12-31 23:59:59 UTC")
    write(backend, [record(index, value) for index, value in enumerate(values, 1)])
    for value in values:
        day = value[:10]
        actual = read_rows(parquet_files(backend, BRONZE, f"event_date={day}"))
        assert [row["event_date"] for row in actual] == [date.fromisoformat(day)]


def test_empty_input_has_no_outputs_or_staging_directories(backend):
    result = write(backend, ())
    assert (result.input_rows, result.bronze_rows, result.quarantine_rows, result.partitions) == (0, 0, 0, {})
    assert not backend.data.exists()


def test_existing_parquet_filename_is_never_overwritten(backend):
    directory = backend.staging_dir(BRONZE, "event_date=2020-01-31", RUN)
    existing = directory / "part-000000.parquet"
    existing.write_bytes(b"keep existing file")
    with pytest.raises(FileExistsError):
        write(backend, [record(1)])
    assert existing.read_bytes() == b"keep existing file"
    assert list(directory.iterdir()) == [existing]


def test_previous_batch_is_written_before_new_input_and_preserved_on_failure(backend):
    def records():
        yield record(1)
        yield record(2, D2)
        assert len(parquet_files(backend, BRONZE, "event_date=2020-01-31")) == 1
        assert len(parquet_files(backend, BRONZE, "event_date=2020-02-01")) == 1
        yield record(4)

    with pytest.raises(ValueError, match="source_record_no"):
        write(backend, records())
    assert [row["source_record_no"] for row in read_rows(parquet_files(backend, BRONZE, "event_date=2020-01-31"))] == [1]
    assert [row["source_record_no"] for row in read_rows(parquet_files(backend, BRONZE, "event_date=2020-02-01"))] == [2]

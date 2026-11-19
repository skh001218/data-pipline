import shutil
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest.identity import source_event_id
from ingest.intermediate import stage_records
from ingest.records import CSVRecord
from lake_io import LocalBackend
from lake_io.policy import DatasetPolicy


FILE_ID = "a" * 64
PARTITION = f"source_file_id={FILE_ID}"
RUN_ID = "fixture-run"
LIMITS = {"batch_rows": 2, "max_output_bytes": 1_000_000, "min_free_bytes": 0}
RAW_FIELDS = [
    ["2020-01-01 00:00:00 UTC", "view", "0007", "0042", "", "한글\r\n브랜드",
     "0012.3400", "00010", "session"],
    ["2020-01-01 00:00:00 UTC", "view", "0007", "0042", "", "한글\r\n브랜드",
     "0012.3400", "00010", "session"],
    ["", "short row"],
    [],
    ["빈 값 다음", ""],
]


@pytest.fixture
def backend(tmp_path, monkeypatch):
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))
    publish = Mock(side_effect=AssertionError("중간 writer가 publish를 호출했다"))
    monkeypatch.setattr(backend, "publish", publish)
    yield backend
    publish.assert_not_called()


def make_record(number, fields=None):
    return CSVRecord(
        FILE_ID, number, source_event_id(FILE_ID, number), ["0007"] if fields is None else fields
    )


def write_records(backend, records, **overrides):
    return stage_records(backend, RUN_ID, FILE_ID, records, **(LIMITS | overrides))


def test_writes_bounded_batches_and_round_trips_every_field(backend):
    stage = backend.staging_dir("bronze_real", PARTITION, RUN_ID)

    def records():
        for number, fields in enumerate(RAW_FIELDS, 1):
            # 다음 레코드를 요청하기 전에 꽉 찬 직전 배치가 기록돼야 한다.
            if number in (3, 5):
                assert len(list(stage.iterdir())) == (number - 1) // 2
            yield make_record(number, fields.copy())

    result = write_records(backend, records())
    assert (result.row_count, result.file_count) == (5, 3)
    paths = sorted(stage.iterdir())
    assert len(paths) == 3
    assert all(path.suffix == ".parquet" for path in paths)
    schemas = []
    chunk_counts = []
    rows = []
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            table = parquet.read()
        schemas.append(table.schema)
        chunk_counts.append(table.num_rows)
        rows.extend(table.to_pylist())

    expected_schema = pa.schema([
        pa.field("source_file_id", pa.string(), nullable=False),
        pa.field("source_record_no", pa.int64(), nullable=False),
        pa.field("source_event_id", pa.string(), nullable=False),
        pa.field("raw_fields", pa.list_(pa.field("element", pa.string(), nullable=False)), nullable=False),
    ])
    assert all(schema.equals(expected_schema) for schema in schemas)
    assert chunk_counts == [2, 2, 1]
    assert sum(chunk_counts) == result.row_count
    assert [row["raw_fields"] for row in rows] == RAW_FIELDS
    assert [row["source_record_no"] for row in rows] == [1, 2, 3, 4, 5]
    assert [row["source_file_id"] for row in rows] == [FILE_ID] * 5
    assert [row["source_event_id"] for row in rows] == [
        source_event_id(FILE_ID, number) for number in range(1, 6)
    ]
    assert rows[0]["raw_fields"] == rows[1]["raw_fields"]
    assert rows[0]["source_event_id"] != rows[1]["source_event_id"]


def test_empty_input_produces_zero_rows_and_zero_files(backend):
    result = write_records(backend, iter(()))

    assert (result.row_count, result.file_count) == (0, 0)
    assert list(backend.staging_dir("bronze_real", PARTITION, RUN_ID).iterdir()) == []


def test_buffers_field_values_before_iterator_reuses_list(backend):
    fields = ["first"]

    def records():
        yield make_record(1, fields)
        fields[0] = "second"
        yield make_record(2, fields)

    write_records(backend, records())
    stage = backend.staging_dir("bronze_real", PARTITION, RUN_ID)
    with pq.ParquetFile(next(stage.iterdir())) as parquet:
        assert parquet.read()["raw_fields"].to_pylist() == [["first"], ["second"]]


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("batch_rows", True), ("batch_rows", 1.5), ("batch_rows", 0),
        ("max_output_bytes", True), ("max_output_bytes", "5"), ("max_output_bytes", 0),
        ("min_free_bytes", False), ("min_free_bytes", 1.5), ("min_free_bytes", -1),
    ],
)
def test_options_require_builtin_integer_and_valid_range(backend, argument, value):
    with pytest.raises(ValueError, match=argument):
        write_records(backend, [], **{argument: value})

    assert not backend.data.exists()


@pytest.mark.parametrize("argument", LIMITS)
def test_options_have_no_defaults(backend, argument):
    options = {key: value for key, value in LIMITS.items() if key != argument}

    with pytest.raises(TypeError, match=argument):
        stage_records(backend, RUN_ID, FILE_ID, [], **options)


def test_validates_source_hash_even_for_empty_input(backend):
    with pytest.raises(ValueError, match="source_file_id"):
        stage_records(backend, RUN_ID, "A" * 64, [], **LIMITS)

    assert not backend.data.exists()


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"source_file_id": "b" * 64}, "source_file_id"),
        ({"source_record_no": 2}, "source_record_no"),
        ({"source_record_no": True}, "source_record_no"),
        ({"source_record_no": 1.0}, "source_record_no"),
        ({"source_event_id": "b" * 64}, "source_event_id"),
        ({"fields": ["field", None]}, "fields"),
        ({"fields": "field"}, "fields"),
    ],
)
def test_rejects_malformed_csv_record(backend, changes, match):
    record = make_record(1)
    for key, value in changes.items():
        setattr(record, key, value)

    with pytest.raises(ValueError, match=match):
        write_records(backend, [record])

    assert list(backend.staging_dir("bronze_real", PARTITION, RUN_ID).iterdir()) == []


def test_rejects_other_record_types_and_non_iterable_input(backend):
    with pytest.raises(TypeError):
        write_records(backend, [object()])
    with pytest.raises(TypeError):
        write_records(backend, None)


def test_numbering_continues_across_chunks(backend):
    with pytest.raises(ValueError, match="source_record_no"):
        write_records(backend, [make_record(1), make_record(3)], batch_rows=1)

    assert len(list(backend.staging_dir("bronze_real", PARTITION, RUN_ID).iterdir())) == 1


def test_stream_error_propagates_and_completed_chunk_stays(backend):
    failure = RuntimeError("fixture iterator failed")

    def broken_records():
        yield make_record(1)
        yield make_record(2)
        yield make_record(3)
        raise failure

    with pytest.raises(RuntimeError) as caught:
        write_records(backend, broken_records())

    assert caught.value is failure
    stage = backend.staging_dir("bronze_real", PARTITION, RUN_ID)
    paths = list(stage.iterdir())
    assert len(paths) == 1
    with pq.ParquetFile(paths[0]) as parquet:
        assert parquet.read()["source_record_no"].to_pylist() == [1, 2]


def test_existing_chunk_is_not_overwritten(backend):
    write_records(backend, [make_record(1)])
    stage = backend.staging_dir("bronze_real", PARTITION, RUN_ID)
    chunk = next(stage.iterdir())
    original = chunk.read_bytes()

    with pytest.raises(FileExistsError):
        write_records(backend, [make_record(1, ["replacement"])])

    assert list(stage.iterdir()) == [chunk]
    assert chunk.read_bytes() == original


def test_output_limit_counts_existing_bytes_before_input_is_read(backend):
    stage = backend.staging_dir("bronze_real", PARTITION, RUN_ID)
    existing = stage / "retained.txt"
    existing.write_bytes(b"old fixture")

    def untouched():
        pytest.fail("예산 검사 전에 iterator를 소비했다")
        yield

    with pytest.raises(ValueError, match="출력량"):
        write_records(backend, untouched(), max_output_bytes=1)

    assert list(stage.iterdir()) == [existing]
    assert existing.read_bytes() == b"old fixture"


def test_output_limit_uses_actual_parquet_bytes_and_preserves_chunk(backend):
    with pytest.raises(ValueError, match="출력량"):
        write_records(backend, [make_record(1)], batch_rows=1, max_output_bytes=1)

    paths = list(backend.staging_dir("bronze_real", PARTITION, RUN_ID).iterdir())
    assert len(paths) == 1
    assert paths[0].stat().st_size > 1


@pytest.mark.parametrize(
    ("availability", "files"),
    [([0], 0), ([100, 0], 0), ([100, 100, 0], 1), ([100, 100, 100, 0], 1)],
    ids=["initial", "before-chunk", "after-chunk", "before-return"],
)
def test_checks_free_disk_at_each_boundary(backend, monkeypatch, availability, files):
    free_bytes = iter(availability)
    stage = backend.staging_dir("bronze_real", PARTITION, RUN_ID)

    def disk_usage(path):
        assert path == stage
        return SimpleNamespace(free=next(free_bytes))

    monkeypatch.setattr(shutil, "disk_usage", disk_usage)

    with pytest.raises(ValueError, match="가용 디스크"):
        write_records(backend, [make_record(1)], min_free_bytes=100)

    assert list(free_bytes) == []
    assert len(list(stage.iterdir())) == files

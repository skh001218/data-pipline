import csv
import gzip
import io
import shutil
import struct
import zipfile
from contextlib import ExitStack, closing
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from _locks import HeldLock
from ingest.archive import open_zip_csv
from ingest.gzip_archive import open_gzip_csv
from ingest.intermediate import stage_records
from ingest.records import iter_csv_records
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import RawIntegrityError, open_raw_container


HEADER = (
    "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
).split(",")
DUPLICATE = [
    "2020-01-01 00:00:00 UTC", "view", "0007", "0042", "", "한글\r\n두 번째 줄",
    "0012.3400", "00010", "session",
]
EXPECTED_FIELDS = [
    DUPLICATE,
    DUPLICATE.copy(),
    ["", "열이 적은 원문"],
    [*DUPLICATE, "추가 열"],
    ["2020-01-02 00:00:00 UTC", "cart", "0008", "0042", "books", "", "0.00", "00011", "abc"],
]
RUN_ID = "intermediate-fixture"
PUBLISHED_DATASET = "silver_events"
PUBLISHED_PARTITION = "event_date=2020-01-01"
PUBLISHED_VERSION = "prior-fixture"
PUBLISHED_BYTES = b"previous silver fixture\n"
LIMITS = {"batch_rows": 2, "max_output_bytes": 1_000_000, "min_free_bytes": 0}
SCHEMA = pa.schema([
    pa.field("source_file_id", pa.string(), nullable=False),
    pa.field("source_record_no", pa.int64(), nullable=False),
    pa.field("source_event_id", pa.string(), nullable=False),
    pa.field("raw_fields", pa.list_(pa.field("element", pa.string(), nullable=False)), nullable=False),
])


@pytest.fixture
def backend(tmp_path, monkeypatch):
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))
    stage = backend.staging_dir(PUBLISHED_DATASET, PUBLISHED_PARTITION, PUBLISHED_VERSION)
    (stage / "fixture.txt").write_bytes(PUBLISHED_BYTES)
    # 기존 포인터는 실제 backend 게시로 만들고 HeldLock은 시험에만 사용한다.
    with HeldLock(PUBLISHED_DATASET, PUBLISHED_PARTITION) as lock:
        original = backend.publish(PUBLISHED_DATASET, PUBLISHED_PARTITION, PUBLISHED_VERSION, lock=lock)
    pointer = backend.data / "_manifests" / PUBLISHED_DATASET / f"{PUBLISHED_PARTITION}.json"
    original_pointer = pointer.read_bytes()
    publish_spy = Mock(side_effect=AssertionError("중간 작업 중 게시 호출"))
    monkeypatch.setattr(backend, "publish", publish_spy)

    yield backend

    publish_spy.assert_not_called()
    assert pointer.read_bytes() == original_pointer
    current = backend.manifest(PUBLISHED_DATASET, PUBLISHED_PARTITION)
    assert current == original
    assert backend.list_versions(PUBLISHED_DATASET, PUBLISHED_PARTITION) == [PUBLISHED_VERSION]
    files = backend.files_of(current)
    assert [(path.name, path.read_bytes()) for path in files] == [("fixture.txt", PUBLISHED_BYTES)]


@pytest.fixture
def accepted():
    return Mock()


@pytest.fixture
def payload():
    text = io.StringIO(newline="")
    writer = csv.writer(text)
    writer.writerow(HEADER)
    writer.writerows(EXPECTED_FIELDS)
    return text.getvalue().encode("utf-8")


def ingest_fixture(backend, tmp_path, archive_type, payload, *, damage=None):
    if archive_type == "gzip":
        name = "fixture.csv.gz"
        data = bytearray(gzip.compress(payload, mtime=0))
        if damage == "crc":
            data[-8] ^= 1
        elif damage == "isize":
            data[-4] ^= 1
    else:
        name = "fixture.csv.zip"
        buffer = io.BytesIO()
        info = zipfile.ZipInfo("fixture.csv")
        info.compress_type = zipfile.ZIP_DEFLATED
        with zipfile.ZipFile(buffer, "w") as zipped:
            with zipped.open(info, "w", force_zip64=archive_type == "zip64") as member:
                member.write(payload)
        data = bytearray(buffer.getvalue())
        if archive_type == "zip64":
            # 작은 fixture에서도 로컬 멤버 헤더가 ZIP64 크기 표시를 쓰는지 확인한다.
            assert struct.unpack_from("<II", data, 18) == (0xFFFFFFFF, 0xFFFFFFFF)
        if damage == "crc":
            central_directory = data.rindex(b"PK\x01\x02")
            data[central_directory + 16] ^= 1

    # 손상 사례도 실제 저장한 압축 바이트의 해시로 raw 검사를 통과시킨다.
    digest = sha256(data).hexdigest()
    incoming = tmp_path / name
    incoming.write_bytes(data)
    stored = backend.ingest_raw(incoming, name, expected_sha256=digest)
    assert stored.read_bytes() == data
    return stored, digest


def stage_from_raw(backend, name, digest, accepted, *, before_raw_exit=None, **limits):
    with open_raw_container(backend, name, digest) as raw:
        with ExitStack() as archive:
            if name.endswith(".zip"):
                stream, _ = archive.enter_context(open_zip_csv(raw, max_uncompressed_bytes=65_536))
            else:
                stream = archive.enter_context(open_gzip_csv(raw, max_uncompressed_bytes=65_536))
            with closing(iter_csv_records(stream, digest)) as records:
                result = stage_records(backend, RUN_ID, digest, records, **(LIMITS | limits))
        assert stream.closed
        if before_raw_exit is not None:
            before_raw_exit(result)

    # 두 검증 context가 정상 종료한 뒤에만 시험의 중간 성공 신호를 보낸다.
    assert raw.closed
    accepted(result)
    return result


def intermediate_paths(backend, digest):
    partition = f"source_file_id={digest}"
    assert backend.manifest("bronze_real", partition) is None
    assert backend.list_versions("bronze_real", partition) == []
    stage = backend.data / "_staging" / RUN_ID / "bronze_real" / partition
    return sorted(stage.iterdir()) if stage.exists() else []


def read_chunks(paths):
    counts = []
    rows = []
    for path in paths:
        data = path.read_bytes()
        assert data[:4] == data[-4:] == b"PAR1"
        with pq.ParquetFile(io.BytesIO(data)) as parquet:
            table = parquet.read()
        assert table.schema.equals(SCHEMA)
        counts.append(table.num_rows)
        rows.extend(table.to_pylist())
    return counts, rows


def assert_round_trip(backend, digest, result):
    paths = intermediate_paths(backend, digest)
    assert all(path.suffix == ".parquet" for path in paths)
    counts, rows = read_chunks(paths)
    assert counts == [2, 2, 1]
    assert (result.row_count, result.file_count) == (sum(counts), len(paths)) == (5, 3)
    expected = [
        {
            "source_file_id": digest,
            "source_record_no": number,
            "source_event_id": sha256(f"{digest}:{number}".encode("utf-8")).hexdigest(),
            "raw_fields": fields,
        }
        for number, fields in enumerate(EXPECTED_FIELDS, start=1)
    ]
    assert rows == expected
    assert rows[0]["raw_fields"] == rows[1]["raw_fields"]
    assert rows[0]["source_event_id"] != rows[1]["source_event_id"]
    assert [len(row["raw_fields"]) for row in rows] == [9, 9, 2, 10, 9]


@pytest.mark.parametrize("archive_type", ["zip", "gzip", "zip64"])
def test_valid_archive_round_trips_after_context_exit(backend, tmp_path, payload, accepted, archive_type):
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload)

    result = stage_from_raw(backend, stored.name, digest, accepted)

    accepted.assert_called_once_with(result)
    assert_round_trip(backend, digest, result)


@pytest.mark.parametrize(
    ("archive_type", "damage", "error", "match"),
    [
        ("zip", "crc", zipfile.BadZipFile, "CRC"),
        ("gzip", "crc", ValueError, "invalid gzip member.*incorrect data check"),
        ("gzip", "isize", ValueError, "invalid gzip member.*incorrect length check"),
    ],
)
def test_bad_archive_trailer_rejects_staged_output(
    backend, tmp_path, payload, accepted, archive_type, damage, error, match
):
    # 끝 검증 전에 일부 배치를 기록할 수 있도록 마지막 합성 레코드만 길게 둔다.
    payload += b"extra," + b"x" * 24_576 + b"\r\n"
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload, damage=damage)

    with pytest.raises(error, match=match):
        stage_from_raw(backend, stored.name, digest, accepted)

    accepted.assert_not_called()
    counts, rows = read_chunks(intermediate_paths(backend, digest))
    assert counts and all(count == 2 for count in counts)
    assert rows[0]["raw_fields"] == DUPLICATE


@pytest.mark.parametrize("archive_type", ["zip", "gzip"])
@pytest.mark.parametrize(
    ("damage", "error", "match"),
    [
        ("header", ValueError, "CSV header does not match"),
        ("quote", csv.Error, "unexpected end of data"),
    ],
)
def test_invalid_csv_is_not_accepted(backend, tmp_path, payload, accepted, archive_type, damage, error, match):
    if damage == "header":
        payload = payload.replace(b"event_time,", b"wrong_header,", 1)
    else:
        payload += b'"unclosed'
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload)

    with pytest.raises(error, match=match):
        stage_from_raw(backend, stored.name, digest, accepted)

    accepted.assert_not_called()
    paths = intermediate_paths(backend, digest)
    if damage == "header":
        assert paths == []
    else:
        counts, _ = read_chunks(paths)
        assert counts == [2, 2]


@pytest.mark.parametrize("archive_type", ["zip", "gzip"])
def test_wrong_expected_raw_hash_fails_before_staging(backend, tmp_path, payload, accepted, archive_type):
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload)
    wrong_digest = "0" * 64
    assert wrong_digest != digest

    with pytest.raises(RawIntegrityError, match="SHA-256 불일치"):
        stage_from_raw(backend, stored.name, wrong_digest, accepted)

    accepted.assert_not_called()
    assert not (backend.data / "_staging" / RUN_ID).exists()
    assert intermediate_paths(backend, digest) == []


@pytest.mark.parametrize("archive_type", ["zip", "gzip"])
def test_raw_change_after_staging_fails_before_acceptance(backend, tmp_path, payload, accepted, archive_type):
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload)

    def change_before_raw_exit(result):
        assert_round_trip(backend, digest, result)
        # 변경은 검증 중인 임시 lake 파일에만 적용한다.
        with stored.open("r+b") as output:
            first_byte = output.read(1)
            output.seek(0)
            output.write(bytes([first_byte[0] ^ 1]))

    with pytest.raises(RawIntegrityError, match="SHA-256 불일치"):
        stage_from_raw(backend, stored.name, digest, accepted, before_raw_exit=change_before_raw_exit)

    accepted.assert_not_called()
    assert len(intermediate_paths(backend, digest)) == 3
    assert sha256(stored.read_bytes()).hexdigest() != digest


@pytest.mark.parametrize("archive_type", ["zip", "gzip"])
def test_output_budget_rejects_actual_parquet_bytes(backend, tmp_path, payload, accepted, archive_type):
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload)

    with pytest.raises(ValueError, match="출력량"):
        stage_from_raw(backend, stored.name, digest, accepted, max_output_bytes=1)

    accepted.assert_not_called()
    paths = intermediate_paths(backend, digest)
    counts, _ = read_chunks(paths)
    assert counts == [2]
    assert paths[0].stat().st_size > 1


@pytest.mark.parametrize("archive_type", ["zip", "gzip"])
def test_free_disk_budget_stops_before_first_chunk(backend, tmp_path, payload, accepted, archive_type, monkeypatch):
    stored, digest = ingest_fixture(backend, tmp_path, archive_type, payload)
    stage = backend.data / "_staging" / RUN_ID / "bronze_real" / f"source_file_id={digest}"

    def disk_usage(path):
        assert path == stage
        return SimpleNamespace(free=0)

    monkeypatch.setattr(shutil, "disk_usage", disk_usage)

    with pytest.raises(ValueError, match="가용 디스크"):
        stage_from_raw(backend, stored.name, digest, accepted, min_free_bytes=1)

    accepted.assert_not_called()
    assert stage.is_dir()
    assert intermediate_paths(backend, digest) == []

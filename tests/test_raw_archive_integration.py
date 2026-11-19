import csv
import gzip
import io
import zipfile
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from unittest.mock import Mock

import pytest

from _locks import HeldLock
from ingest.archive import open_zip_csv
from ingest.gzip_archive import open_gzip_csv
from ingest.records import iter_csv_records
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import RawIntegrityError, open_raw_container


DATASET = "silver_events"
PARTITION = "event_date=2020-01-01"
PREVIOUS = "previous"
CANDIDATE = "candidate"
FIXTURE_FILE = "fixture.txt"
CANDIDATE_CONTENT = b"synthetic publication marker\n"
HEADER = (
    "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
).split(",")
DUPLICATE = [
    "2020-01-01 00:00:01 UTC", "view", "0007", "0042", "", "한글\r\n둘째 줄",
    "0012.3400", "00010", "session-a",
]
EXPECTED_FIELDS = [
    DUPLICATE,
    DUPLICATE,
    [
        "2020-01-01 00:00:02 UTC", "cart", "0008", "0042", "books", "",
        "0.00", "00011", "session-b",
    ],
]


def publish_fixture(backend, run_id):
    with HeldLock(DATASET, PARTITION) as lock:
        return backend.publish(DATASET, PARTITION, run_id, lock=lock)


@pytest.fixture
def backend(lake):
    backend = LocalBackend(lake, policy=DatasetPolicy("real"))
    stage = backend.staging_dir(DATASET, PARTITION, PREVIOUS)
    (stage / FIXTURE_FILE).write_bytes(b"previous publication marker\n")
    publish_fixture(backend, PREVIOUS)
    return backend


@pytest.fixture
def candidate(backend):
    # 파싱 결과물 대신 게시 여부만 확인할 텍스트 파일을 미리 준비한다.
    stage = backend.staging_dir(DATASET, PARTITION, CANDIDATE)
    marker = stage / FIXTURE_FILE
    marker.write_bytes(CANDIDATE_CONTENT)
    return marker, Mock(wraps=lambda: publish_fixture(backend, CANDIDATE))


@pytest.fixture(params=("zip", "gzip"))
def archive_format(request):
    return request.param


@pytest.fixture
def csv_payload():
    text = io.StringIO(newline="")
    writer = csv.writer(text)
    writer.writerow(HEADER)
    writer.writerows(EXPECTED_FIELDS)
    return text.getvalue().encode("utf-8")


def ingest_container(backend, tmp_path, archive_format, payload, *, corrupt_crc=False):
    if archive_format == "gzip":
        name = "fixture.csv.gz"
        container = bytearray(gzip.compress(payload, mtime=0))
        if corrupt_crc:
            # 끝의 gzip 트레일러에서 CRC32만 바꾼다.
            container[-8] ^= 1
    else:
        name = "fixture.csv.zip"
        source = io.BytesIO()
        with zipfile.ZipFile(source, "w") as archive:
            archive.writestr(zipfile.ZipInfo("fixture.csv"), payload)
        container = bytearray(source.getvalue())
        if corrupt_crc:
            # ZIP 끝 중앙 디렉터리의 CRC32만 바꾸고 멤버 내용은 보존한다.
            central_directory = container.rindex(b"PK\x01\x02")
            container[central_directory + 16] ^= 1

    digest = sha256(container).hexdigest()
    incoming = tmp_path / name
    incoming.write_bytes(container)
    stored = backend.ingest_raw(incoming, name, expected_sha256=digest)
    assert stored.read_bytes() == container
    return stored, digest


def read_then_publish(backend, name, digest, publish, *, before_raw_exit=None):
    with open_raw_container(backend, name, digest) as raw:
        with ExitStack() as archive:
            # 바이트 한도는 이 합성 fixture의 시험값이다.
            if name.endswith(".zip"):
                stream, _ = archive.enter_context(open_zip_csv(raw, max_uncompressed_bytes=4096))
            else:
                stream = archive.enter_context(open_gzip_csv(raw, max_uncompressed_bytes=4096))
            with closing(iter_csv_records(stream, digest)) as records:
                rows = list(records)
        assert stream.closed
        if before_raw_exit is not None:
            before_raw_exit(rows)

    # CSV, 압축, raw가 모두 정상 종료한 경로에서만 게시 함수를 호출한다.
    assert raw.closed
    publish()
    return rows


def assert_records(rows, digest):
    assert [row.fields for row in rows] == EXPECTED_FIELDS
    numbers = list(range(1, len(EXPECTED_FIELDS) + 1))
    assert [row.source_record_no for row in rows] == numbers
    assert [row.source_file_id for row in rows] == [digest] * len(numbers)
    expected_ids = [sha256(f"{digest}:{number}".encode("utf-8")).hexdigest() for number in numbers]
    assert [row.source_event_id for row in rows] == expected_ids
    assert rows[0].fields == rows[1].fields
    assert rows[0].source_event_id != rows[1].source_event_id


@contextmanager
def assert_candidate_rejected(backend, candidate, error, match):
    marker, publish = candidate
    pointer = backend.data / "_manifests" / DATASET / f"{PARTITION}.json"
    before = pointer.read_bytes()
    with pytest.raises(error, match=match):
        yield publish

    publish.assert_not_called()
    assert pointer.read_bytes() == before
    assert backend.manifest(DATASET, PARTITION).version == PREVIOUS
    assert list(marker.parent.iterdir()) == [marker]
    assert marker.read_bytes() == CANDIDATE_CONTENT
    assert backend.list_versions(DATASET, PARTITION) == [PREVIOUS]
    assert not (backend.data / DATASET / PARTITION / f"v={CANDIDATE}").exists()


def test_reads_all_records_and_publishes_after_context_exit(
    backend, candidate, tmp_path, archive_format, csv_payload
):
    marker, publish = candidate
    stored, digest = ingest_container(backend, tmp_path, archive_format, csv_payload)

    rows = read_then_publish(backend, stored.name, digest, publish)

    assert_records(rows, digest)
    publish.assert_called_once_with()
    assert not marker.parent.exists()
    manifest = backend.manifest(DATASET, PARTITION)
    assert manifest.version == CANDIDATE
    files = backend.files_of(manifest)
    assert [file.name for file in files] == [FIXTURE_FILE]
    assert files[0].read_bytes() == CANDIDATE_CONTENT


def test_archived_crc_damage_keeps_previous_pointer(
    backend, candidate, tmp_path, archive_format, csv_payload
):
    stored, digest = ingest_container(backend, tmp_path, archive_format, csv_payload, corrupt_crc=True)
    if archive_format == "zip":
        error, match = zipfile.BadZipFile, "CRC"
    else:
        error, match = ValueError, "invalid gzip member.*incorrect data check"

    with assert_candidate_rejected(backend, candidate, error, match) as publish:
        read_then_publish(backend, stored.name, digest, publish)


@pytest.mark.parametrize(
    ("damage", "error", "match"),
    [
        ("unclosed-quote", csv.Error, "unexpected end of data"),
        ("header", ValueError, "CSV header does not match"),
    ],
)
def test_invalid_csv_keeps_previous_pointer(
    backend, candidate, tmp_path, archive_format, csv_payload, damage, error, match
):
    if damage == "unclosed-quote":
        payload = csv_payload + b'"unterminated'
    else:
        payload = csv_payload.replace(b"event_time,", b"wrong_header,", 1)
    stored, digest = ingest_container(backend, tmp_path, archive_format, payload)

    with assert_candidate_rejected(backend, candidate, error, match) as publish:
        read_then_publish(backend, stored.name, digest, publish)


def test_container_change_before_raw_exit_keeps_previous_pointer(
    backend, candidate, tmp_path, archive_format, csv_payload
):
    stored, digest = ingest_container(backend, tmp_path, archive_format, csv_payload)

    def change_raw_after_successful_archive_read(rows):
        assert_records(rows, digest)
        # 이 테스트의 임시 raw 파일만 수정해 종료 해시 검사를 검증한다.
        with stored.open("r+b") as output:
            first_byte = output.read(1)
            output.seek(0)
            output.write(bytes([first_byte[0] ^ 1]))

    with assert_candidate_rejected(
        backend, candidate, RawIntegrityError, "SHA-256 불일치"
    ) as publish:
        read_then_publish(
            backend, stored.name, digest, publish,
            before_raw_exit=change_raw_after_successful_archive_read,
        )
    assert sha256(stored.read_bytes()).hexdigest() != digest

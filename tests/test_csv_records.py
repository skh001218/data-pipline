"""논리 CSV 레코드의 번호, 식별자, 필드 보존과 오류 전파를 검증한다."""
from contextlib import closing, contextmanager
import csv
import gzip
import hashlib
import io
import zipfile

import pytest


HEADER = b"event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\r\n"
FILE_ID = "0" * 64
ROW = b"2019-10-01 00:00:00 UTC,view,00123,004,, Acme ,01.20,0007,\r\n"


def test_logical_numbers_duplicate_rows_and_raw_field_values():
    from ingest.identity import source_event_id
    from ingest.records import iter_csv_records

    multiline = b'2019-10-01 00:00:00 UTC,view,00123,004,," A\r\nB, ""C"" ",01.20,0007,\r\n'
    source = io.BytesIO(HEADER + multiline + ROW + ROW)
    rows = list(iter_csv_records(source, FILE_ID))

    assert [row.source_record_no for row in rows] == [1, 2, 3]
    assert [row.source_file_id for row in rows] == [FILE_ID] * 3
    assert rows[0].fields == [
        "2019-10-01 00:00:00 UTC", "view", "00123", "004", "",
        ' A\r\nB, "C" ', "01.20", "0007", "",
    ]
    assert rows[1].fields == rows[2].fields == [
        "2019-10-01 00:00:00 UTC", "view", "00123", "004", "",
        " Acme ", "01.20", "0007", "",
    ]
    assert rows[0].source_event_id == "0014ab94578f46aac267ddc24503efc56ad0d5941c006f8ca0ef7e5a63c8f17f"
    assert [row.source_event_id for row in rows] == [
        source_event_id(FILE_ID, number) for number in (1, 2, 3)
    ]
    assert rows[1].source_event_id != rows[2].source_event_id
    assert not source.closed


def test_width_mismatches_keep_every_field_and_record_number():
    from ingest.records import iter_csv_records

    source = io.BytesIO(HEADER + b"a,\r\n0,1,2,3,4,5,6,7,8,9\r\n\r\n" + ROW)
    rows = list(iter_csv_records(source, FILE_ID))

    assert [row.source_record_no for row in rows] == [1, 2, 3, 4]
    assert [row.fields for row in rows[:3]] == [
        ["a", ""], ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"], [],
    ]
    assert len(rows[3].fields) == 9


def test_header_only_is_empty():
    from ingest.records import iter_csv_records

    source = io.BytesIO(HEADER)
    assert list(iter_csv_records(source, FILE_ID)) == []
    assert not source.closed


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        HEADER.replace(b"event_time,event_type", b"event_type,event_time") + ROW,
        HEADER.replace(b"event_time", b"Event_time") + ROW,
        HEADER.replace(b",user_session", b"") + ROW,
        HEADER.replace(b"\r\n", b",extra\r\n") + ROW,
        b"\xef\xbb\xbf" + HEADER + ROW,
    ],
    ids=["missing", "reordered", "renamed", "narrow", "wide", "bom"],
)
def test_header_must_match_exactly(payload):
    from ingest.records import iter_csv_records

    source = io.BytesIO(payload)
    with pytest.raises(ValueError, match="header"):
        list(iter_csv_records(source, FILE_ID))
    assert not source.closed


@pytest.mark.parametrize("file_id", [True, None, b"0" * 64, "A" * 64, "g" * 64, "0" * 63, "0" * 64 + "\n"])
def test_invalid_file_id_is_rejected_at_call_without_reading(file_id):
    from ingest.records import iter_csv_records

    source = io.BytesIO(HEADER)
    with pytest.raises(ValueError, match="source_file_id"):
        iter_csv_records(source, file_id)
    assert source.tell() == 0
    assert not source.closed


@pytest.mark.parametrize(
    "damaged",
    [b'2019-10-01,"unclosed\r\n' + ROW, b'"closed"garbage,extra\r\n' + ROW],
    ids=["unclosed-quote", "text-after-quote"],
)
def test_csv_boundary_error_propagates_and_iteration_does_not_recover(damaged):
    from ingest.records import iter_csv_records

    source = io.BytesIO(HEADER + ROW + damaged)
    rows = iter_csv_records(source, FILE_ID)
    assert next(rows).source_record_no == 1
    with pytest.raises(csv.Error):
        next(rows)
    assert list(rows) == []
    assert not source.closed


def test_invalid_utf8_propagates():
    from ingest.records import iter_csv_records

    source = io.BytesIO(HEADER + ROW.replace(b"Acme", b"\xff"))
    with pytest.raises(UnicodeDecodeError):
        list(iter_csv_records(source, FILE_ID))
    assert not source.closed


def test_iterator_reads_lazily_and_can_close_without_closing_stream():
    from ingest.records import iter_csv_records

    payload = HEADER + ROW * 1_000
    source = io.BytesIO(payload)
    with closing(iter_csv_records(source, FILE_ID)) as rows:
        assert iter(rows) is rows
        assert source.tell() == 0
        assert next(rows).source_record_no == 1
        assert 0 < source.tell() < len(payload)
    assert not source.closed


@contextmanager
def checked_input(container, payload, suffix=b""):
    from ingest.archive import open_zip_csv
    from ingest.gzip_archive import open_gzip_csv

    if container == "gzip":
        source = io.BytesIO(gzip.compress(payload, mtime=0) + suffix)
        file_id = hashlib.sha256(source.getvalue()).hexdigest()
        with open_gzip_csv(source, max_uncompressed_bytes=len(payload)) as stream:
            yield stream, file_id
    else:
        source = io.BytesIO()
        with zipfile.ZipFile(source, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("fixture.csv", payload)
        file_id = hashlib.sha256(source.getvalue()).hexdigest()
        source.seek(0)
        with open_zip_csv(source, max_uncompressed_bytes=len(payload)) as (stream, _):
            yield stream, file_id
    assert not source.closed


@pytest.mark.parametrize("container", ["gzip", "zip"])
@pytest.mark.parametrize("early_close", [False, True], ids=["full", "early"])
def test_checked_reader_keeps_ownership(container, early_close):
    from ingest.identity import source_event_id
    from ingest.records import iter_csv_records

    payload = HEADER + ROW * 2_000
    with checked_input(container, payload) as (stream, file_id):
        with closing(iter_csv_records(stream, file_id)) as rows:
            first = next(rows)
            assert first.source_file_id == file_id
            assert first.source_event_id == source_event_id(file_id, 1)
            if not early_close:
                assert sum(1 for _ in rows) == 1_999
        # CSV 래퍼를 정리한 뒤에도 압축 리더가 종료 검증을 수행할 수 있다.
        assert not stream.closed
    assert stream.closed


def test_early_close_preserves_gzip_exit_validation():
    from ingest.records import iter_csv_records

    payload = HEADER + ROW * 2_000
    with pytest.raises(ValueError, match="trailing data"):
        with checked_input("gzip", payload, suffix=b"\x00") as (stream, file_id):
            with closing(iter_csv_records(stream, file_id)) as rows:
                assert next(rows).source_record_no == 1
            assert not stream.closed

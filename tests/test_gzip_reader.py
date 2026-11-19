"""gzip 단일 스트림 입력의 보존·종료 검증 계약을 시험한다."""
from contextlib import ExitStack
import csv
import gzip
import hashlib
import io
import zipfile

import pytest


def test_gzip_payload_and_source_ownership():
    # 고정 gzip fixture를 순차적으로 읽고 caller 소유 원본은 닫지 않는다.
    from ingest.gzip_archive import open_gzip_csv

    payload = b"column\nvalue\n"
    source = io.BytesIO(gzip.compress(payload, mtime=0))
    with open_gzip_csv(source, max_uncompressed_bytes=len(payload)) as stream:
        assert stream.read() == payload
    assert not source.closed


@pytest.mark.parametrize("suffix", [b"junk", b"\x00", gzip.compress(b"second", mtime=0)])
def test_gzip_rejects_trailing_bytes_and_second_stream(suffix):
    # 단일 스트림 계약에 따라 패딩과 두 번째 gzip 멤버도 거부한다.
    from ingest.gzip_archive import open_gzip_csv

    source = io.BytesIO(gzip.compress(b"first", mtime=0) + suffix)
    with pytest.raises(ValueError):
        with open_gzip_csv(source, max_uncompressed_bytes=1024):
            pass


def test_actual_gzip_limit_includes_exit_drain():
    # 소비자가 읽지 않아도 drain이 총 비압축 바이트 상한을 적용한다.
    from ingest.gzip_archive import open_gzip_csv

    with pytest.raises(ValueError, match="limit"):
        with open_gzip_csv(io.BytesIO(gzip.compress(b"x" * 100)), max_uncompressed_bytes=50):
            pass



@pytest.mark.parametrize("limit", [True, False, 0, -1, 1.0, "100", None])
def test_gzip_rejects_invalid_limit_before_reading(limit):
    from ingest.gzip_archive import open_gzip_csv

    source = io.BytesIO(gzip.compress(b"column\nvalue\n", mtime=0))
    with pytest.raises(ValueError, match="limit"):
        with open_gzip_csv(source, max_uncompressed_bytes=limit):
            pytest.fail("잘못된 상한으로 스트림을 열었다")
    assert source.tell() == 0
    assert not source.closed


def test_gzip_requires_explicit_limit():
    from ingest.gzip_archive import open_gzip_csv

    with pytest.raises(TypeError, match="max_uncompressed_bytes"):
        open_gzip_csv(io.BytesIO())


@pytest.mark.parametrize("read_to_limit", [False, True], ids=["drain", "read"])
def test_gzip_limit_counts_bytes_across_reads(read_to_limit):
    from ingest.gzip_archive import open_gzip_csv

    compressed = gzip.compress(b"x" * 100, mtime=0)
    with pytest.raises(ValueError, match="limit"):
        with open_gzip_csv(io.BytesIO(compressed), max_uncompressed_bytes=50) as stream:
            assert stream.read(25) == b"x" * 25
            assert stream.readinto(bytearray(25)) == 25
            if read_to_limit:
                with pytest.raises(ValueError, match="limit") as caught:
                    stream.read(1)
                with pytest.raises(ValueError) as repeated:
                    stream.readinto(bytearray(1))
                assert repeated.value is caught.value


@pytest.mark.parametrize(
    "damage", ["missing-header", "truncated", "crc", "isize"]
)
def test_gzip_rejects_damaged_stream_on_exit(damage):
    from ingest.gzip_archive import open_gzip_csv

    compressed = bytearray(gzip.compress(b"column\nvalue\n", mtime=0))
    if damage == "missing-header":
        compressed.clear()
    elif damage == "truncated":
        del compressed[-1:]
    elif damage == "crc":
        compressed[-8] ^= 1
    else:
        compressed[-4] ^= 1

    source = io.BytesIO(compressed)
    with pytest.raises(ValueError):
        with open_gzip_csv(source, max_uncompressed_bytes=1024):
            pass
    assert not source.closed


@pytest.mark.parametrize("path", ["read", "readinto", "text"])
def test_gzip_crc_error_stays_failed_when_caller_catches_it(path):
    from ingest.gzip_archive import open_gzip_csv

    compressed = bytearray(gzip.compress(b"column\nvalue\n", mtime=0))
    compressed[-8] ^= 1
    source = io.BytesIO(compressed)
    with pytest.raises((ValueError, gzip.BadGzipFile)) as exit_error:
        with open_gzip_csv(source, max_uncompressed_bytes=1024) as stream:
            if path == "text":
                buffered = io.BufferedReader(stream)
                reader = io.TextIOWrapper(buffered, encoding="utf-8", newline="")
                try:
                    with pytest.raises((ValueError, gzip.BadGzipFile)) as caught:
                        reader.read()
                finally:
                    reader.detach()
                    buffered.detach()
            else:
                with pytest.raises((ValueError, gzip.BadGzipFile)) as caught:
                    if path == "read":
                        stream.read()
                    else:
                        stream.readinto(bytearray(1024))
    assert exit_error.value is caught.value
    assert not source.closed


def test_gzip_checks_source_after_member_ends_at_chunk_boundary():
    from ingest.gzip_archive import open_gzip_csv

    member = gzip.compress(b"column\nvalue\n", mtime=0)

    class SplitSource(io.BytesIO):
        def read(self, size=-1):
            # 첫 읽기를 멤버 경계에서 끝내 후행 바이트를 별도 읽기로 공급한다.
            if self.tell() == 0:
                size = len(member) if size < 0 else min(size, len(member))
            return super().read(size)

    source = SplitSource(member + b"\x00")
    with pytest.raises(ValueError):
        with open_gzip_csv(source, max_uncompressed_bytes=1024):
            pass


def test_zip_and_gzip_preserve_logical_csv_records_with_distinct_hashes():
    from ingest.archive import open_zip_csv
    from ingest.gzip_archive import open_gzip_csv

    payload = b'id,note\r\n1,"first\r\nline"\r\n2,second\r\n2,second\r\n'
    gzip_bytes = gzip.compress(payload, mtime=0)
    zip_source = io.BytesIO()
    with zipfile.ZipFile(zip_source, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("fixture.csv", payload)
    zip_bytes = zip_source.getvalue()

    def records(stream):
        buffered = io.BufferedReader(stream)
        reader = io.TextIOWrapper(buffered, encoding="utf-8", newline="")
        try:
            rows = csv.reader(reader)
            assert next(rows) == ["id", "note"]
            return list(enumerate(rows, start=1))
        finally:
            reader.detach()
            buffered.detach()

    with ExitStack() as stack:
        gzip_stream = stack.enter_context(
            open_gzip_csv(io.BytesIO(gzip_bytes), max_uncompressed_bytes=len(payload))
        )
        zip_stream, _ = stack.enter_context(
            open_zip_csv(io.BytesIO(zip_bytes), max_uncompressed_bytes=len(payload))
        )
        assert records(gzip_stream) == records(zip_stream) == [
            (1, ["1", "first\r\nline"]),
            (2, ["2", "second"]),
            (3, ["2", "second"]),
        ]
    assert hashlib.sha256(gzip_bytes).digest() != hashlib.sha256(zip_bytes).digest()

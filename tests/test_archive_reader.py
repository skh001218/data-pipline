"""작은 메모리 ZIP으로 단일 CSV 원본 스트림 계약을 검사한다."""
import io
import struct
import zipfile
import zlib

import pytest


def make_zip(names=("events.csv",)):
    # 파일을 추출하지 않고 고정 내용의 ZIP fixture를 메모리에 만든다.
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_STORED) as archive:
        for name in names:
            archive.writestr(name, b"event_time,event_type\n2019-10-01 00:00:00 UTC,view\n")
    out.seek(0)
    return out


def test_single_csv_zip_stream_and_metadata():
    # ZIP 메타데이터와 원본 CSV 바이트를 바꾸지 않고 반환해야 한다.
    from ingest.archive import open_zip_csv

    source = make_zip()
    with open_zip_csv(source, max_uncompressed_bytes=1024) as (stream, metadata):
        assert stream.read() == b"event_time,event_type\n2019-10-01 00:00:00 UTC,view\n"
        assert metadata["container_format"] == "zip"
        assert metadata["member_name"] == "events.csv"
        assert metadata["uncompressed_bytes"] == 51
        assert metadata["member_crc"] == zlib.crc32(b"event_time,event_type\n2019-10-01 00:00:00 UTC,view\n")
    assert not source.closed


@pytest.mark.parametrize("names", [
    (), ("a.csv", "b.csv"), ("folder/events.csv",),
    ("folder\\events.csv",), ("..events.csv",), ("events.txt",), ("folder/",),
])
def test_invalid_zip_members_rejected(names):
    # 경로 포함 이름·빈 ZIP·복수 멤버·CSV 아닌 멤버는 입력 전체를 거부한다.
    from ingest.archive import open_zip_csv

    with pytest.raises(ValueError):
        with open_zip_csv(make_zip(names), max_uncompressed_bytes=1024):
            pass


def test_corrupt_tail_is_detected_even_if_caller_does_not_read():
    # 컨텍스트가 정상 종료되기 전에 CRC 검사를 끝내 잘못된 입력의 성공을 막는다.
    from ingest.archive import open_zip_csv

    source = make_zip()
    data = bytearray(source.getvalue())
    data[data.index(b"event_time")] ^= 1
    with pytest.raises(zipfile.BadZipFile):
        with open_zip_csv(io.BytesIO(data), max_uncompressed_bytes=1024):
            pass


def test_truncated_zip_rejected():
    # 중앙 디렉터리 도중 끊긴 ZIP은 정상 입력으로 열 수 없다.
    from ingest.archive import open_zip_csv

    with pytest.raises(zipfile.BadZipFile):
        with open_zip_csv(io.BytesIO(make_zip().getvalue()[:-30]), max_uncompressed_bytes=1024):
            pass


def test_encrypted_flag_rejected_before_member_read():
    # ZIP 암호화 플래그를 local/central 헤더에 직접 표시해 금지 계약을 확인한다.
    from ingest.archive import open_zip_csv

    data = bytearray(make_zip().getvalue())
    central = data.index(b"PK\x01\x02")
    struct.pack_into("<H", data, 6, 1)
    struct.pack_into("<H", data, central + 8, 1)
    with pytest.raises(ValueError, match="non-encrypted"):
        with open_zip_csv(io.BytesIO(data), max_uncompressed_bytes=1024):
            pass


def test_consumer_error_is_not_swallowed():
    # 파싱 오류가 있으면 정상 종료로 바꾸지 않고 호출자에게 그대로 전파한다.
    from ingest.archive import open_zip_csv

    with pytest.raises(RuntimeError, match="consumer failed"):
        with open_zip_csv(make_zip(), max_uncompressed_bytes=1024):
            raise RuntimeError("consumer failed")


def test_declared_member_size_limit_rejected_before_yield():
    # 작은 한도로 메타데이터 단계 거부를 검사한다.
    from ingest.archive import open_zip_csv

    with pytest.raises(ValueError, match="limit"):
        with open_zip_csv(make_zip(), max_uncompressed_bytes=50):
            pytest.fail("oversized member was yielded")


def test_actual_read_limit_includes_exit_drain(monkeypatch):
    # ZIP 메타데이터를 과신하지 않고 실제 읽은 바이트에도 한도를 적용한다.
    from ingest.archive import open_zip_csv

    source = make_zip()
    monkeypatch.setattr(zipfile.ZipFile, "open", lambda *args, **kwargs: io.BytesIO(b"x" * 80))
    with pytest.raises(ValueError, match="limit"):
        with open_zip_csv(source, max_uncompressed_bytes=60):
            pass


def test_caught_crc_error_still_prevents_successful_exit():
    # 소비자가 CRC 예외를 처리해도 입력 전체 실패 상태는 유지되어야 한다.
    from ingest.archive import open_zip_csv

    data = bytearray(make_zip().getvalue())
    data[data.index(b"event_time")] ^= 1
    with pytest.raises(zipfile.BadZipFile):
        with open_zip_csv(io.BytesIO(data), max_uncompressed_bytes=1024) as (stream, _):
            with pytest.raises(zipfile.BadZipFile):
                stream.read()


@pytest.mark.parametrize("descriptor", [False, True])
def test_deflate_zip64_with_optional_data_descriptor(descriptor):
    # 강제 ZIP64 헤더와 비탐색 writer의 descriptor 경로를 작은 fixture로 검사한다.
    from ingest.archive import open_zip_csv

    class NonSeekable(io.BytesIO):
        def seek(self, *args):
            raise io.UnsupportedOperation("fixture writer is not seekable")

    payload = b"column\n" + b"value\n" * 10000
    sink = NonSeekable() if descriptor else io.BytesIO()
    with zipfile.ZipFile(sink, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        with archive.open("events.csv", "w", force_zip64=True) as output:
            output.write(payload)
    source = io.BytesIO(sink.getvalue())
    with zipfile.ZipFile(source) as archive:
        member = archive.infolist()[0]
        assert member.extract_version == 45
        assert member.compress_type == zipfile.ZIP_DEFLATED
        assert bool(member.flag_bits & 8) == descriptor
    with open_zip_csv(source, max_uncompressed_bytes=len(payload)) as (stream, metadata):
        assert stream.read(3) == payload[:3]
        assert metadata["member_crc"] == zlib.crc32(payload)
        assert metadata["uncompressed_bytes"] == len(payload)
        assert not stream.seekable()
    assert not source.closed


@pytest.mark.parametrize("limit", [0, -1, True, None, 1.5, "100"])
def test_invalid_input_limit_rejected(limit):
    # 상한 생략이나 잘못된 값으로 자원 제한을 무력화하지 않는다.
    from ingest.archive import open_zip_csv

    with pytest.raises(ValueError, match="limit"):
        with open_zip_csv(make_zip(), max_uncompressed_bytes=limit):
            pass


def test_caught_readinto_error_remains_failed(monkeypatch):
    # TextIOWrapper가 사용하는 readinto 경로도 한도 오류를 기억해야 한다.
    from ingest.archive import open_zip_csv

    source = make_zip()
    monkeypatch.setattr(zipfile.ZipFile, "open", lambda *args, **kwargs: io.BytesIO(b"x" * 80))
    with pytest.raises(ValueError, match="limit"):
        with open_zip_csv(source, max_uncompressed_bytes=60) as (stream, _):
            with pytest.raises(ValueError, match="limit"):
                stream.readinto(bytearray(100))


def test_text_wrapper_preserves_multiline_csv():
    # 표준 텍스트 버퍼로 읽되 스트림은 detach하여 CRC 종료 검사까지 열어 둔다.
    import csv
    from ingest.archive import open_zip_csv

    payload = b'key,note\n1,"first\nsecond"\n2,last\n'
    source = io.BytesIO()
    with zipfile.ZipFile(source, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("events.csv", payload)
    source.seek(0)
    with open_zip_csv(source, max_uncompressed_bytes=len(payload)) as (stream, _):
        buffered = io.BufferedReader(stream)
        text = io.TextIOWrapper(buffered, encoding="utf-8", newline="")
        try:
            assert list(csv.reader(text, strict=True)) == [
                ["key", "note"], ["1", "first\nsecond"], ["2", "last"],
            ]
        finally:
            text.detach()
            buffered.detach()

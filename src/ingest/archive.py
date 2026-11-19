"""ZIP에서 CSV를 디스크에 추출하지 않고 순차적으로 읽는 입력 어댑터."""
from contextlib import contextmanager
import io
from typing import BinaryIO, Iterator
import zipfile
import zlib


class _CheckedZipStream(io.RawIOBase):
    """비탐색 순차 읽기와 CRC 오류의 지속적인 실패 상태를 제공한다."""

    def __init__(self, source, member, limit):
        self._limit = limit
        self._source = source
        self._member = member
        self._failure = None
        self._count = 0
        self._crc = 0

    def readable(self):
        # TextIOWrapper/BufferedReader가 readinto로 원본을 순차 소비하게 한다.
        return True

    def readinto(self, buffer):
        # 모든 소비 경로는 이 메서드를 거쳐 오류 상태와 독립 CRC를 누적한다.
        self._checkClosed()
        if self._failure is not None:
            raise self._failure
        if not len(buffer):
            return 0
        try:
            block = self._source.read(min(len(buffer), 1024 * 1024, self._limit - self._count + 1))
            if block:
                self._count += len(block)
                if self._count > self._limit:
                    raise ValueError("actual uncompressed bytes exceed limit")
                self._crc = zlib.crc32(block, self._crc)
                buffer[:len(block)] = block
            elif self._count != self._member.file_size or self._crc != self._member.CRC:
                raise zipfile.BadZipFile("ZIP member size or CRC mismatch")
            return len(block)
        except Exception as error:
            self._failure = error
            raise


@contextmanager
def open_zip_csv(source: BinaryIO, *, max_uncompressed_bytes: int) -> Iterator[tuple[io.RawIOBase, dict]]:
    """호출자가 연 seek 가능한 압축 스트림에서 CSV와 멤버 메타데이터를 제공한다.

    반환 스트림은 context 종료 전에 닫지 않는다. TextIOWrapper와 BufferedReader를
    연결했다면 detach하여 종료 시 EOF·CRC 검증 경로를 유지한다. 게시는 context가
    정상 종료된 뒤에만 수행한다. 압축 원본 스트림의 소유권은 호출자에게 있다.
    """
    # 운영 상한은 호출자가 명시한다. 임의의 압축률 한도로 정상 월 파일을 거부하지 않는다.
    if type(max_uncompressed_bytes) is not int or max_uncompressed_bytes < 1:
        raise ValueError("limit must be a positive integer")
    # 원본 스트림의 소유권은 호출자에게 유지하고 추출 파일은 만들지 않는다.
    with zipfile.ZipFile(source) as archive:
        members = archive.infolist()
        if len(members) != 1:
            raise ValueError("ZIP must contain exactly one CSV member")
        member = members[0]
        name = member.filename
        if (not name.endswith(".csv") or "/" in name or "\\" in name
                or ".." in name or member.is_dir() or member.flag_bits & 1):
            raise ValueError("ZIP member must be a non-encrypted, flat CSV name")
        if member.file_size > max_uncompressed_bytes:
            raise ValueError("declared uncompressed size exceeds limit")
        metadata = {
            "container_format": "zip",
            "member_name": member.filename,
            "uncompressed_bytes": member.file_size,
            "member_crc": member.CRC,
        }
        with archive.open(member) as raw_stream:
            stream = _CheckedZipStream(raw_stream, member, max_uncompressed_bytes)
            try:
                yield stream, metadata
                # 정상 종료 전 끝까지 검증한다. 소비자가 잡은 읽기 오류도 다시 전파된다.
                while stream.read(1024 * 1024):
                    pass
            finally:
                stream.close()

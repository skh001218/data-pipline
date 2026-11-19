"""gzip 단일 멤버에서 CSV를 디스크에 추출하지 않고 순차적으로 읽는다."""
from contextlib import contextmanager
import io
from typing import BinaryIO, Iterator
import zlib


_CHUNK_SIZE = 64 * 1024


class _CheckedGzipStream(io.RawIOBase):
    def __init__(self, source: BinaryIO, limit: int):
        self._source = source
        self._limit = limit
        self._count = 0
        self._decoder = zlib.decompressobj(wbits=31)
        self._failure = None

    def readable(self):
        return True

    def readinto(self, buffer):
        # 바이너리 읽기와 텍스트 버퍼가 누적 바이트 수와 실패 상태를 공유한다.
        self._checkClosed()
        if self._failure is not None:
            raise self._failure
        target = memoryview(buffer).cast("B")
        if target.readonly:
            raise TypeError("readinto requires a writable buffer")
        if not target:
            return 0
        try:
            block = self._read_block(len(target))
        except zlib.error as error:
            self._failure = ValueError(f"invalid gzip member: {error}")
            raise self._failure from error
        except Exception as error:
            self._failure = error
            raise
        target[:len(block)] = block
        return len(block)

    def _read_block(self, size):
        # 상한에서 한 바이트만 더 허용해 실제 초과와 정확히 맞는 입력을 구분한다.
        max_output = min(size, _CHUNK_SIZE, self._limit - self._count + 1)
        while not self._decoder.eof:
            compressed = self._decoder.unconsumed_tail or self._source.read(_CHUNK_SIZE)
            block = self._decoder.decompress(compressed, max_output)
            self._count += len(block)
            if self._count > self._limit:
                raise ValueError("actual uncompressed bytes exceed limit")
            # zlib이 트레일러를 검증한 뒤 현재 블록과 원본에서 후행 바이트를 확인한다.
            if self._decoder.eof and (self._decoder.unused_data or self._source.read(1)):
                raise ValueError("gzip must contain exactly one member with no trailing data")
            if block:
                return block
            if not compressed and not self._decoder.eof:
                raise ValueError("truncated gzip member")
        return b""


@contextmanager
def open_gzip_csv(
    source: BinaryIO, *, max_uncompressed_bytes: int
) -> Iterator[io.RawIOBase]:
    """호출자가 소유한 압축 스트림에서 gzip CSV의 비압축 바이트를 제공한다.

    반환 스트림은 context 종료 전에 닫지 않는다. TextIOWrapper/BufferedReader는
    종료 전에 각각 detach하여 남은 입력·CRC·ISIZE 검증을 유지한다. 게시는
    context가 정상 종료된 뒤에만 수행하며 압축 원본의 소유권은 호출자에게 있다.
    """
    if type(max_uncompressed_bytes) is not int or max_uncompressed_bytes < 1:
        raise ValueError("limit must be a positive integer")

    with _CheckedGzipStream(source, max_uncompressed_bytes) as stream:
        # 반환 스트림은 context 종료 전에 닫지 않는다. TextIOWrapper와
        # BufferedReader를 연결했다면 각각 detach하여 종료 검증 경로를 유지한다.
        yield stream
        # 정상 종료 전에 남은 입력을 검증하고 소비자가 잡은 읽기 오류도 전파한다.
        while stream.read(_CHUNK_SIZE):
            pass

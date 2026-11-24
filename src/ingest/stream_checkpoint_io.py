"""명시적으로 소유한 새 세대 파일과 기존 시작 guard의 접점.

설정/DB/native 패키지는 import 때 읽지 않는다. 실제 파일 접근은 호출 시의
경계이며, 생성은 새 root에만 한다. 실패한 파일은 증거로 남겨 두고 복구하지
않는다. Spark/Kafka 실행과 query.start는 후속 controller가 담당한다.

형식 근거: 설치 spark-sql_2.13-4.3.0.jar의 OffsetSeqLog/CommitLog 및
StreamMetadata class를 stdlib로 정적 관측한 S5-CKPTIO-A-format-evidence.json.
Kafka source JSON은 부모가 제공한 공식 v4.3.0 JsonUtils.scala 및
KafkaSourceOffset.scala 원문과 대조한다. v2/v3는 지원하지 않고 HOLD한다.
"""
import json
import os
import re
import stat
from contextlib import contextmanager

from ingest.stream_checkpoint import (
    CheckpointHoldError, _identity_valid, _int64, start_guarded_query,
)

_MANIFEST = 'generation.json'
_CHECKPOINT = 'checkpoint'
_MARKER = '_elp_generation.json'
_BATCH = re.compile(r'(?:0|[1-9][0-9]*)\Z')
_CRC = re.compile(r'\.(0|[1-9][0-9]*)\.crc\Z')


def _hold():
    # 소유 경로나 원문 값을 오류 메시지에 넣지 않는다.
    raise CheckpointHoldError('checkpoint files HOLD')


@contextmanager
def _boundary():
    try:
        yield
    except CheckpointHoldError:
        raise
    except (OSError, ValueError, TypeError, UnicodeError, OverflowError,
            RecursionError):
        raise CheckpointHoldError('checkpoint files HOLD') from None


def _path_parts(generation_dir):
    path = os.fspath(generation_dir)
    # resolve/normpath로 별칭을 조용히 채택하지 않고 원래 표기를 검증한다.
    if (type(path) is not str or not path.startswith('/') or path == '/'
            or '\x00' in path or '\\' in path):
        _hold()
    parts = path.split('/')[1:]
    if any(part in ('', '.', '..') for part in parts) or parts[0] == 'mnt':
        _hold()
    return path, parts


def _open_dir(name, parent=None):
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                 dir_fd=parent)
    try:
        if not stat.S_ISDIR(os.fstat(fd).st_mode):
            _hold()
        return fd
    except BaseException:
        os.close(fd)
        raise


@contextmanager
def _walk(parts):
    # 모든 상위 경로도 dirfd/no-follow로 고정해 symlink 교체를 따라가지 않는다.
    fd = _open_dir('/')
    try:
        for part in parts:
            child = _open_dir(part, fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _stamp(s):
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _read_file(parent, name, *, missing_ok=False):
    # FIFO 등의 open이 블록하지 않게 한 뒤 regular 파일만 읽는다.
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=parent)
    except FileNotFoundError:
        if missing_ok:
            return None
        raise
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            _hold()
        chunks = []
        while True:
            block = os.read(fd, 65536)
            if not block:
                break
            chunks.append(block)
        after = os.fstat(fd)
        current = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if _stamp(before) != _stamp(after) or _stamp(after) != _stamp(current):
            _hold()
        return b''.join(chunks)
    finally:
        os.close(fd)


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            _hold()
        result[key] = value
    return result


def _constant(_value):
    _hold()


def _json(raw):
    # 모든 깊이에서 중복키와 NaN/Infinity를 거부한다.
    return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)


def _read_identity(parent, name):
    raw = _read_file(parent, name)
    value = _json(raw.decode('utf-8'))
    if not _identity_valid(value):
        _hold()
    return value


def _write_identity(parent, name, payload):
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                 0o600, dir_fd=parent)
    # fdopen은 flush 후 fsync하고 close한다. 실패해도 삭제하거나 덮어쓰지 않는다.
    with os.fdopen(fd, 'wb') as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    os.fsync(parent)
    if _read_file(parent, name) != payload:
        _hold()


def _same_root(parts, fd):
    with _walk(parts) as current:
        a, b = os.fstat(fd), os.fstat(current)
        if (a.st_dev, a.st_ino) != (b.st_dev, b.st_ino):
            _hold()


def create_checkpoint_files(generation_dir, *, identity):
    """이미 준비한 serving identity로 새 세대 root만 만든 뒤 readback한다.

    상위 부모는 존재해야 한다. 기존 root 충돌과 부분 실패는 HOLD이며, 생성한
    증거를 보존한다. 호출자가 이 함수를 재시작 복구 수단으로 사용하면 안 된다.
    """
    with _boundary():
        path, parts = _path_parts(generation_dir)
        if not _identity_valid(identity):
            _hold()
        identity = dict(identity)
        payload = (json.dumps(identity, sort_keys=True, ensure_ascii=True,
                              separators=(',', ':')) + '\n').encode('utf-8')
        with _walk(parts[:-1]) as parent:
            # exist_ok=False에 해당하는 원자 mkdir: 기존 root는 절대 채택하지 않는다.
            os.mkdir(parts[-1], mode=0o700, dir_fd=parent)
            os.fsync(parent)
            with _walk(parts) as root:
                _write_identity(root, _MANIFEST, payload)
                os.mkdir(_CHECKPOINT, mode=0o700, dir_fd=root)
                os.fsync(root)
                checkpoint = _open_dir(_CHECKPOINT, root)
                try:
                    _write_identity(checkpoint, _MARKER, payload)
                    if (_read_identity(root, _MANIFEST) != identity
                            or _read_identity(checkpoint, _MARKER) != identity):
                        _hold()
                    os.fsync(checkpoint)
                    os.fsync(root)
                    _same_root(parts, root)
                finally:
                    os.close(checkpoint)
        # 두 불변 파일만 생성한다. Spark metadata나 offsets를 만들어 내지 않는다.
        return dict(generation_dir=path, checkpoint_location=path + '/checkpoint',
                    manifest_identity=identity, checkpoint_identity=dict(identity))


def _metadata(parent):
    raw = _read_file(parent, 'metadata', missing_ok=True)
    if raw is None:
        return False
    value = _json(raw.decode('utf-8'))
    if (type(value) is not dict or value.keys() != {'id'}
            or type(value['id']) is not str or not value['id']
            or '\x00' in value['id']):
        _hold()
    return True


def _lines(raw, length):
    text = raw.decode('utf-8')
    # serialize의 UTF8/LF만 지원한다. 임의 빈 줄/여분 source/버전은 실패한다.
    if text.endswith('\n'):
        text = text[:-1]
    lines = text.split('\n')
    if len(lines) != length or lines[0] != 'v1':
        _hold()
    return lines


def _commit_log(raw):
    value = _json(_lines(raw, 2)[1])
    if (type(value) is not dict or value.keys() != {'nextBatchWatermarkMs'}
            or not _int64(value['nextBatchWatermarkMs'])):
        _hold()


def _offset_log(raw, identity):
    lines = _lines(raw, 3)
    metadata = _json(lines[1])
    if (type(metadata) is not dict
            or metadata.keys() != {'batchWatermarkMs', 'batchTimestampMs', 'conf'}
            or not _int64(metadata['batchWatermarkMs'])
            or not _int64(metadata['batchTimestampMs'])
            or type(metadata['conf']) is not dict
            or any(type(k) is not str or type(v) is not str
                   for k, v in metadata['conf'].items())):
        _hold()
    # 공식 v4.3.0 KafkaSourceOffset.json → JsonUtils.partitionOffsets:
    # Map[String, Map[Int, Long]] 직렬화. 이번 세대의 단일 source/topic/0만 허용한다.
    source = _json(lines[2])
    if type(source) is not dict or source.keys() != {identity['topic']}:
        _hold()
    partitions = source[identity['topic']]
    if (type(partitions) is not dict or partitions.keys() != {'0'}
            or not _int64(partitions['0'])):
        _hold()


def _logs(parent, name, identity):
    try:
        fd = _open_dir(name, parent)
    except FileNotFoundError:
        return {}, False
    try:
        before = os.fstat(fd)
        result = {}
        for entry in os.listdir(fd):
            crc = _CRC.fullmatch(entry)
            if crc:
                if not _int64(int(crc[1])):
                    _hold()
                # checksum 이름도 링크/디렉터리/판독 오류는 무시하지 않는다.
                _read_file(fd, entry)
                continue
            if not _BATCH.fullmatch(entry):
                _hold()
            batch = int(entry)
            if not _int64(batch):
                _hold()
            raw = _read_file(fd, entry)
            if name == 'commits':
                _commit_log(raw)
            else:
                _offset_log(raw, identity)
            result[batch] = True
        if _stamp(before) != _stamp(os.fstat(fd)):
            _hold()
        current = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if _stamp(before) != _stamp(current):
            _hold()
        return result, True
    finally:
        os.close(fd)


def observe_checkpoint_files(generation_dir):
    """두 identity와 지원되는 Spark 파일만 읽고 관측 스냅샷을 반환한다.

    없음과 접근 오류는 구분한다. 읽기 실패/불일치/미지원 형식은 모두 HOLD이며
    파일 수정과 DB 접근이 없다. 외부 None은 -1로 바꾸지 않는다.
    """
    with _boundary():
        _path, parts = _path_parts(generation_dir)
        with _walk(parts) as root:
            checkpoint = _open_dir(_CHECKPOINT, root)
            try:
                manifest = _read_identity(root, _MANIFEST)
                marker = _read_identity(checkpoint, _MARKER)
                if manifest != marker:
                    _hold()
                metadata = _metadata(checkpoint)
                offsets, offsets_dir = _logs(checkpoint, 'offsets', manifest)
                commits, commits_dir = _logs(checkpoint, 'commits', manifest)
                # 빈 log 디렉터리까지 있는 경우에도 완전 fresh라고 추측하지 않는다.
                if not metadata and (offsets_dir or commits_dir):
                    _hold()
                if any(batch not in offsets for batch in commits):
                    _hold()
                # 관측 중 marker/root가 바뀌었다면 스냅샷을 채택하지 않는다.
                if (_read_identity(root, _MANIFEST) != manifest
                        or _read_identity(checkpoint, _MARKER) != marker):
                    _hold()
                current = os.stat(_CHECKPOINT, dir_fd=root, follow_symlinks=False)
                opened = os.fstat(checkpoint)
                if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                    _hold()
                _same_root(parts, root)
                return dict(manifest_identity=manifest, checkpoint_identity=marker,
                            spark_metadata_present=metadata,
                            checkpoint_last_batch=max(commits) if commits else None,
                            checkpoint_offsets_batch0_present=0 in offsets)
            finally:
                os.close(checkpoint)


def start_from_checkpoint_files(connection, store, *, generation_dir,
                                start_query, now_us):
    """관측 성공 뒤 기존 guard의 DB intent COMMIT → callback 순서를 재사용한다.

    callback은 controller가 명시한 query.start 경계다. 예외를 삼키거나 이미
    COMMIT된 intent를 지우지 않는다. 이 함수만으로 Kafka 성공을 주장하지 않는다.
    """
    observed = observe_checkpoint_files(generation_dir)
    return start_guarded_query(connection, store, **observed,
                               start_query=start_query, now_us=now_us)

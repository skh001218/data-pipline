"""CKPT001r2 파일 접점: 기본은 순수 더블, 실제 FS/PG는 부모 opt-in만.

로그 성공 literal은 설치 클래스 근거가 확정될 때까지 추가하지 않는다.
여기서 query callback은 Kafka/Spark 기동을 뜻하지 않는다.
"""
import importlib
import importlib.util
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


PROFILE = Path('/home/skh/.hermes/profiles/ub370-ube0c')


def _identity(generation='ckptio', oid=123):
    return dict(run_generation=generation, query_name='fixture-' + generation,
                topic='shop.events.replay.' + generation, start_offset=0,
                serving_schema_oid=oid, checkpoint_generation=generation)


def _io():
    return importlib.import_module('ingest.stream_checkpoint_io')


def test_checkpoint_file_bridge_exists():
    """부모 RED seed의 공개 API 검증을 유지한다."""
    assert importlib.util.find_spec('ingest.stream_checkpoint_io') is not None
    module = _io()
    assert all(callable(getattr(module, name)) for name in (
        'create_checkpoint_files', 'observe_checkpoint_files',
        'start_from_checkpoint_files'))


def test_import_is_lazy(monkeypatch):
    """이미 로드된 native 모듈도 가리는 import 경계에서 설정 접근을 금한다."""
    import builtins
    original = builtins.__import__

    def guarded(name, *args, **kwargs):
        assert name.split('.')[0] not in {'psycopg', 'pyspark', 'pyarrow', 'duckdb', 'dotenv'}
        assert name not in {'ingest.config', 'ingest.settings', 'ingest.stream_store'}
        return original(name, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(builtins, '__import__', guarded)
        importlib.reload(_io())


@pytest.mark.parametrize('scenario', ['initial', 'callback_error', 'r2_offset0',
                                     'r2_no_offset0', 'identity_mismatch', 'observe_error'])
def test_bridge_uses_real_guard_with_boundary_doubles(monkeypatch, scenario):
    """관측/DB 경계만 대체하고 r2 판정과 기존 start guard 자체를 실행한다."""
    from ingest.stream_checkpoint import CheckpointHoldError, evaluate_checkpoint_start
    module = _io()
    identity = _identity()
    snapshot = dict(manifest_identity=dict(identity), checkpoint_identity=dict(identity),
                    spark_metadata_present=scenario.startswith('r2_'),
                    checkpoint_last_batch=None,
                    checkpoint_offsets_batch0_present=scenario == 'r2_offset0')
    if scenario == 'identity_mismatch':
        snapshot['checkpoint_identity']['serving_schema_oid'] += 1
    events, committed = [], []
    connection, store, result = object(), object(), object()
    failure = RuntimeError('synthetic callback error')

    def observe(path):
        assert path == '/home/fixture/generation'
        events.append('observe')
        if scenario == 'observe_error':
            raise CheckpointHoldError('synthetic observation HOLD')
        return snapshot

    def begin(conn, handle, **received):
        assert conn is connection and handle is store
        assert received == dict(snapshot, now_us=456)
        assert received['manifest_identity'] is snapshot['manifest_identity']
        assert received['checkpoint_identity'] is snapshot['checkpoint_identity']
        events.append('db-boundary')
        decision = evaluate_checkpoint_start(
            **snapshot, serving_identity=identity,
            start_intent=scenario.startswith('r2_'),
            ledger_last_batch=0 if scenario.startswith('r2_') else None,
            ledger_empty=not scenario.startswith('r2_'), stream_events_empty=True)
        committed.append(456)
        events.append('commit-returned-double')
        return dict(decision=decision, start_intent_us=456)

    def start():
        assert events == ['observe', 'db-boundary', 'commit-returned-double']
        events.append('start')
        if scenario == 'callback_error':
            raise failure
        return result

    monkeypatch.setattr(module, 'observe_checkpoint_files', observe)
    # native 패키지 import 없이 DB API 경계만 주입한다. guard 전체는 대체하지 않는다.
    monkeypatch.setitem(sys.modules, 'ingest.stream_store', SimpleNamespace(begin_stream_start=begin))
    kwargs = dict(generation_dir='/home/fixture/generation', start_query=start, now_us=456)
    if scenario in {'r2_no_offset0', 'identity_mismatch', 'observe_error'}:
        with pytest.raises(CheckpointHoldError):
            module.start_from_checkpoint_files(connection, store, **kwargs)
        assert committed == [] and 'start' not in events
        if scenario == 'observe_error':
            assert events == ['observe']
    elif scenario == 'callback_error':
        with pytest.raises(RuntimeError) as caught:
            module.start_from_checkpoint_files(connection, store, **kwargs)
        assert caught.value is failure and committed == [456]
    else:
        assert module.start_from_checkpoint_files(connection, store, **kwargs) is result
        assert committed == [456] and events[-1] == 'start'


@pytest.fixture
def parent_files():
    """실제 파일 생성은 부모 gate 뒤, profile 소유 위치에만 두고 보존한다."""
    if os.environ.get('PARENT_S5_CKPTIO_ONCE') != '1':
        pytest.skip('부모 전용 PARENT_S5_CKPTIO_ONCE=1 필요')
    import tempfile
    scratch = Path(os.environ['TMPDIR']).resolve()
    assert scratch.is_relative_to(PROFILE)
    root = Path(tempfile.mkdtemp(prefix='s5-ckptio-', dir=scratch))
    print('CKPTIO 합성 파일 증거 보존: ' + str(root))
    yield root
    # 부모가 만든 합성 파일도 삭제하지 않는다.


def _fresh(parent, name, identity=None):
    root = parent / name
    _io().create_checkpoint_files(str(root), identity=identity or _identity())
    return root


def test_parent_marker_files_and_creation_collision(parent_files):
    """실제 FS용 작성만 한다. 기본 실행에서는 fixture에서 SKIP한다."""
    import stat
    from ingest.stream_checkpoint import CheckpointHoldError
    root = _fresh(parent_files, 'fresh')
    files = [root / 'generation.json', root / 'checkpoint/_elp_generation.json']
    before = {p: p.read_bytes() for p in files}
    assert all(json.loads(data) == _identity() for data in before.values())
    assert all(stat.S_IMODE(p.stat().st_mode) == 0o600 for p in files)
    observed = _io().observe_checkpoint_files(str(root))
    assert observed == dict(manifest_identity=_identity(), checkpoint_identity=_identity(),
                           spark_metadata_present=False, checkpoint_last_batch=None,
                           checkpoint_offsets_batch0_present=False)
    with pytest.raises((FileExistsError, CheckpointHoldError)):
        _io().create_checkpoint_files(str(root), identity=_identity())
    assert before == {p: p.read_bytes() for p in files}
    empty = parent_files / 'existing-empty'
    empty.mkdir()
    with pytest.raises((FileExistsError, CheckpointHoldError)):
        _io().create_checkpoint_files(str(empty), identity=_identity())
    assert list(empty.iterdir()) == []


@pytest.mark.parametrize('damage', ['mismatch', 'duplicate', 'missing', 'link', 'invalid_type'])
def test_parent_marker_damage_holds_without_repair(parent_files, damage):
    """우리 marker 합성 손상만 주입하며 HOLD가 파일을 복구하지 않는지 본다."""
    from ingest.stream_checkpoint import CheckpointHoldError
    root = _fresh(parent_files, damage)
    marker = root / 'checkpoint/_elp_generation.json'
    if damage == 'missing':
        marker.unlink()
    elif damage == 'link':
        marker.unlink()
        marker.symlink_to(root / 'generation.json')
    elif damage == 'duplicate':
        marker.write_text('{"run_generation":"ckptio",' + json.dumps(_identity())[1:])
    else:
        marker.write_text(json.dumps(_identity(oid=124 if damage == 'mismatch' else True)))
    before = None if damage == 'missing' else marker.read_bytes()
    with pytest.raises(CheckpointHoldError):
        _io().observe_checkpoint_files(str(root))
    assert (None if not marker.exists() else marker.read_bytes()) == before
    assert marker.is_symlink() == (damage == 'link')


def test_parent_access_error_is_not_absence(parent_files, monkeypatch):
    """ENOENT와 EACCES를 구별한다. 실제 파일은 부모 gate에서만 만든다."""
    from ingest.stream_checkpoint import CheckpointHoldError
    root = _fresh(parent_files, 'denied')
    original = os.open

    def denied(path, *args, **kwargs):
        if os.fspath(path) == 'offsets' or str(path).endswith('/offsets'):
            raise PermissionError('synthetic EACCES')
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, 'open', denied)
    with pytest.raises((CheckpointHoldError, PermissionError)):
        _io().observe_checkpoint_files(str(root))


# 설치 SQL JAR의 v1 envelope/CommitMetadata 및 공식 v4.3.0 JsonUtils.scala,
# KafkaSourceOffset.scala 근거. 구현 serializer를 부르지 않는 독립 고정 literal이다.
# 이것은 합성 데이터이며 실제 Spark/Kafka가 생성한 파일이 아니다.
_OFFSET0 = (b'v1\n{"batchWatermarkMs":0,"batchTimestampMs":0,"conf":{}}\n'
            b'{"shop.events.replay.ckptio":{"0":0}}')
_COMMIT0 = b'v1\n{"nextBatchWatermarkMs":0}'
_METADATA = b'{"id":"00000000-0000-4000-8000-000000000001"}'


class _MemoryFS:
    """POSIX syscall 경계 더블. 프로필/실제 checkpoint 파일에는 접근하지 않는다."""
    def __init__(self):
        self.nodes = {'/': None, '/home': None, '/home/fixture': None}
        self.fds = {}
        self.calls = []
        self.denied = set()
        self.link = set()
        self.next_fd = 10000

    def path(self, path, dir_fd=None):
        value = os.fspath(path)
        if value.startswith('/'):
            return value
        return self.fds[dir_fd][0].rstrip('/') + '/' + value

    def add(self, path, data):
        parts = path.split('/')
        for i in range(2, len(parts)):
            self.nodes.setdefault('/'.join(parts[:i]), None)
        self.nodes[path] = data

    def open(self, path, flags, mode=0o777, *, dir_fd=None):
        import errno
        key = self.path(path, dir_fd)
        self.calls.append(('open', key, flags, mode))
        if key in self.denied:
            raise PermissionError('synthetic EACCES')
        if key in self.link:
            assert flags & os.O_NOFOLLOW
            raise OSError(errno.ELOOP, 'synthetic symlink')
        if flags & os.O_CREAT:
            assert flags & os.O_EXCL and flags & os.O_NOFOLLOW and mode == 0o600
            if key in self.nodes:
                raise FileExistsError(key)
            self.nodes[key] = b''
        if key not in self.nodes:
            raise FileNotFoundError(key)
        if flags & os.O_DIRECTORY and self.nodes[key] is not None:
            raise NotADirectoryError(key)
        self.next_fd += 1
        self.fds[self.next_fd] = [key, 0]
        return self.next_fd

    def info(self, key):
        import stat
        data = self.nodes[key]
        return SimpleNamespace(st_mode=(stat.S_IFDIR | 0o700) if data is None else
                               (stat.S_IFREG | 0o600), st_dev=1,
                               st_ino=list(self.nodes).index(key) + 1,
                               st_size=len(data) if data is not None else 0,
                               st_mtime_ns=1, st_ctime_ns=1)

    def fstat(self, fd):
        return self.info(self.fds[fd][0])

    def stat(self, path, *, dir_fd=None, follow_symlinks=True):
        assert follow_symlinks is False
        return self.info(self.path(path, dir_fd))

    def mkdir(self, path, mode=0o777, *, dir_fd=None):
        key = self.path(path, dir_fd)
        self.calls.append(('mkdir', key))
        if key in self.nodes:
            raise FileExistsError(key)
        self.nodes[key] = None

    def read(self, fd, count):
        key, pos = self.fds[fd]
        data = self.nodes[key][pos:pos + count]
        self.fds[fd][1] += len(data)
        return data

    def close(self, fd):
        self.fds.pop(fd)

    def listdir(self, fd):
        key = self.fds[fd][0]
        if key in self.denied:
            raise PermissionError('synthetic EACCES')
        prefix = key.rstrip('/') + '/'
        return [p[len(prefix):] for p in self.nodes
                if p.startswith(prefix) and '/' not in p[len(prefix):]]

    def fsync(self, fd):
        self.calls.append(('fsync', self.fds[fd][0]))

    def fchmod(self, fd, mode):
        assert mode == 0o600
        self.calls.append(('fchmod', self.fds[fd][0], mode))

    def fdopen(self, fd, mode):
        import io
        assert mode == 'wb'
        fs = self

        class Writer(io.BytesIO):
            def fileno(self):
                return fd

            def flush(self):
                fs.nodes[fs.fds[fd][0]] = self.getvalue()
                fs.calls.append(('flush', fs.fds[fd][0]))

            def close(self):
                if not self.closed:
                    self.flush()
                    fs.close(fd)
                super().close()

        return Writer()

    def install(self, patch):
        for name in ('open', 'fstat', 'stat', 'mkdir', 'read', 'close', 'listdir',
                     'fsync', 'fchmod', 'fdopen'):
            patch.setattr(os, name, getattr(self, name))


def _memory_generation(fs):
    root = '/home/fixture/generation'
    payload = json.dumps(_identity()).encode()
    fs.add(root + '/generation.json', payload)
    fs.add(root + '/checkpoint/_elp_generation.json', payload)
    return root


def test_create_exclusive_and_partial_failure_boundary_double(monkeypatch):
    """atomic root/O_EXCL/0600/fsync/readback 및 실패 증거 보존을 메모리에서 본다."""
    from ingest.stream_checkpoint import CheckpointHoldError
    module = _io()
    fs = _MemoryFS()
    root = '/home/fixture/generation'
    with monkeypatch.context() as patch:
        fs.install(patch)
        receipt = module.create_checkpoint_files(root, identity=_identity())
        assert receipt['checkpoint_location'] == root + '/checkpoint'
        assert json.loads(fs.nodes[root + '/generation.json']) == _identity()
        assert fs.nodes[root + '/generation.json'] == fs.nodes[root + '/checkpoint/_elp_generation.json']
        before = dict(fs.nodes)
        with pytest.raises((CheckpointHoldError, FileExistsError)):
            module.create_checkpoint_files(root, identity=_identity())
        assert fs.nodes == before
        assert sum(call == ('mkdir', root) for call in fs.calls) == 2
        assert any(call[:2] == ('fsync', root + '/checkpoint') for call in fs.calls)
        fs.nodes['/home/fixture/empty'] = None
        before = dict(fs.nodes)
        with pytest.raises((CheckpointHoldError, FileExistsError)):
            module.create_checkpoint_files('/home/fixture/empty', identity=_identity())
        assert fs.nodes == before
    assert fs.fds == {}
    fs = _MemoryFS()
    fs.denied.add(root + '/checkpoint/_elp_generation.json')
    with monkeypatch.context() as patch:
        fs.install(patch)
        with pytest.raises(CheckpointHoldError):
            module.create_checkpoint_files(root, identity=_identity())
    assert root in fs.nodes and root + '/generation.json' in fs.nodes
    assert root + '/checkpoint' in fs.nodes
    assert fs.fds == {}


@pytest.mark.parametrize('shape', ['fresh', 'metadata_only', 'offset0', 'commit0',
                                  'half_commit', 'logs_no_metadata', 'unknown',
                                  'bad_batch_name', 'bad_source', 'denied', 'link',
                                  'marker_mismatch', 'duplicate_marker'])
def test_observation_filesystem_boundary_double(monkeypatch, shape):
    """v1 최소 경로만 실행한다. 실제 FS도 native fixture도 실행하지 않는다."""
    from ingest.stream_checkpoint import CheckpointHoldError
    module = _io()
    fs = _MemoryFS()
    root = _memory_generation(fs)
    cp = root + '/checkpoint/'
    if shape not in {'fresh', 'logs_no_metadata', 'marker_mismatch', 'duplicate_marker'}:
        fs.add(cp + 'metadata', _METADATA)
    if shape in {'offset0', 'commit0', 'logs_no_metadata', 'unknown', 'bad_batch_name', 'bad_source', 'link'}:
        fs.add(cp + 'offsets/0', _OFFSET0)
    if shape in {'commit0', 'half_commit'}:
        fs.add(cp + 'commits/0', _COMMIT0)
    if shape == 'commit0':
        fs.add(cp + 'offsets/.0.crc', b'checksum-double')
    elif shape == 'unknown':
        fs.nodes[cp + 'offsets/0'] = _OFFSET0.replace(b'v1', b'v2', 1)
    elif shape == 'bad_batch_name':
        fs.nodes[cp + 'offsets/00'] = fs.nodes.pop(cp + 'offsets/0')
    elif shape == 'bad_source':
        fs.nodes[cp + 'offsets/0'] = _OFFSET0.replace(b'"0":0', b'"1":0')
    elif shape == 'denied':
        fs.denied.add(cp + 'offsets')
    elif shape == 'link':
        fs.link.add(cp + 'offsets/0')
    elif shape == 'marker_mismatch':
        fs.nodes[cp + '_elp_generation.json'] = json.dumps(_identity(oid=124)).encode()
    elif shape == 'duplicate_marker':
        fs.nodes[cp + '_elp_generation.json'] = b'{"run_generation":"ckptio",' + json.dumps(_identity()).encode()[1:]
    before = dict(fs.nodes)
    with monkeypatch.context() as patch:
        fs.install(patch)
        if shape in {'fresh', 'metadata_only', 'offset0', 'commit0'}:
            assert module.observe_checkpoint_files(root) == dict(
                manifest_identity=_identity(), checkpoint_identity=_identity(),
                spark_metadata_present=shape != 'fresh',
                checkpoint_last_batch=0 if shape == 'commit0' else None,
                checkpoint_offsets_batch0_present=shape in {'offset0', 'commit0'})
        else:
            with pytest.raises(CheckpointHoldError):
                module.observe_checkpoint_files(root)
    assert fs.nodes == before and fs.fds == {}
    assert not any(call[0] == 'mkdir' for call in fs.calls)


@pytest.mark.parametrize('path', ['relative/root', '/mnt/c/root', '/home/../root',
                                 '/home//root', '/home/./root', '/home/root/'])
def test_noncanonical_path_rejected_before_filesystem(monkeypatch, path):
    """거부 경로가 실제 파일 시스템에 닿기 전에 닫히는지 검사한다."""
    from ingest.stream_checkpoint import CheckpointHoldError
    module = _io()

    def forbidden(*args, **kwargs):
        pytest.fail('invalid path reached filesystem')

    with monkeypatch.context() as patch:
        patch.setattr(os, 'open', forbidden)
        for call in (lambda: module.observe_checkpoint_files(path),
                     lambda: module.create_checkpoint_files(path, identity=_identity())):
            with pytest.raises(CheckpointHoldError):
                call()


@pytest.fixture
def parent_ckptio_stores(parent_files):
    """새 opt-in 1건 전용 PG 소유권 확인. 기존 native 캠페인은 호출하지 않는다."""
    # parent_files가 gate를 통과하기 전에는 native import/접속값 접근도 없다.
    import psycopg
    from uuid import uuid4
    from ingest.stream_store import create_stream_store

    def connect():
        names = {'PGHOST': 'host', 'PGPORT': 'port', 'PGDATABASE': 'dbname',
                 'PGUSER': 'user', 'PGPASSWORD': 'password', 'PGSSLMODE': 'sslmode'}
        if not all(os.environ.get(k) for k in ('PGHOST', 'PGPORT', 'PGDATABASE', 'PGUSER')):
            pytest.fail('부모 runtime PG* 필요; 접속값 출력 생략', pytrace=False)
        try:
            return psycopg.connect(**{v: os.environ[k] for k, v in names.items()
                                      if k in os.environ},
                                   autocommit=True, connect_timeout=5)
        except psycopg.Error:
            raise RuntimeError('PG 연결 실패; 접속값 출력 생략') from None

    connections = []
    preserve = True

    def new_store():
        connection = connect()
        connections.append(connection)
        schema, generation, token = 't2_' + uuid4().hex, uuid4().hex, str(uuid4())
        print('CKPTIO 부모 전용 PG 증거 보존: ' + schema)
        store = create_stream_store(connection, schema=schema, owner_token=token,
            query_name='fixture-' + generation, run_generation=generation,
            topic='shop.events.replay.' + generation, start_offset=0,
            window_seconds=60, horizon_seconds=600, future_tolerance_seconds=300)
        owner = connection.execute(
            "SELECT n.oid,r.rolname,pg_catalog.obj_description(n.oid,'pg_namespace'),"
            "current_user FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r "
            "ON r.oid=n.nspowner WHERE n.nspname=%s", (schema,)).fetchone()
        assert owner == (store.schema_oid, store.owner, 'elp-stage5-owned:' + token, store.owner)
        assert store.marker == owner[2]
        relations = connection.execute(
            "SELECT c.oid,c.relname,c.relkind,r.rolname FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_roles r ON r.oid=c.relowner "
            "WHERE c.relnamespace=%s ORDER BY c.oid", (store.schema_oid,)).fetchall()
        tables = {name: oid for oid, name, kind, role in relations if kind == 'r'}
        assert set(tables) == {'progress', 'stage_batch', 'received_records',
                               'stream_events', 'stream_metrics', 'batch_ledger'}
        assert tables == store.relation_oids
        assert all(kind in {'r', 'i'} and role == store.owner
                   for oid, name, kind, role in relations)
        index_oids = [oid for oid, name, kind, role in relations if kind == 'i']
        indexes = connection.execute(
            'SELECT indexrelid,indrelid FROM pg_catalog.pg_index WHERE indexrelid=ANY(%s::oid[])',
            (index_oids,)).fetchall()
        assert indexes and {i for i, t in indexes} == set(index_oids)
        assert all(t in tables.values() for i, t in indexes)
        reader = connect()
        connections.append(reader)
        root = _fresh(parent_files, generation, _identity(generation, store.schema_oid))
        return connection, store, reader, root

    try:
        yield new_store
    finally:
        # 성공/실패/불명확한 COMMIT 모두 삭제 없이 증거를 보존한다.
        assert preserve is True
        for connection in reversed(connections):
            connection.close()


def test_parent_native1_file_observation_commit_visibility_callback(parent_ckptio_stores):
    """실파일→실 PG COMMIT 독립 읽기→callback. Kafka/Spark 생성 로그 검증 아님."""
    from psycopg import sql
    from ingest.stream_checkpoint import CheckpointHoldError
    module = _io()
    # 성공 반환과 callback 예외 보존에 각각 새 세대가 필요하다. 복구/초기화하지 않는다.
    for should_raise in (False, True):
        connection, store, reader, root = parent_ckptio_stores()
        progress = sql.SQL('SELECT * FROM {} ORDER BY query_name').format(
            sql.Identifier(store.schema, 'progress'))
        intent = sql.SQL('SELECT start_intent_us FROM {} WHERE query_name=%s').format(
            sql.Identifier(store.schema, 'progress'))
        table_queries = [sql.SQL('SELECT * FROM {} ORDER BY 1').format(
            sql.Identifier(store.schema, name)) for name in sorted(store.relation_oids)]
        before = [reader.execute(q).fetchall() for q in table_queries]
        calls, result = [], object()
        failure = RuntimeError('synthetic explicit callback failure')

        def start():
            assert reader.execute(intent, (store.query_name,)).fetchone() == (456,)
            calls.append('callback-after-visible-commit')
            if should_raise:
                raise failure
            return result

        # 다른 serving OID를 가진 합성 marker 세대는 수정하지 않고 별도 생성한다.
        bad = _fresh(root.parent, root.name + '-mismatch',
                     _identity(store.run_generation, store.schema_oid + 1))
        with pytest.raises(CheckpointHoldError):
            module.start_from_checkpoint_files(connection, store, generation_dir=str(bad),
                                               start_query=start, now_us=456)
        assert calls == []
        assert [reader.execute(q).fetchall() for q in table_queries] == before
        observed = module.observe_checkpoint_files(str(root))
        assert observed['checkpoint_last_batch'] is None
        assert observed['spark_metadata_present'] is False
        assert observed['checkpoint_offsets_batch0_present'] is False
        if should_raise:
            with pytest.raises(RuntimeError) as caught:
                module.start_from_checkpoint_files(connection, store, generation_dir=str(root),
                                                   start_query=start, now_us=456)
            assert caught.value is failure
        else:
            assert module.start_from_checkpoint_files(
                connection, store, generation_dir=str(root), start_query=start, now_us=456) is result
        assert calls == ['callback-after-visible-commit']
        after_start = reader.execute(progress).fetchall()
        assert reader.execute(intent, (store.query_name,)).fetchone() == (456,)
        with pytest.raises(CheckpointHoldError):
            module.start_from_checkpoint_files(connection, store, generation_dir=str(root),
                                               start_query=start, now_us=789)
        assert calls == ['callback-after-visible-commit']
        assert reader.execute(progress).fetchall() == after_start


def test_parent_v1_synthetic_log_files(parent_files):
    """부모만 합성 물리 파일로 v1 부분집합을 관측한다. 생성주체는 Spark가 아니다."""
    from ingest.stream_checkpoint import CheckpointHoldError
    for state in ('metadata_only', 'offset0', 'commit0', 'half_commit', 'logs_no_metadata'):
        root = _fresh(parent_files, state)
        cp = root / 'checkpoint'
        if state != 'logs_no_metadata':
            (cp / 'metadata').write_bytes(_METADATA)
        if state in {'offset0', 'commit0', 'logs_no_metadata'}:
            (cp / 'offsets').mkdir()
            (cp / 'offsets/0').write_bytes(_OFFSET0)
        if state in {'commit0', 'half_commit'}:
            (cp / 'commits').mkdir()
            (cp / 'commits/0').write_bytes(_COMMIT0)
        before = {str(p.relative_to(root)): p.read_bytes()
                  for p in root.rglob('*') if p.is_file()}
        if state in {'half_commit', 'logs_no_metadata'}:
            with pytest.raises(CheckpointHoldError):
                _io().observe_checkpoint_files(str(root))
        else:
            observed = _io().observe_checkpoint_files(str(root))
            assert observed['spark_metadata_present'] is True
            assert observed['checkpoint_last_batch'] == (0 if state == 'commit0' else None)
            assert observed['checkpoint_offsets_batch0_present'] == (state != 'metadata_only')
        assert before == {str(p.relative_to(root)): p.read_bytes()
                          for p in root.rglob('*') if p.is_file()}

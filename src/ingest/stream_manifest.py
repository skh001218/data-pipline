"""Caller-owned producer metadata; durable observations, never a PASS verdict.

Only descriptor consistency is checked: no lake files, SDK, clocks or services
are read. A failed or unfinished generation is preserved and cannot be resumed.
"""
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import PurePosixPath
import re
import stat
from contextlib import contextmanager

from ingest.fault_identity import _validate_json_value, input_fingerprint
from ingest.stream_checkpoint import _int64
from ingest.stream_replay import replay_event_us
from ingest.stream_wire import _EVENT_ID

_SHA = re.compile(r'[0-9a-f]{64}')
_HEADER_KEYS = {'kind', 'version', 'run_generation', 'topic', 'partition',
                'start_offset', 'mode', 'T0_us', 't0_us', 'num', 'den',
                'source_range', 'fault_config'}
_SOURCE_KEYS = {'source_file_id', 'bronze_run_id', 'dataset', 'partitions',
                'input_fingerprint', 'time_range_original_us', 'order',
                'selected_count', 'selected_ids_sha256'}
_FAULTS = {'none', 'resend', 'delay', 'future', 'malformed'}


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _text(value):
    return type(value) is str and bool(value) and '\x00' not in value


def _sha(value):
    return type(value) is str and _SHA.fullmatch(value) is not None


def _keys(value, keys):
    return type(value) is dict and value.keys() == keys


def _validate_header(header):
    _require(_keys(header, _HEADER_KEYS), 'invalid header fields')
    _require(header['kind'] == 'header' and type(header['version']) is int
             and header['version'] == 1, 'invalid manifest version')
    gen = header['run_generation']
    _require(type(gen) is str and re.fullmatch(r'[A-Za-z0-9_-]+', gen)
             is not None, 'invalid generation')
    _require(header['topic'] == 'shop.events.replay.' + gen
             and len(header['topic']) <= 249, 'invalid topic')
    _require(type(header['partition']) is int and header['partition'] == 0,
             'invalid partition')
    _require(_int64(header['start_offset']) and header['mode'] == 'interval',
             'invalid start offset or mode')
    replay_event_us(T0_us=header['T0_us'], t0_us=header['t0_us'],
                    original_us=header['t0_us'], num=header['num'], den=header['den'])
    source = header['source_range']
    _require(_keys(source, _SOURCE_KEYS), 'invalid source_range fields')
    _require(_sha(source['source_file_id']) and _sha(source['input_fingerprint'])
             and _sha(source['selected_ids_sha256']), 'invalid source SHA256')
    # Same path-component grammar as lake staging run names; no backend import.
    _require(type(source['bronze_run_id']) is str and re.fullmatch(
        r'[A-Za-z0-9][A-Za-z0-9_.=-]*', source['bronze_run_id']) is not None,
        'invalid bronze_run_id')
    _require(source['dataset'] == 'bronze_real'
             and source['order'] == 'original_us,source_event_id',
             'invalid source dataset or order')
    bounds = source['time_range_original_us']
    _require(type(bounds) is list and len(bounds) == 2
             and all(_int64(v) for v in bounds) and bounds[1] > bounds[0],
             'invalid source time range')
    _require(bounds[0] <= header['t0_us'] < bounds[1], 't0 outside source range')
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    try:
        first = (epoch + timedelta(microseconds=bounds[0])).date()
        last = (epoch + timedelta(microseconds=bounds[1] - 1)).date()
    except OverflowError as exc:
        raise ValueError('source range exceeds calendar') from exc
    parts = source['partitions']
    _require(type(parts) is list and bool(parts), 'missing source partitions')
    seen = set()
    total = 0
    for part in parts:
        _require(_keys(part, {'partition', 'version', 'rows'}), 'invalid partition fields')
        name = part['partition']
        _require(type(name) is str and re.fullmatch(r'event_date=[0-9]{4}-[0-9]{2}-[0-9]{2}', name)
                 is not None and name not in seen, 'invalid or duplicate date partition')
        _require(_text(part['version']) and type(part['rows']) is int
                 and part['rows'] >= 0, 'invalid partition version or rows')
        seen.add(name)
        total += part['rows']
    # Compare count and membership without constructing an unbounded date range.
    _require(len(seen) == (last - first).days + 1, 'partition date coverage differs')
    for name in seen:
        try:
            day = datetime.strptime(name[11:], '%Y-%m-%d').date()
        except ValueError as exc:
            raise ValueError('invalid partition date') from exc
        _require(first <= day <= last, 'partition date outside source range')
    count = source['selected_count']
    _require(type(count) is int and 0 < count <= total, 'invalid selected_count')
    faults = header['fault_config']
    _require(type(faults) is dict, 'invalid fault_config')
    _validate_json_value(faults)
    if faults:
        _require(_keys(faults, {'seed', 'ratios'}) and type(faults['seed']) is int
                 and type(faults['ratios']) is dict, 'explicit seed and ratios required')
    return source


def _validate_inputs(header, manifest_rows, selected_events):
    source = _validate_header(header)
    rows = []
    paths = {}
    for row in manifest_rows:
        _require(type(row) in (list, tuple) and len(row) == 5
                 and all(type(v) is str for v in row), 'invalid manifest row')
        row = list(row)
        dataset, partition, version, name, digest = row
        path = PurePosixPath(name)
        _require(bool(name) and '\x00' not in name and '\\' not in name
                 and path.parts and not path.is_absolute() and '..' not in path.parts
                 and path.as_posix() == name and _sha(digest), 'invalid file path or SHA256')
        key = (dataset, partition, version)
        names = paths.setdefault(key, set())
        _require(name not in names and not any(p in names for p in
                 (str(parent) for parent in path.parents))
                 and not any(path in PurePosixPath(p).parents for p in names),
                 'duplicate or overlapping file path')
        names.add(name)
        rows.append(row)
    expected = {('bronze_real', p['partition'], p['version']) for p in source['partitions']}
    _require(set(paths) == expected, 'manifest partition versions differ')
    _require(input_fingerprint(rows) == source['input_fingerprint'], 'input fingerprint differs')
    ids = set()
    previous = None
    minimum = None
    start, end = source['time_range_original_us']
    for event in selected_events:
        _require(_keys(event, {'source_event_id', 'original_us'}), 'invalid selected metadata')
        eid, original = event['source_event_id'], event['original_us']
        _require(type(eid) is str and _EVENT_ID.fullmatch(eid) is not None,
                 'invalid source event ID')
        _require(_int64(original) and start <= original < end, 'selected time outside range')
        key = (original, eid)
        _require(eid not in ids and (previous is None or previous < key),
                 'duplicate or unordered selected event')
        if minimum is None:
            minimum = original
        ids.add(eid)
        previous = key
    _require(len(ids) == source['selected_count'] and minimum == header['t0_us'],
             'selected count or minimum time differs')
    digest = hashlib.sha256('\n'.join(sorted(ids)).encode('utf-8')).hexdigest()
    _require(digest == source['selected_ids_sha256'], 'selected IDs checksum differs')
    return ids


def _path_parts(path):
    raw = os.fspath(path)
    _require(type(raw) is str and raw.startswith('/') and '\x00' not in raw
             and '\\' not in raw, 'expected absolute WSL path')
    parts = raw.split('/')[1:]
    _require(parts and parts[0] != 'mnt'
             and all(p not in ('', '.', '..') for p in parts), 'invalid path component')
    return parts


@contextmanager
def _parent(parts):
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            old, fd = fd, child
            os.close(old)
        yield fd
    except BaseException:
        try:
            os.close(fd)
        except BaseException:
            pass
        raise
    else:
        os.close(fd)


class _State:
    def __init__(self, header, selected=None):
        self.header = header
        self.selected = selected
        self.attempts = self.acks = self.errors = 0
        self.pending = None
        self.ack_offsets = []
        self.end = None

    def validate(self, event):
        _require(type(event) is dict and self.end is None, 'event after end or invalid event')
        kind = event.get('kind')
        if kind == 'attempt':
            _require(_keys(event, {'kind', 'seq', 'event_id', 'fault_kind'}), 'invalid attempt fields')
            _require(type(event['seq']) is int and event['seq'] == self.attempts
                     and self.pending is None and not self.errors, 'invalid attempt sequence')
            fault, eid = event['fault_kind'], event['event_id']
            _require(type(fault) is str and fault in _FAULTS, 'invalid fault_kind')
            _require(bool(self.header['fault_config']) or fault == 'none', 'fault config mismatch')
            _require((eid is None and fault == 'malformed') or
                     (type(eid) is str and _EVENT_ID.fullmatch(eid) is not None
                      and (self.selected is None or eid in self.selected)), 'invalid attempt ID')
        elif kind == 'ack':
            _require(_keys(event, {'kind', 'seq', 'topic', 'partition', 'offset'}), 'invalid ACK fields')
            _require(not self.errors and self.pending is not None
                     and type(event['seq']) is int and event['seq'] == self.pending
                     and event['topic'] == self.header['topic']
                     and type(event['partition']) is int and event['partition'] == 0
                     and _int64(event['offset'])
                     and event['offset'] == self.header['start_offset'] + self.acks,
                     'invalid ACK coordinates or sequence')
        elif kind == 'error':
            _require(event.keys() in ({'kind', 'seq', 'error_type', 'ack_state'},
                                     {'kind', 'seq', 'error_type', 'ack_state', 'phase'}),
                     'invalid error fields')
            _require(type(event['seq']) is int and (event['seq'] == self.attempts
                     or (self.pending is not None and event['seq'] == self.pending))
                     and _text(event['error_type']) and event['ack_state'] == 'unknown'
                     and ('phase' not in event or _text(event['phase'])), 'invalid error metadata')
        elif kind == 'end':
            _require(_keys(event, {'kind', 'end_offset_exclusive', 'captured_by',
                                  'captured_at_us', 'producer_stopped'}), 'invalid end fields')
            offset = event['end_offset_exclusive']
            _require(event['producer_stopped'] is True and _text(event['captured_by'])
                     and _int64(event['captured_at_us']) and _int64(offset)
                     and offset >= self.header['start_offset'] + self.acks,
                     'invalid end observation')
        else:
            raise ValueError('unknown manifest record kind')

    def commit(self, event):
        kind = event['kind']
        if kind == 'attempt':
            self.pending = self.attempts
            self.attempts += 1
        elif kind == 'ack':
            self.acks += 1
            self.pending = None
            self.ack_offsets.append(event['offset'])
        elif kind == 'error':
            self.errors += 1
        else:
            self.end = event

    def summary(self):
        return dict(header=self.header, attempts=self.attempts, acks=self.acks,
                    errors=self.errors, unacked=self.attempts - self.acks,
                    ack_offsets=self.ack_offsets, end=self.end,
                    capture_complete=self.end is not None)


class _Writer:
    def __init__(self, stream, header, selected, attempt_metadata):
        self._stream = stream
        self._state = _State(header, selected)
        self._metadata = attempt_metadata
        self._failed = False
        self._busy = False

    def _append(self, event):
        payload = (json.dumps(event, ensure_ascii=True, allow_nan=False,
                              separators=(',', ':')) + '\n').encode('utf-8')
        written = self._stream.write(payload)
        if written != len(payload):
            raise OSError('short manifest write')
        self._stream.flush()
        os.fsync(self._stream.fileno())

    def _record(self, build):
        _require(not self._failed and not self._stream.closed and not self._busy,
                 'manifest writer is closed or failed')
        self._busy = True
        try:
            event = build()
            self._state.validate(event)
            self._append(event)
            self._state.commit(event)
        except BaseException:
            self._failed = True
            raise
        finally:
            self._busy = False

    def on_event(self, event):
        def build():
            _require(type(event) is dict and self._state.end is None,
                     'event after end or invalid callback event')
            result = copy.deepcopy(event)
            if result.get('kind') == 'attempt':
                _require(_keys(result, {'kind', 'seq'}) and type(result['seq']) is int
                         and result['seq'] == self._state.attempts
                         and self._state.pending is None and not self._state.errors,
                         'invalid attempt callback')
                meta = self._metadata(result['seq'])
                _require(_keys(meta, {'event_id', 'fault_kind'}), 'invalid attempt_metadata')
                result.update(copy.deepcopy(meta))
            return result
        self._record(build)

    def record_end(self, *, end_offset_exclusive, captured_by, captured_at_us,
                   producer_stopped):
        self._record(lambda: dict(kind='end', end_offset_exclusive=end_offset_exclusive,
                                 captured_by=captured_by, captured_at_us=captured_at_us,
                                 producer_stopped=producer_stopped))

    def close(self):
        self._stream.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        if exc_type is None:
            self.close()
        else:
            try:
                self.close()
            except BaseException:
                pass
        return False


def create_producer_manifest(path, *, header, manifest_rows, selected_events,
                             attempt_metadata):
    """Validate all caller metadata before exclusively creating a durable header."""
    parts = _path_parts(path)
    header = copy.deepcopy(header)
    selected = _validate_inputs(header, manifest_rows, selected_events)
    _require(callable(attempt_metadata), 'attempt_metadata must be callable')
    with _parent(parts) as parent:
        fd = os.open(parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=parent)
        stream = None
        try:
            _require(stat.S_ISREG(os.fstat(fd).st_mode), 'manifest must be regular file')
            # Unbuffered output prevents close() retrying a failed buffered write.
            stream = os.fdopen(fd, 'wb', buffering=0)
            writer = _Writer(stream, header, selected, attempt_metadata)
            writer._append(header)
            os.fsync(parent)
            return writer
        except BaseException:
            try:
                if stream is None:
                    os.close(fd)
                else:
                    stream.close()
            except BaseException:
                pass
            raise


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, 'duplicate JSON key')
        result[key] = value
    return result


def _constant(value):
    raise ValueError('invalid JSON constant')


def read_producer_manifest(path):
    """Read strict JSONL facts; this cannot certify fsync, source pins or shutdown."""
    parts = _path_parts(path)
    with _parent(parts) as parent:
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        stream = None
        try:
            _require(stat.S_ISREG(os.fstat(fd).st_mode), 'manifest must be regular file')
            stream = os.fdopen(fd, 'rb')
            state = None
            for line in stream:
                _require(line.endswith(b'\n'), 'truncated manifest line')
                event = json.loads(line.decode('utf-8'), object_pairs_hook=_pairs,
                                   parse_constant=_constant)
                if state is None:
                    _validate_header(event)
                    state = _State(event)
                else:
                    state.validate(event)
                    state.commit(event)
            _require(state is not None, 'missing manifest header')
            return state.summary()
        finally:
            if stream is None:
                os.close(fd)
            else:
                stream.close()

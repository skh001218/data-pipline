"""Hydrate the latest-window Redis cache from checked R5 close rows."""

from base64 import urlsafe_b64encode
import json

from ingest.realtime_close_store import _FIELDS, _FINAL_BIT, _METRICS

_UINT64_LIMIT = 1 << 64
_ROW_FIELDS = frozenset(_FIELDS)

# Match MartSink's atomic update. Lua numbers cannot represent UInt64 revisions
# exactly, so compare canonical decimal strings by length and then lexically.
_UPDATE_LATEST = """
local function greater(a, b)
    return #a > #b or (#a == #b and a > b)
end
local current = redis.call('HMGET', KEYS[1], 'window_start', 'revision')
if not current[1] or greater(ARGV[1], current[1])
    or (ARGV[1] == current[1] and greater(ARGV[2], current[2])) then
    redis.call('HSET', KEYS[1], 'window_start', ARGV[1], 'revision', ARGV[2], 'row', ARGV[3])
    return 1
end
return 0
"""


def sync_final_cache(rows, client):
    """Validate a close snapshot, then offer its newest row per key to Redis."""
    latest = {}
    for row in rows:
        if not isinstance(row, dict) or row.keys() != _ROW_FIELDS or row['status'] != 'final':
            raise ValueError('expected a final mart row')

        metric = row['metric']
        if not isinstance(metric, str) or metric not in _METRICS:
            raise ValueError('unknown mart metric')
        step = _METRICS[metric]
        start, end = row['window_start'], row['window_end']
        if (type(start) is not int or type(end) is not int
                or not 0 <= start < end < _UINT64_LIMIT or start % step or end != start + step):
            raise ValueError('invalid mart window')

        revision = row['revision']
        if type(revision) is not int or not _FINAL_BIT <= revision < _UINT64_LIMIT:
            raise ValueError('invalid final revision')

        dimension, result = row['dimension'], row['result']
        updated_at, job_version = row['updated_at'], row['job_version']
        if (not isinstance(dimension, str) or not isinstance(result, dict)
                or type(updated_at) is not int or not 0 <= updated_at < _FINAL_BIT
                or not isinstance(job_version, str) or not job_version):
            raise ValueError('invalid final mart payload')

        key = f'rt:latest:{metric}'
        if dimension:
            segment = urlsafe_b64encode(dimension.encode('utf-8')).decode('ascii').rstrip('=')
            key += ':' + segment

        # Serialize every row before writing so even a rejected older row leaves Redis untouched.
        wire_result = json.dumps(result, allow_nan=False, separators=(',', ':'))
        row_json = json.dumps(dict(row, result=wire_result), allow_nan=False, separators=(',', ':'))
        order = (start, revision)
        if key not in latest or order > latest[key][0]:
            latest[key] = (order, row_json)

    for key, ((start, revision), row_json) in latest.items():
        client.eval(_UPDATE_LATEST, 1, key, str(start), str(revision), row_json)

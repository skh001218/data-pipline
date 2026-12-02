from copy import deepcopy
import json

import pytest

from ingest.realtime_final_cache import sync_final_cache


FINAL_BIT = 1 << 63
UINT64_MAX = (1 << 64) - 1
STEP = 60_000
START = 1_767_312_000_000
EVENTS_KEY = 'rt:latest:events_1m'


def final_row(start=START, revision=FINAL_BIT, **fields):
    return dict(metric='events_1m', window_start=start, window_end=start + STEP,
                dimension='', revision=revision, result={'count': 2}, status='final',
                updated_at=START + 42, job_version='r5-v1') | fields


class FakeRedis:
    def __init__(self, fail_after=None):
        self.calls = []
        self.updates = []
        self.hashes = {}
        self.fail_after = fail_after

    def eval(self, script, numkeys, key, window_start, revision, row_json):
        assert numkeys == 1
        assert 'HMGET' in script and 'HSET' in script and 'tonumber' not in script
        assert window_start == str(int(window_start))
        assert revision == str(int(revision))
        self.calls.append(key)
        current = self.hashes.get(key)
        incoming = (int(window_start), int(revision))
        if current and incoming <= (int(current['window_start']), int(current['revision'])):
            return 0
        self.hashes[key] = dict(window_start=window_start, revision=revision, row=row_json)
        self.updates.append(key)
        if len(self.updates) == self.fail_after:
            raise ConnectionError('Redis applied the update before the connection failed')
        return 1


def test_reduces_by_key_and_preserves_final_wire_fields():
    newest = final_row(START + STEP, FINAL_BIT + 1, result={'labels': ['한글']})
    dimension = final_row(dimension='💩')
    top = final_row(metric='top_products_5m', window_end=START + 300_000)
    rows = [newest, dimension, final_row(START, UINT64_MAX), top,
            final_row(START + STEP, FINAL_BIT)]
    original = deepcopy(rows)
    redis = FakeRedis()

    sync_final_cache(iter(rows), redis)

    assert sorted(redis.calls) == sorted([EVENTS_KEY, EVENTS_KEY + ':8J-SqQ',
                                         'rt:latest:top_products_5m'])
    cached = redis.hashes[EVENTS_KEY]
    assert cached['window_start'] == str(START + STEP)
    assert cached['revision'] == str(FINAL_BIT + 1)
    wire = json.loads(cached['row'])
    assert isinstance(wire['result'], str)
    assert (wire | {'result': json.loads(wire['result'])}) == newest
    assert rows == original


def test_precision_and_order_against_existing_cache():
    redis = FakeRedis()
    redis.hashes[EVENTS_KEY] = dict(window_start=str(START), revision=str(FINAL_BIT - 1),
                                    row='provisional')

    sync_final_cache([final_row()], redis)
    sync_final_cache([final_row(revision=FINAL_BIT + 1)], redis)
    assert redis.hashes[EVENTS_KEY]['revision'] == str(FINAL_BIT + 1)
    assert redis.updates == [EVENTS_KEY, EVENTS_KEY]

    sync_final_cache([final_row(revision=UINT64_MAX)], redis)
    sync_final_cache([final_row(START + STEP)], redis)
    sync_final_cache([final_row(revision=UINT64_MAX)], redis)
    assert redis.hashes[EVENTS_KEY]['window_start'] == str(START + STEP)
    assert redis.hashes[EVENTS_KEY]['revision'] == str(FINAL_BIT)
    assert redis.updates == [EVENTS_KEY] * 4


def test_retry_after_an_ambiguous_write():
    redis = FakeRedis(fail_after=1)
    rows = [final_row(), final_row(dimension='a')]

    with pytest.raises(ConnectionError):
        sync_final_cache(rows, redis)
    sync_final_cache(rows, redis)
    saved = deepcopy(redis.hashes)
    sync_final_cache(rows, redis)

    assert redis.hashes == saved
    assert redis.updates == [EVENTS_KEY, EVENTS_KEY + ':YQ']


@pytest.mark.parametrize('bad_fields', [
    {'metric': 'unknown'},
    {'window_start': -STEP, 'window_end': 0},
    {'window_start': START + 1, 'window_end': START + STEP + 1},
    {'window_end': START},
    {'window_end': START + 300_000},
    {'window_end': str(START + STEP)},
    {'window_end': 1 << 64},
    {'revision': FINAL_BIT - 1},
    {'revision': 1 << 64},
    {'revision': str(FINAL_BIT)},
    {'revision': True},
    {'status': 'provisional'},
    {'dimension': None},
    {'result': '{}'},
    {'result': {'count': float('nan')}},
    {'job_version': ''},
])
def test_rejects_an_invalid_row_even_after_a_valid_newer_row(bad_fields):
    redis = FakeRedis()

    with pytest.raises(ValueError):
        sync_final_cache([final_row(START + STEP), final_row(**bad_fields)], redis)

    assert redis.calls == []


def test_empty_snapshot_makes_no_redis_calls():
    redis = FakeRedis()

    sync_final_cache([], redis)

    assert redis.calls == []

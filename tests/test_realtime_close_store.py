from datetime import date
import json

import pytest

from ingest.realtime_close_store import CloseStore, day_start_ms, prepare_final

DAY = date(2026, 1, 2)
START = day_start_ms(DAY)
ROW = dict(metric='events_1m', window_start=START, window_end=START+60000,
           dimension='purchase', revision=7, result={'count': 2}, status='final',
           updated_at=START+42, job_version='r5-v1')


def test_final_version_has_reserved_precedence_and_preserves_input():
    actual, = prepare_final(DAY, [ROW])
    assert actual == ROW | {'revision': (1 << 63) + 7}
    assert ROW['revision'] == 7


@pytest.mark.parametrize('partial', [{'metric': 'unknown'}, {'window_start': START+1},
                                    {'status': 'provisional'}, {'revision': 1 << 63}])
def test_invalid_candidate_is_not_publishable(partial):
    with pytest.raises(ValueError):
        prepare_final(DAY, [ROW | partial])


def test_reject_duplicate_candidates():
    with pytest.raises(ValueError, match='duplicated'):
        prepare_final(DAY, [ROW, ROW])


def test_publisher_checks_readback_and_retries_without_reinserting(monkeypatch):
    store = CloseStore('http://127.0.0.1:18123', user='rt_local')
    calls = []
    current = [ROW | {'status': 'provisional'}]
    monkeypatch.setattr(store, 'read_day', lambda _: current.copy())

    def request(data, **params):
        calls.append(params)
        row = json.loads(data.splitlines()[1])
        current[:] = [row | {'result': json.loads(row['result'])}]
        return b''

    monkeypatch.setattr(store, '_request', request)
    assert store.publish_day(DAY, [ROW]) is True
    assert store.publish_day(DAY, [ROW]) is False
    assert calls == [{'async_insert': 0, 'wait_end_of_query': 1}]
    with pytest.raises(ValueError, match='forbidden'):
        store.publish_day(DAY, [ROW | {'result': {'count': 3}}])


def test_publish_refuses_to_drop_a_provisional_key(monkeypatch):
    store = CloseStore('http://127.0.0.1:18123', user='rt_local')
    monkeypatch.setattr(store, 'read_day', lambda _: [ROW | {'status': 'provisional', 'dimension': 'view'}])
    with pytest.raises(ValueError, match='does not cover'):
        store.publish_day(DAY, [ROW])

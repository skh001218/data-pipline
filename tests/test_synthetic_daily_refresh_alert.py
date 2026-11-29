"""실제 일별 합성 갱신의 차이만 잠금 안의 로컬 수신기로 전달한다."""
from dataclasses import replace
from datetime import date
import multiprocessing
import os
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_daily_refresh as api
from generalization.source_v2.daily_aggregate_candidate import DailyAggregateCandidate
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_local_daily_refresh import (
    _refresh, _DELETED, _OLD, _UNTOUCHED, _UPDATED, _CHANGES,
)


D5, D6 = '2026-02-05', '2026-02-06'
EXTRA = ('other', D6 + 'T00:00:00Z', -8)
PAYLOAD = ((date(2026, 2, 5), ('amount_minor_sum',)),
           (date(2026, 2, 6), ('event_count', 'amount_minor_sum')))


def inputs():
    config = _load(SYNTHETIC)
    prior = api.prepare_daily_aggregate(config, 'daily_event_totals',
                                        (_DELETED, _OLD, _UNTOUCHED, EXTRA)).rows
    prior = tuple((day, 3, 99) if day == D6 else (day, count, 99) if day == D5
                  else (day, count, total) for day, count, total in prior)
    return config, prior


def attempt(config, prior, **kwargs):
    return api.refresh_synthetic_daily(
        config, _UPDATED + (EXTRA,), prior,
        events=(("moved", "p", 10), ("keep", "q", 12)), versions=(("p", 20, None),),
        changes=_CHANGES,
        confirmed_event_times=(), changed_product_keys=('p',), key_verified=True, **kwargs)


def test_real_multiday_and_single_comparison_receipt_identity(tmp_path):
    config, prior = inputs()
    snapshot = tuple(prior)
    baseline = attempt(config, prior, scratch=tmp_path)
    alerts, receipts = [], []
    real = api._refresh_synthetic_daily
    class Rows(tuple):
        comparisons = 0
        def __ne__(self, other):
            self.comparisons += 1
            return super().__ne__(other)
    full_rows = Rows(api.prepare_daily_aggregate(config, 'daily_event_totals', _UPDATED + (EXTRA,)).rows)
    prepare = api.prepare_daily_aggregate
    def observed(*args):
        candidate = prepare(*args)
        return replace(candidate, rows=full_rows) if args[2] == _UPDATED + (EXTRA,) else candidate
    def capture(*args, **kwargs):
        result = real(*args, **kwargs)
        receipts.append(result)
        return result
    with patch.object(api, 'prepare_daily_aggregate', side_effect=observed) as prepared, \
         patch.object(api, '_refresh_synthetic_daily', side_effect=capture), \
         patch.object(api, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
        result = attempt(config, prior, scratch=tmp_path, on_mismatch=alerts.append)
    assert result is receipts[0] and result == baseline
    assert alerts == [PAYLOAD] and full_rows.comparisons == 1
    assert prepared.call_count == 2 and lock.call_count == 1
    assert prepared.call_args_list[0].args[2] == (_UPDATED[0],)
    assert result.rows == () and result.publication_allowed is False and result.published_at is None
    assert prior == snapshot and all(a is b for a, b in zip(prior, snapshot))
    assert baseline == attempt(config, prior, scratch=tmp_path)
    with pytest.raises(TypeError):
        alerts[0][0] = ('changed', ())
    print('real drift: days=2; alerts=1; prepare=2; tuple comparison=1; lock=1; receipt/prior/previous=preserved')


@pytest.mark.parametrize('kind', ['match', 'missing', 'duplicate', 'noncanonical', 'invalid_day',
                                  'mixed', 'full_missing', 'full_duplicate', 'incomparable'])
def test_keys_and_numeric_fields_only(tmp_path, kind):
    config = _load(SYNTHETIC)
    prior = api.prepare_daily_aggregate(config, 'daily_event_totals', (_DELETED, _OLD, _UNTOUCHED)).rows
    if kind == 'missing':
        prior += ((D6, 1, 9),)
    elif kind == 'duplicate':
        prior += ((D5, 8, 99),)
    elif kind in ('noncanonical', 'invalid_day'):
        prior += ((('20260205' if kind == 'noncanonical' else '2026-02-30'), 9, 99),)
    elif kind == 'mixed':
        prior = tuple((day, count, 99) if day == D5 else (day, count, value)
                      for day, count, value in prior) + ((D6, 9, 99),)
    alerts = []
    prepare = api.prepare_daily_aggregate
    def full(*args):
        result = prepare(*args)
        if args[2] == _UPDATED:
            if kind == 'full_missing':
                return replace(result, rows=tuple(r for r in result.rows if r[0] != D5))
            if kind == 'full_duplicate':
                return replace(result, rows=result.rows + ((D5, 9, 99),))
            if kind == 'incomparable':
                return replace(result, rows=tuple((d, None, True) if d == D5 else (d, c, v)
                                                   for d, c, v in result.rows))
        return result
    with patch.object(api, 'prepare_daily_aggregate', side_effect=full) as prepared:
        result = _refresh(config, prior, scratch=tmp_path, on_mismatch=alerts.append)
    assert result.status == ('matched_offline' if kind == 'match' else 'mismatch_offline')
    assert alerts == ([PAYLOAD[:1]] if kind == 'mixed' else [])
    assert prepared.call_count == 2
    if kind == 'match':
        assert result.rows[-1] is prior[-1]
    print(f'keys={kind}; status={result.status}; alerts={len(alerts)}; prepare=2')


@pytest.mark.parametrize('kind', ['plan', 'input', 'slice', 'full', 'lock'])
def test_refusal_without_alert(tmp_path, kind):
    config, prior = inputs()
    options = {'key_verified': False} if kind == 'plan' else {}
    if kind == 'input':
        prior = (('bad', True, 1),)
    if kind == 'lock':
        tmp_path.chmod(0o755)
    alerts = []
    prepare = api.prepare_daily_aggregate
    count = 0
    def observed(*args):
        nonlocal count
        count += 1
        if count == (1 if kind == 'slice' else 2) and kind in ('slice', 'full'):
            return DailyAggregateCandidate('failed_candidate', 'synthetic_refusal')
        return prepare(*args)
    with patch.object(api, 'prepare_daily_aggregate', side_effect=observed):
        result = _refresh(config, prior, scratch=tmp_path, on_mismatch=alerts.append, **options)
    assert result.status == 'failed_offline' and alerts == []
    assert count == {'plan': 0, 'input': 0, 'slice': 1, 'full': 2, 'lock': 0}[kind]
    print(f'refusal={kind}; alerts=0; prepare={count}')


@pytest.mark.parametrize('failure', [RuntimeError('sink'), OSError('sink'), ValueError('sink'), KeyboardInterrupt('sink')])
def test_sink_failure_and_existing_result_preserved(tmp_path, failure):
    config, prior = inputs()
    baseline = attempt(config, prior, scratch=tmp_path)
    calls, assembled = [], []
    receipt_type = api.LocalRefreshReceipt
    def receipt(*args, **kwargs):
        result = receipt_type(*args, **kwargs)
        assembled.append(result)
        return result
    def sink(payload):
        # 수신 시점에 이미 기존 receipt 조립이 끝났으며 같은 객체를 반환한다.
        assert assembled[-1] == baseline
        calls.append(payload)
        raise failure
    with patch.object(api, 'LocalRefreshReceipt', side_effect=receipt), \
         patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as prepared:
        if isinstance(failure, Exception):
            result = attempt(config, prior, scratch=tmp_path, on_mismatch=sink)
            assert result == baseline and result is assembled[-1]
        else:
            with pytest.raises(type(failure)) as caught:
                attempt(config, prior, scratch=tmp_path, on_mismatch=sink)
            assert caught.value is failure
    assert calls == [PAYLOAD] and prepared.call_count == 2
    assert attempt(config, prior, scratch=tmp_path) == baseline
    print(f'sink={type(failure).__name__}; calls=1; no_retry; previous_result=preserved; lock=recovered')


@pytest.mark.parametrize('failure', [OSError('compute'), ValueError('compute'), RuntimeError('compute')])
def test_calculation_exception_identity(tmp_path, failure):
    config, prior = inputs()
    alerts = []
    with patch.object(api, 'prepare_daily_aggregate', side_effect=failure), pytest.raises(type(failure)) as caught:
        attempt(config, prior, scratch=tmp_path, on_mismatch=alerts.append)
    assert caught.value is failure and alerts == []
    assert attempt(config, prior, scratch=tmp_path).status == 'mismatch_offline'
    print(f'calculation={type(failure).__name__}; identity=preserved; alerts=0; lock=recovered')


def contender(channel, scratch, prior):
    with channel:
        for _ in range(2):
            assert channel.poll(10) and channel.recv() == 'run'
            alerts = []
            with patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as prepared:
                result = attempt(_load(SYNTHETIC), prior, scratch=scratch, on_mismatch=alerts.append)
            channel.send((os.getpid(), result.status, prepared.call_count, alerts))


def test_real_process_contention_in_sink(tmp_path):
    config, prior = inputs()
    ctx = multiprocessing.get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=contender, args=(child, tmp_path, prior))
    process.start()
    child.close()
    received = []
    def sink(payload):
        received.append(payload)
        parent.send('run')
        assert parent.poll(10)
        pid, status, prepares, alerts = parent.recv()
        assert pid != os.getpid()
        assert (status, prepares, alerts) == ('skipped_overlap', 0, [])
    try:
        with patch.object(api, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
            result = attempt(config, prior, scratch=tmp_path, on_mismatch=sink)
        assert result.status == 'mismatch_offline' and received == [PAYLOAD] and lock.call_count == 1
        inode = (tmp_path / 'daily_event_totals.lock').stat().st_ino
        parent.send('run')
        assert parent.poll(10)
        pid, status, prepares, alerts = parent.recv()
        assert (pid, status, prepares, alerts) == (process.pid, 'mismatch_offline', 2, [PAYLOAD])
        assert (tmp_path / 'daily_event_totals.lock').stat().st_ino == inode
        process.join(10)
        assert process.exitcode == 0
        print('real process: sink holds original lock; contender prepare=alerts=0; after release prepare=2 alerts=1; inode=preserved')
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(5)


def test_default_disconnected_never_projects_dates(tmp_path):
    config, prior = inputs()
    baseline = attempt(config, prior, scratch=tmp_path)
    with patch.object(api, 'date') as dates, \
         patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as prepared:
        assert attempt(config, prior, scratch=tmp_path) == baseline
    dates.fromisoformat.assert_not_called()
    assert prepared.call_count == 2
    print('default disconnected: projection=alerts=0; prepare=2; receipt=preserved')

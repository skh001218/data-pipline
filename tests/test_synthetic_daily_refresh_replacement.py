"""원본 합성 이벤트로 검증한 일별 교체 제안과 기존 계약을 확인한다."""
from dataclasses import replace
from datetime import date, datetime
import multiprocessing
import os
from unittest.mock import patch

import pytest

from generalization.source_v2 import local_daily_refresh as api
from generalization.source_v2.daily_aggregate import generate_daily_aggregate
from generalization.source_v2.daily_aggregate_candidate import DailyAggregateCandidate
from generalization.source_v2.month_window_boundary import UTCObservationRange
from test_synthetic_daily_refresh_alert import inputs, PAYLOAD, EXTRA
from test_synthetic_local_daily_refresh import _UPDATED, _CHANGES


SCOPE = UTCObservationRange(date(2026, 1, 1), date(2026, 3, 1))
RAW = _UPDATED + (EXTRA,)


def oracle(raw):
    # SQL·기존 기대값 헬퍼나 대조 결과를 재사용하지 않는 원본 오라클이다.
    totals = {}
    for _, timestamp, amount in raw:
        day = datetime.fromisoformat(timestamp).date().isoformat()
        count, total = totals.get(day, (0, 0))
        totals[day] = count + 1, total + amount
    return tuple((day, count, total) for day, (count, total) in sorted(totals.items()))


def call(config, prior, **options):
    identity = generate_daily_aggregate(config, 'daily_event_totals').definition_identity
    kwargs = dict(events=(("moved", "p", 10), ("keep", "q", 12)),
                  versions=(("p", 20, None),), changes=_CHANGES,
                  confirmed_event_times=(), changed_product_keys=('p',), key_verified=True,
                  incremental_definition_identity=identity, full_definition_identity=identity,
                  incremental_scope=SCOPE, full_scope=SCOPE)
    kwargs.update(options)
    return api.refresh_synthetic_daily_with_replacement(config, RAW, prior, **kwargs)


def verifier(identity, scope, rows):
    assert rows == oracle(RAW)
    return api.SyntheticDailyReplacementEvidence(identity, scope, rows)


def test_independent_full_tuple_and_shared_projection(tmp_path):
    config, prior = inputs()
    saved = tuple(prior)
    alerts, seen, receipts = [], [], []
    real = api._refresh_synthetic_daily
    prepare = api.prepare_daily_aggregate
    identity = prepare(config, 'daily_event_totals', RAW).definition_identity
    full = prepare(config, 'daily_event_totals', RAW).rows
    def prepare_once(*args):
        result = prepare(*args)
        return replace(result, rows=full) if args[2] is RAW else result
    def capture(*args, **kwargs):
        receipt = real(*args, **kwargs)
        receipts.append(receipt)
        return receipt
    def verify(i, s, rows):
        seen.append(rows)
        assert i == identity and s == SCOPE and rows is full
        return verifier(i, s, rows)
    with patch.object(api, 'prepare_daily_aggregate', side_effect=prepare_once) as prepared, \
         patch.object(api, '_refresh_synthetic_daily', side_effect=capture), \
         patch.object(api, '_daily_mismatches', wraps=api._daily_mismatches) as projected, \
         patch.object(api, 'run_synthetic_refresh_once', wraps=api.run_synthetic_refresh_once) as locked:
        result = call(config, prior, scratch=tmp_path, verify_full=verify, on_mismatch=alerts.append)
    assert result.receipt is receipts[0]
    assert result.receipt.status == 'mismatch_offline' and result.receipt.rows == ()
    assert result.replacement_candidate is full and seen == [full]
    assert all(a is b for a, b in zip(result.replacement_candidate, full))
    assert alerts == [PAYLOAD] and projected.call_count == 1 and locked.call_count == 1
    assert prepared.call_count == 2
    assert prior == saved and all(a is b for a, b in zip(prior, saved))
    print('independent raw oracle; exact full tuple/rows; projection=1; refresh prepare=2; lock=1; receipt/prior preserved')


@pytest.mark.parametrize('kind', ['none', 'copy', 'row_copy', 'partial', 'reverse', 'old',
                                  'wrong_definition', 'wrong_scope', 'untyped'])
def test_evidence_refused_but_alert_preserved(tmp_path, kind):
    config, prior = inputs()
    previous = []
    def save(i, s, rows):
        evidence = verifier(i, s, rows)
        previous.append(evidence)
        return evidence
    call(config, prior, scratch=tmp_path, verify_full=save)
    def verify(i, s, rows):
        evidence = verifier(i, s, rows)
        if kind == 'none':
            return None
        if kind == 'old':
            return previous[0]
        if kind == 'wrong_definition':
            return replace(evidence, definition_identity=replace(i, contract_version=999))
        if kind == 'wrong_scope':
            return replace(evidence, observation_scope=UTCObservationRange(date(2026, 1, 2), SCOPE.end))
        if kind == 'untyped':
            return (i, s, rows)
        replacement = {'copy': tuple(list(rows)),
                       'row_copy': tuple(tuple(list(row)) for row in rows),
                       'partial': rows[:1], 'reverse': rows[::-1]}[kind]
        return replace(evidence, full_rows=replacement)
    alerts = []
    result = call(config, prior, scratch=tmp_path, verify_full=verify, on_mismatch=alerts.append)
    assert result.replacement_candidate is None and alerts == [PAYLOAD]
    assert result.receipt.status == 'mismatch_offline'
    print(f'evidence={kind}; candidate=None; existing alert preserved')


@pytest.mark.parametrize('kind', ['unknown_scope', 'scope_mismatch', 'unknown_definition',
                                  'declared_definition', 'slice_definition', 'full_definition',
                                  'prior_outside', 'raw_outside', 'slice_outside', 'full_outside',
                                  'change_outside', 'confirmation_outside', 'noncanonical',
                                  'duplicate', 'mutable_full'])
def test_scope_and_actual_definition_refusal(tmp_path, kind):
    config, prior = inputs()
    options = {}
    if kind == 'unknown_scope':
        options['full_scope'] = None
    elif kind == 'scope_mismatch':
        options['incremental_scope'] = UTCObservationRange(date(2026, 1, 2), SCOPE.end)
    elif kind == 'unknown_definition':
        options['incremental_definition_identity'] = None
    elif kind == 'declared_definition':
        options['full_definition_identity'] = replace(generate_daily_aggregate(config, 'daily_event_totals').definition_identity, contract_version=999)
    elif kind == 'prior_outside':
        prior += (('2025-12-31', 1, 3),)
    elif kind == 'change_outside':
        options['changes'] = (replace(_CHANGES[0], before=datetime.fromisoformat('2025-12-31T00:00:00Z')), _CHANGES[1])
    elif kind == 'confirmation_outside':
        options['confirmed_event_times'] = (('unused', datetime.fromisoformat('2026-03-01T00:00:00Z')),)
    elif kind == 'noncanonical':
        prior += (('20260204', 1, 3),)
    elif kind == 'duplicate':
        prior += (prior[-1],)
    prepare = api.prepare_daily_aggregate
    def observed(*args):
        raw = args[2]
        if kind == 'raw_outside' and raw is RAW:
            # 준비 함수는 실제 범위 밖 원본을 받으며 wrapper가 자르지 않는다.
            raw = RAW + (('outside', '2026-03-01T00:00:00Z', 8),)
        result = prepare(args[0], args[1], raw)
        full = args[2] is RAW
        if kind == ('full_definition' if full else 'slice_definition'):
            return replace(result, definition_identity=None)
        if kind == ('full_outside' if full else 'slice_outside'):
            return replace(result, rows=result.rows + (('2026-03-01', 1, 8),))
        if kind == 'mutable_full' and full:
            return replace(result, rows=list(result.rows))
        return result
    with patch.object(api, 'prepare_daily_aggregate', side_effect=observed), \
         patch(__name__ + '.verifier', wraps=verifier) as verify:
        result = call(config, prior, scratch=tmp_path, verify_full=verify, **options)
    assert result.replacement_candidate is None and verify.call_count == 0
    assert result.receipt.status == 'mismatch_offline'
    print(f'input={kind}; verifier=0; candidate=None')


@pytest.mark.parametrize('kind', ['match', 'extra_only', 'missing_only', 'incomparable',
                                  'plan', 'slice', 'full', 'lock', 'disconnected'])
def test_no_eligible_numeric_difference(tmp_path, kind):
    config, prior = inputs()
    if kind in ('match', 'extra_only', 'missing_only'):
        prior = oracle(RAW)[1:]
        if kind == 'extra_only':
            prior += (('2026-02-07', 1, 3),)
        if kind == 'missing_only':
            prior = prior[:1]
    options = {'key_verified': False} if kind == 'plan' else {}
    if kind == 'lock':
        tmp_path.chmod(0o755)
    prepare = api.prepare_daily_aggregate
    def observed(*args):
        full = args[2] is RAW
        if kind == ('full' if full else 'slice'):
            return DailyAggregateCandidate('failed_candidate', 'test_refusal')
        result = prepare(*args)
        if kind == 'incomparable' and full:
            return replace(result, rows=tuple((d, None, True) if d != '2026-02-02' else (d, c, v)
                                               for d, c, v in result.rows))
        return result
    with patch.object(api, 'prepare_daily_aggregate', side_effect=observed), \
         patch(__name__ + '.verifier', wraps=verifier) as verify:
        result = call(config, prior, scratch=tmp_path,
                      verify_full=None if kind == 'disconnected' else verify, **options)
    assert result.replacement_candidate is None and verify.call_count == 0
    print(f'no eligible difference={kind}; status={result.receipt.status}; verifier=0')


def test_mixed_numeric_and_missing_requires_complete_oracle(tmp_path):
    config, prior = inputs()
    prior = tuple(row for row in prior if row[0] != '2026-02-06')
    result = call(config, prior, scratch=tmp_path, verify_full=verifier)
    assert result.replacement_candidate == oracle(RAW)
    # 부분 증명은 실제 수치 차이가 있어도 전체 교체를 승인하지 못한다.
    result = call(config, prior, scratch=tmp_path,
                  verify_full=lambda i, s, r: api.SyntheticDailyReplacementEvidence(i, s, r[:1]))
    assert result.replacement_candidate is None


@pytest.mark.parametrize('failure', [ValueError('verify'), OSError('verify'), RuntimeError('verify'), KeyboardInterrupt('verify')])
@pytest.mark.parametrize('sink_failure', [None, RuntimeError('sink'), KeyboardInterrupt('sink'), SystemExit('sink')])
def test_verifier_exception_propagates_and_unlocks(tmp_path, failure, sink_failure):
    config, prior = inputs()
    original_prior, saved = prior, tuple(list(prior))
    alerts, order = [], []
    lock_observations = []
    ctx = multiprocessing.get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, tmp_path, prior))
    process.start()
    child.close()
    def contend():
        # 수신기 오류 격리가 검증용 assertion까지 삼키지 않도록 관측만 기록한다.
        parent.send('run')
        lock_observations.append(parent.recv() if parent.poll(10) else None)
    def fail(*args):
        order.append('verify')
        contend()
        raise failure
    def sink(payload):
        order.append('sink')
        alerts.append(payload)
        contend()
        if sink_failure is not None:
            raise sink_failure
    sentinel = object()
    result = sentinel
    try:
        with patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as prepared, \
             patch.object(api, '_daily_mismatches', wraps=api._daily_mismatches) as projected, \
             patch.object(api, '_notify_daily_mismatches', wraps=api._notify_daily_mismatches) as notified, \
             patch.object(api, 'run_synthetic_refresh_once', wraps=api.run_synthetic_refresh_once) as locked, \
             patch.object(api, 'SyntheticDailyReplacementResult', wraps=api.SyntheticDailyReplacementResult) as assembled:
            with pytest.raises(type(failure)) as caught:
                result = call(config, prior, scratch=tmp_path, verify_full=fail, on_mismatch=sink)
        assert caught.value is failure and alerts == [PAYLOAD]
        assert order == ['verify', 'sink']
        assert lock_observations == [(process.pid, 'skipped_overlap', 0)] * 2
        assert projected.call_count == notified.call_count == locked.call_count == 1
        assert notified.call_args.args == (alerts[0], sink)
        assert notified.call_args.args[0] is alerts[0]
        assert prepared.call_count == 2
        assert assembled.call_count == 0 and result is sentinel
        assert prior is original_prior and prior == saved
        assert all(a is b for a, b in zip(prior, saved))
        inode = (tmp_path / 'daily_event_totals.lock').stat().st_ino
        parent.send('run')
        assert parent.poll(10)
        assert parent.recv() == (process.pid, 'mismatch_offline', 2)
        assert (tmp_path / 'daily_event_totals.lock').stat().st_ino == inode
        process.join(10)
        assert process.exitcode == 0
        assert call(config, prior, scratch=tmp_path, verify_full=verifier).replacement_candidate == oracle(RAW)
        print(f'verifier={type(failure).__name__}; sink={type(sink_failure).__name__}; original exception; alert=1; order=verify/sink; lock held/reacquired; prior preserved; result=0')
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(5)


@pytest.mark.parametrize('failure', [ValueError('sink'), RuntimeError('sink'), KeyboardInterrupt('sink'), SystemExit('sink')])
@pytest.mark.parametrize('accepted', [False, True])
def test_receiver_isolation_after_verification(tmp_path, failure, accepted):
    config, prior = inputs()
    order = []
    def verify(*args):
        order.append('verify')
        return verifier(*args) if accepted else None
    def sink(payload):
        assert payload == PAYLOAD
        order.append('sink')
        raise failure
    if isinstance(failure, Exception):
        result = call(config, prior, scratch=tmp_path, verify_full=verify, on_mismatch=sink)
        assert result.replacement_candidate == (oracle(RAW) if accepted else None)
    else:
        with pytest.raises(type(failure)) as caught:
            call(config, prior, scratch=tmp_path, verify_full=verify, on_mismatch=sink)
        assert caught.value is failure
    assert order == ['verify', 'sink']
    assert call(config, prior, scratch=tmp_path, verify_full=verifier).replacement_candidate is not None


def _contender(channel, scratch, prior):
    from test_synthetic_daily_refresh_alert import attempt
    from generalization.cli import _load
    from test_elp_mart_plan_daily_generation import SYNTHETIC
    with channel:
        for _ in range(3):
            assert channel.poll(10) and channel.recv() == 'run'
            with patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as prepared:
                receipt = attempt(_load(SYNTHETIC), prior, scratch=scratch)
            channel.send((os.getpid(), receipt.status, prepared.call_count))


@pytest.mark.parametrize('default_scope', [False, True])
def test_real_original_lock_in_verifier_and_receiver(tmp_path, default_scope):
    config, prior = inputs()
    ctx = multiprocessing.get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, tmp_path, prior))
    process.start()
    child.close()
    def contend():
        parent.send('run')
        assert parent.poll(10)
        pid, status, count = parent.recv()
        assert pid != os.getpid() and (status, count) == ('skipped_overlap', 0)
    def verify(*args):
        contend()
        return verifier(*args)
    def sink(payload):
        assert payload == PAYLOAD
        contend()
    class PrivateScope:
        def __init__(self, **kwargs):
            assert kwargs == {'prefix': 'synthetic-daily-refresh-'}
        def __enter__(self):
            return str(tmp_path)
        def __exit__(self, *args):
            pass
    try:
        with patch.object(api, 'TemporaryDirectory', PrivateScope), \
             patch.object(api, 'run_synthetic_refresh_once', wraps=api.run_synthetic_refresh_once) as locked:
            result = call(config, prior, scratch=None if default_scope else tmp_path,
                          verify_full=verify, on_mismatch=sink)
        assert result.replacement_candidate == oracle(RAW) and locked.call_count == 1
        inode = (tmp_path / 'daily_event_totals.lock').stat().st_ino
        parent.send('run')
        assert parent.poll(10)
        assert parent.recv() == (process.pid, 'mismatch_offline', 2)
        assert (tmp_path / 'daily_event_totals.lock').stat().st_ino == inode
        process.join(10)
        assert process.exitcode == 0
        print(f'real process lock: default={default_scope}; verifier/sink contender skipped; release reacquired; same inode')
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(5)


@pytest.mark.parametrize('kind', ['wrong_total', 'missing_row', 'extra_row'])
def test_independent_oracle_rejects_invalid_complete_full(tmp_path, kind):
    config, prior = inputs()
    prepare = api.prepare_daily_aggregate
    seen = []
    def observed(*args):
        result = prepare(*args)
        if args[2] is not RAW:
            return result
        rows = result.rows
        if kind == 'wrong_total':
            rows = tuple((d, c, 123) if d == '2026-02-05' else (d, c, v) for d, c, v in rows)
        elif kind == 'missing_row':
            rows = rows[:-1]
        else:
            rows += (('2026-02-08', 1, 9),)
        return replace(result, rows=rows)
    def verify(i, s, rows):
        seen.append(rows)
        if rows != oracle(RAW):
            return None
        return api.SyntheticDailyReplacementEvidence(i, s, rows)
    alerts = []
    with patch.object(api, 'prepare_daily_aggregate', side_effect=observed):
        result = call(config, prior, scratch=tmp_path, verify_full=verify, on_mismatch=alerts.append)
    assert len(seen) == 1 and result.replacement_candidate is None and len(alerts) == 1


def test_explicit_half_open_input_bounds_not_inferred_or_trimmed(tmp_path):
    config, prior = inputs()
    # 삭제 전 날짜를 포함하되 실제 원본의 마지막 날짜를 배타적 끝으로 둔다.
    scope = UTCObservationRange(SCOPE.start, date(2026, 2, 6))
    prior = tuple(row for row in prior if row[0] != '2026-02-06')
    with patch.object(api, 'prepare_daily_aggregate', wraps=api.prepare_daily_aggregate) as prepared, \
         patch(__name__ + '.verifier', wraps=verifier) as verify:
        result = call(config, prior, scratch=tmp_path, verify_full=verify,
                      incremental_scope=scope, full_scope=scope)
    assert result.replacement_candidate is None and verify.call_count == 0
    assert prepared.call_count == 2 and prepared.call_args_list[-1].args[2] is RAW
    assert result.receipt.status == 'mismatch_offline'


def test_one_tuple_comparison_even_when_full_tuple_subclass_refused(tmp_path):
    config, prior = inputs()
    class Rows(tuple):
        comparisons = 0
        def __ne__(self, other):
            self.comparisons += 1
            return super().__ne__(other)
    full = Rows(oracle(RAW))
    prepare = api.prepare_daily_aggregate
    def observed(*args):
        result = prepare(*args)
        return replace(result, rows=full) if args[2] is RAW else result
    with patch.object(api, 'prepare_daily_aggregate', side_effect=observed) as prepared, \
         patch.object(api, '_daily_mismatches', wraps=api._daily_mismatches) as projected, \
         patch(__name__ + '.verifier', wraps=verifier) as verify:
        result = call(config, prior, scratch=tmp_path, verify_full=verify)
    assert full.comparisons == 1 and prepared.call_count == 2 and projected.call_count == 1
    assert verify.call_count == 0 and result.replacement_candidate is None
    print('wrapper: tuple comparison=1; prepare=2; projection=1; non-exact tuple refused')

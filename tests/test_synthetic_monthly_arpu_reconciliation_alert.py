"""Synthetic local-memory ARPU alerts preserve reconciliation and lock boundaries."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
from fractions import Fraction
from multiprocessing import get_context
from unittest.mock import patch

import pytest

from generalization.source_v2 import local_monthly_arpu_reconciliation as api
from generalization.source_v2 import local_monthly_distinct_ratio as refresh
from generalization.source_v2.local_daily_ratio import SyntheticMonthlyRatio
from generalization.source_v2.local_monthly_arpu_replacement import VerifiedMonthlyARPURecalculation
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_monthly_arpu_refresh_reconciliation import (
    _FEB, _JAN, _MAR, _MART, _Reads, _changed_plan,
)


def _row(month, revenue, users):
    return SyntheticMonthlyRatio(month, 'computed', Decimal(revenue), users,
                                 Fraction(Decimal(revenue)) / users)


def _inputs():
    revenues = {m: ((m, Decimal('1.25')),) for m in (_JAN, _FEB)}
    users = {m: ((m, 'a'), (m, 'a')) for m in (_JAN, _FEB)}
    scopes = {_JAN: UTCObservationRange(_JAN, _FEB), _FEB: UTCObservationRange(_FEB, _MAR)}
    full = {m: _row(m, '4.15', 2) for m in (_JAN, _FEB)}
    return (_changed_plan(), revenues, users, scopes, full, scopes.copy(), {})


def _attempt(scratch, inputs, **kwargs):
    return api.refresh_and_reconcile_synthetic_monthly_arpu(
        *inputs, scratch=scratch, mart_id=_MART, **kwargs,
    )


@pytest.fixture
def scratch(tmp_path):
    private = tmp_path / 'private'
    private.mkdir(mode=0o700)
    return private


@pytest.mark.parametrize('evidence', ['absent', 'denied', 'accepted'])
def test_real_multimonth_reuses_one_summary_and_preserves_objects(scratch, evidence):
    inputs = _inputs()
    full, scopes = inputs[4:6]
    proofs = {m: VerifiedMonthlyARPURecalculation(full[m], scopes[m]) for m in full}
    if evidence == 'absent':
        proofs = {}
    elif evidence == 'denied':
        # Equal values in a different row object are no independent proof for this row.
        proofs = {m: VerifiedMonthlyARPURecalculation(replace(full[m]), scopes[m]) for m in full}
    inputs = (*inputs[:6], proofs)
    prior = {**full, _MAR: _row(_MAR, '9', 3)}
    before = tuple(prior.items())
    baseline = _attempt(scratch, inputs)
    reads = tuple(_Reads(data) for data in inputs[1:])
    alerts, assembled = [], []
    constructor = api.SyntheticMonthlyARPUReconciliation

    def assemble(*args):
        result = constructor(*args)
        assembled.append(result)
        return result

    def sink(payload):
        assert len(assembled) == 1 and assembled[0].mismatches is payload
        alerts.append(payload)

    with patch.object(api, 'compare_synthetic_monthly_arpu', wraps=api.compare_synthetic_monthly_arpu) as compare, \
         patch.object(api, '_mismatch_fields', wraps=api._mismatch_fields) as summary, \
         patch.object(api, 'SyntheticMonthlyARPUReconciliation', side_effect=assemble), \
         patch.object(refresh, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
        result = _attempt(scratch, (inputs[0], *reads), on_mismatch=sink)
    expected = tuple((m, ('revenue', 'users', 'ratio')) for m in (_JAN, _FEB))
    assert result == baseline and result[1] is assembled[0]
    assert alerts == [expected] and alerts[0] is result[1].mismatches
    assert type(alerts[0]) is tuple
    assert all(type(m) is date and type(fields) is tuple and
               all(type(f) is str for f in fields) for m, fields in alerts[0])
    assert compare.call_count == summary.call_count == lock.call_count == 1
    assert all(data.reads == [_JAN, _FEB] for data in reads)
    assert result[1].candidates == (tuple(full.values()) if evidence == 'accepted' else ())
    assert all(row is full[row.month_utc] for row in result[1].candidates)
    assert tuple(prior.items()) == before and all(prior[m] is row for m, row in before)
    assert all(inputs[4][m] is row for m, row in before if m != _MAR)
    print(f'evidence={evidence}; payload={alerts}; comparison=summary=lock=1; assembled_before_sink=True; candidates_and_prior=preserved')


@pytest.mark.parametrize(('revenue', 'users', 'fields'), [
    ('2.50', 1, ('revenue', 'ratio')),
    ('1.25', 2, ('users', 'ratio')),
    ('2.50', 2, ('revenue', 'users')),
])
def test_only_actual_field_names(scratch, revenue, users, fields):
    inputs = _inputs()
    inputs[4].update({m: _row(m, '1.25', 1) for m in (_JAN, _FEB)})
    inputs[4][_JAN] = _row(_JAN, revenue, users)
    alerts = []
    result = _attempt(scratch, inputs, on_mismatch=alerts.append)
    assert alerts == [((_JAN, fields),)] and alerts[0] is result[1].mismatches
    print(f'actual_fields={fields}; alerts=1')


_EXCLUSIONS = ('scope_mismatch', 'scope_missing_incremental', 'scope_missing_full',
               'scope_missing_both', 'missing_revenue', 'missing_users',
               'missing_incremental', 'missing_full', 'missing_both', 'partial_full')


def _exclude(inputs, month, kind):
    if kind == 'scope_mismatch':
        inputs[5][month] = UTCObservationRange(month, date(2026, 4, 1))
    elif kind.startswith('scope_missing'):
        if kind in ('scope_missing_incremental', 'scope_missing_both'):
            inputs[3].pop(month)
        if kind in ('scope_missing_full', 'scope_missing_both'):
            inputs[5].pop(month)
    elif kind in ('missing_revenue', 'missing_incremental', 'missing_both'):
        inputs[1].pop(month)
        if kind != 'missing_revenue':
            inputs[2].pop(month)
    elif kind == 'missing_users':
        inputs[2].pop(month)
    elif kind == 'partial_full':
        inputs[4][month] = replace(inputs[4][month], denominator=None, value=None,
                                   status='missing_aggregates')
    if kind in ('missing_full', 'missing_both'):
        inputs[4].pop(month)


@pytest.mark.parametrize('kind', _EXCLUSIONS)
@pytest.mark.parametrize('mixed', [False, True])
def test_scope_and_missing_gates_even_with_partial_numeric_differences(scratch, kind, mixed):
    inputs, alerts = _inputs(), []
    for month in ((_JAN,) if mixed else (_JAN, _FEB)):
        _exclude(inputs, month, kind)
    reports = []
    compare = api.compare_synthetic_monthly_arpu

    def capture(*args):
        result = compare(*args)
        reports.extend(result)
        return result

    with patch.object(api, 'compare_synthetic_monthly_arpu', side_effect=capture) as compared:
        result = _attempt(scratch, inputs, on_mismatch=alerts.append)
    expected = ((_FEB, ('revenue', 'users', 'ratio')),)
    assert result[1].mismatches == (expected if mixed else ())
    assert alerts == ([expected] if mixed else []) and compared.call_count == 1
    if mixed:
        assert alerts[0] is result[1].mismatches
    # The aggregate mismatch verdict alone must not trigger an alert.
    if kind in ('scope_mismatch', 'scope_missing_incremental', 'scope_missing_full',
                'scope_missing_both', 'missing_revenue', 'missing_users', 'partial_full'):
        assert reports[0].status == 'mismatch_offline'
        assert 'mismatch' in (reports[0].revenue, reports[0].users, reports[0].ratio)
    print(f'excluded={kind}; mixed={mixed}; alerts={alerts}; comparison=1')


@pytest.mark.parametrize('kind', ['match', 'refused', 'no_targets', 'overlap', 'default'])
def test_silent_gates_and_default(scratch, kind):
    inputs, alerts = _inputs(), []
    if kind == 'match':
        inputs[4].update({m: _row(m, '1.25', 1) for m in (_JAN, _FEB)})
    elif kind == 'refused':
        inputs = (replace(inputs[0], status='failed'), *inputs[1:])
    elif kind == 'no_targets':
        inputs = (replace(inputs[0], month_aggregate=()), *inputs[1:])
    kwargs = {} if kind == 'default' else {'on_mismatch': alerts.append}
    with patch.object(api, 'compare_synthetic_monthly_arpu', wraps=api.compare_synthetic_monthly_arpu) as compare:
        if kind == 'overlap':
            results = []
            run_synthetic_refresh_once(scratch, _MART,
                                       lambda: results.append(_attempt(scratch, inputs, **kwargs)))
            result = results[0]
        else:
            result = _attempt(scratch, inputs, **kwargs)
    assert alerts == []
    assert compare.call_count == (1 if kind in ('match', 'default') else 0)
    if kind == 'default':
        assert result[1].mismatches
    if kind in ('refused', 'no_targets', 'overlap'):
        assert result == ('skipped_overlap' if kind == 'overlap' else 'ran_offline', None)
    print(f'gate={kind}; alerts=0; comparisons={compare.call_count}; status={result[0]}')


@pytest.mark.parametrize('failure_type', [RuntimeError, KeyboardInterrupt])
def test_receiver_failure_isolated_only_for_exception_without_retry(scratch, failure_type):
    inputs = _inputs()
    inputs[6].update({m: VerifiedMonthlyARPURecalculation(row, inputs[5][m])
                      for m, row in inputs[4].items()})
    baseline = _attempt(scratch, inputs)
    received, reconciled = [], []
    failure = failure_type('receiver_failure')
    reconcile = api.reconcile_synthetic_monthly_arpu

    def capture(*args):
        result = reconcile(*args)
        reconciled.append(result)
        return result

    def sink(payload):
        received.append(payload)
        raise failure

    with patch.object(api, 'reconcile_synthetic_monthly_arpu', side_effect=capture), \
         patch.object(api, 'compare_synthetic_monthly_arpu', wraps=api.compare_synthetic_monthly_arpu) as compare:
        if failure_type is RuntimeError:
            result = _attempt(scratch, inputs, on_mismatch=sink)
            assert result == baseline and result[1] is reconciled[0]
            assert all(row is inputs[4][row.month_utc] for row in result[1].candidates)
        else:
            with pytest.raises(KeyboardInterrupt) as caught:
                _attempt(scratch, inputs, on_mismatch=sink)
            assert caught.value is failure
    assert received == [baseline[1].mismatches] and received[0] is reconciled[0].mismatches
    assert compare.call_count == 1
    assert _attempt(scratch, inputs) == baseline
    print(f'receiver={failure_type.__name__}; calls=1; retries=0; result_objects=preserved; recovery=True')


@pytest.mark.parametrize('stage', ['refresh', 'comparison', 'summary', 'candidates', 'assembly',
                                  'invalid_revenue', 'invalid_scope', 'invalid_row'])
def test_existing_errors_propagate_before_notification(scratch, stage):
    inputs, alerts = _inputs(), []
    targets = dict(refresh='refresh_synthetic_monthly_arpu_once', comparison='compare_synthetic_monthly_arpu',
                   summary='_mismatch_fields', candidates='_replacement_rows',
                   assembly='SyntheticMonthlyARPUReconciliation')
    if stage in targets:
        failure = RuntimeError(stage)
        with patch.object(api, targets[stage], side_effect=failure), pytest.raises(RuntimeError) as caught:
            _attempt(scratch, inputs, on_mismatch=alerts.append)
        assert caught.value is failure
    else:
        if stage == 'invalid_revenue':
            inputs[1][_JAN] = ((_JAN, Decimal('NaN')),)
            reason = 'synthetic_finite_revenue_required'
        elif stage == 'invalid_scope':
            inputs[5][_JAN] = object()
            reason = 'invalid_arpu_comparison_scope'
        else:
            inputs[4][_JAN] = replace(inputs[4][_JAN], month_utc=_FEB)
            reason = 'arpu_row_month_mismatch'
        with pytest.raises(ValueError, match=f'^{reason}$'):
            _attempt(scratch, inputs, on_mismatch=alerts.append)
    assert alerts == []
    assert _attempt(scratch, _inputs())[1].mismatches
    print(f'error={stage}; alerts=0; propagation=preserved; recovery=True')


def _contender(channel, scratch):
    with channel:
        for _ in range(3):
            if not channel.poll(15) or channel.recv() != 'run':
                return
            alerts = []
            with patch.object(api, 'compare_synthetic_monthly_arpu', wraps=api.compare_synthetic_monthly_arpu) as compare:
                result = _attempt(scratch, _inputs(), on_mismatch=alerts.append)
            channel.send((result[0], compare.call_count, alerts))


def test_actual_same_lock_contention_and_delivery_after_unlock(scratch):
    ctx = get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, scratch))
    process.start()
    child.close()
    observed, received = [], []
    real_refresh = refresh.refresh_synthetic_monthly_arpu
    real_compare = api.compare_synthetic_monthly_arpu

    def probe(stage):
        parent.send('run')
        observed.append((stage, parent.recv() if parent.poll(15) else 'timeout'))

    def refresh_body(*args, **kwargs):
        probe('refresh')
        return real_refresh(*args, **kwargs)

    def compare_body(*args, **kwargs):
        probe('comparison')
        return real_compare(*args, **kwargs)

    def sink(payload):
        received.append(payload)
        probe('sink')

    with parent:
        try:
            with patch.object(refresh, 'refresh_synthetic_monthly_arpu', side_effect=refresh_body), \
                 patch.object(api, 'compare_synthetic_monthly_arpu', side_effect=compare_body) as compare, \
                 patch.object(refresh, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
                result = _attempt(scratch, _inputs(), on_mismatch=sink)
            expected = [result[1].mismatches]
            assert observed == [('refresh', ('skipped_overlap', 0, [])),
                                ('comparison', ('ran_offline', 1, expected)),
                                ('sink', ('ran_offline', 1, expected))]
            assert received == expected and received[0] is result[1].mismatches
            assert compare.call_count == lock.call_count == 1
            process.join(10)
            assert process.exitcode == 0
            print('actual_same_child: refresh=skipped_overlap/compare0/alert0; comparison_and_sink=ran_offline/compare1/alert1; parent_lock=1; no_reacquisition=True')
        finally:
            if process.is_alive():
                process.terminate()
                process.join(10)
            process.close()

"""Local memory alerts reuse real repurchase reconciliation after refresh unlocks."""
from fractions import Fraction
from multiprocessing import get_context
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_repurchase_reconciliation as api
from generalization.source_v2 import local_repurchase_refresh as refresh
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.local_repurchase_comparison import describe_synthetic_repurchase_definition
from generalization.source_v2.local_repurchase_replacement import VerifiedMonthlyRepurchaseRecalculation
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_elp_source_validate import _example
from test_synthetic_local_repurchase_refresh import _END, _history, _reference
from test_synthetic_monthly_repurchase_reconciliation import _MART, _NAME, _SCOPE, _ProofReads
from test_synthetic_monthly_repurchase_replacement import _ReadOnce


def _inputs():
    config = _load(_example())
    old = {'mar': _history('2026-03-01'), 'feb': _history('2026-02-01'),
           'gone': _history('2026-01-10'), 'stable': _history('2026-04-01')}
    new = {**old, 'mar': _history('2026-03-01', '2026-03-02'),
           'feb': _history('2026-02-01', '2026-02-02')}
    del new['gone']
    before = {k: old[k] for k in ('mar', 'gone', 'feb')}
    after = {k: new.get(k, ()) for k in before}
    return config, _reference(old)[1], before, after, new


def _attempt(scratch, inputs, *, full=None, proof=None, **overrides):
    config, prior, before, after, new = inputs
    kwargs = dict(scratch=scratch, mart_id=_MART, complete_through=_END,
                  full_history_confirmed=True, verified_scope=_SCOPE,
                  full_definition=describe_synthetic_repurchase_definition(config, _NAME),
                  full_scope=_SCOPE, full_complete_through=_END)
    kwargs.update(overrides)
    return api.refresh_and_reconcile_synthetic_monthly_repurchase(
        config, _NAME, prior, before, after, new,
        dict(prior) if full is None else full, {} if proof is None else proof, **kwargs,
    )


@pytest.fixture
def scratch(tmp_path):
    private = tmp_path / 'private'
    private.mkdir(mode=0o700)
    return private


def _preserved(inputs, snapshot):
    assert inputs == snapshot
    assert all(row is dict(snapshot[1])[month] for month, row in inputs[1])


@pytest.mark.parametrize('evidence', ['absent', 'denied', 'accepted'])
def test_real_multimonth_one_summary_one_alert_and_candidates(scratch, evidence):
    inputs = _inputs()
    snapshot = (inputs[0].copy(), inputs[1], inputs[2].copy(), inputs[3].copy(), inputs[4].copy())
    identity = describe_synthetic_repurchase_definition(inputs[0], _NAME)
    rows = dict(inputs[1])
    proofs = {m: VerifiedMonthlyRepurchaseRecalculation(m, identity, _SCOPE, _END, rows[m])
              for m in ('2026-02', '2026-03')} if evidence == 'accepted' else {}
    if evidence == 'denied':
        proofs = {'2026-02': object()}
    baseline = _attempt(scratch, inputs, proof=proofs)
    full, proof, alerts = _ReadOnce(rows), _ProofReads(proofs), []
    with patch.object(api, 'compare_synthetic_monthly_repurchase', wraps=api.compare_synthetic_monthly_repurchase) as compare, \
         patch.object(api, '_mismatch_fields', wraps=api._mismatch_fields) as summary, \
         patch.object(refresh, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
        result = _attempt(scratch, inputs, full=full, proof=proof, on_mismatch=alerts.append)
    assert result == baseline
    assert result[0] == 'ran_offline' and result[1].rows == _reference(inputs[4])[1]
    expected = (('2026-02', ('numerator', 'ratio')), ('2026-03', ('numerator', 'ratio')))
    assert alerts == [expected] and alerts[0] is result[2].mismatches
    assert type(alerts[0]) is tuple
    assert all(type(m) is str and type(fields) is tuple and
               all(type(f) is str for f in fields) for m, fields in alerts[0])
    assert compare.call_count == summary.call_count == lock.call_count == 1
    assert full.reads == ['2026-01', '2026-02', '2026-03']
    assert proof.reads == ['2026-02', '2026-03']
    assert result[2].candidates == (tuple((m, rows[m]) for m in ('2026-02', '2026-03'))
                                    if evidence == 'accepted' else ())
    assert all(row is rows[m] for m, row in result[2].candidates)
    _preserved(inputs, snapshot)
    print(f'evidence={evidence}; payload={alerts}; comparisons=summary=refresh_lock=1; missing_January=excluded; candidates_and_prior=preserved')


@pytest.mark.parametrize(('row', 'fields'), [
    (AggregateRatio(0, 1, Fraction(0)), ('numerator', 'ratio')),
    (AggregateRatio(1, 2, Fraction(1, 2)), ('denominator', 'ratio')),
    (AggregateRatio(2, 2, Fraction(1)), ('numerator', 'denominator')),
])
def test_actual_field_restriction(scratch, row, fields):
    inputs = _inputs()
    full = dict(_reference(inputs[4])[1])
    full['2026-02'] = row
    alerts = []
    result = _attempt(scratch, inputs, full=full, on_mismatch=alerts.append)
    assert alerts == [(('2026-02', fields),)] and alerts[0] is result[2].mismatches
    print(f'field_restriction={fields}; alerts=1')


@pytest.mark.parametrize('kind', ['match', 'missing', 'missing_full', 'missing_both',
                                  'mixed', 'refused', 'no_targets', 'overlap', 'default'])
def test_gates_and_mixed_actual_differences(scratch, kind):
    inputs = _inputs()
    full = dict(_reference(inputs[4])[1])
    alerts, kwargs = [], {}
    if kind == 'match':
        config, prior, before, after, new = inputs
        inputs = (config, prior, {k: v for k, v in before.items() if k != 'gone'},
                  {k: v for k, v in after.items() if k != 'gone'}, {**new, 'gone': before['gone']})
        full = dict(_reference(inputs[4])[1])
    if kind in ('missing', 'mixed', 'default'):
        full = dict(inputs[1])
    if kind == 'missing':
        full.update(dict(_reference(inputs[4])[1]))
    if kind == 'missing_full':
        del full['2026-02']
    if kind == 'missing_both':
        full.pop('2026-01', None)
    if kind == 'refused':
        kwargs['full_history_confirmed'] = False
    if kind == 'no_targets':
        # An unchanged valid snapshot has no affected month.
        inputs = (inputs[0], inputs[1], {}, {}, {**inputs[4], **inputs[2]})
    if kind != 'default':
        kwargs['on_mismatch'] = alerts.append
    with patch.object(api, 'compare_synthetic_monthly_repurchase', wraps=api.compare_synthetic_monthly_repurchase) as compare:
        if kind == 'overlap':
            held = []
            run_synthetic_refresh_once(scratch, _MART, lambda: held.append(
                _attempt(scratch, inputs, full=full, **kwargs)))
            result = held[0]
        else:
            result = _attempt(scratch, inputs, full=full, **kwargs)
    assert compare.call_count == (0 if kind in ('refused', 'no_targets', 'overlap') else 1)
    assert alerts == ([result[2].mismatches] if kind == 'mixed' else [])
    if kind == 'mixed':
        assert tuple(m for m, _ in alerts[0]) == ('2026-02', '2026-03')
    if kind == 'default':
        assert result[2].mismatches
    if kind == 'overlap':
        assert result == ('skipped_overlap', None, None)
    print(f'case={kind}; alerts={len(alerts)}; comparisons={compare.call_count}; status={result[0]}')


@pytest.mark.parametrize('failure_kind', ['Exception', 'BaseException'])
def test_sink_failure_preserves_result_or_propagates_identity(scratch, failure_kind):
    inputs = _inputs()
    prior = inputs[1]
    identity = describe_synthetic_repurchase_definition(inputs[0], _NAME)
    rows = dict(prior)
    proof = {m: VerifiedMonthlyRepurchaseRecalculation(m, identity, _SCOPE, _END, rows[m])
             for m in ('2026-02', '2026-03')}
    baseline = _attempt(scratch, inputs, full=rows, proof=proof)
    received = []
    failure = RuntimeError('local_receiver_failed') if failure_kind == 'Exception' else KeyboardInterrupt('local_interrupt')

    def sink(payload):
        received.append(payload)
        raise failure

    with patch.object(api, 'compare_synthetic_monthly_repurchase', wraps=api.compare_synthetic_monthly_repurchase) as compare:
        if failure_kind == 'Exception':
            result = _attempt(scratch, inputs, full=rows, proof=proof, on_mismatch=sink)
            assert result == baseline
            assert all(row is rows[m] for m, row in result[2].candidates)
        else:
            with pytest.raises(KeyboardInterrupt) as caught:
                _attempt(scratch, inputs, full=rows, proof=proof, on_mismatch=sink)
            assert caught.value is failure
    assert received == [baseline[2].mismatches] and compare.call_count == 1
    assert inputs[1] is prior and all(row is rows[m] for m, row in prior)
    assert _attempt(scratch, inputs, full=rows, proof=proof) == baseline
    print(f'sink_{failure_kind}; calls=1; retries=0; candidates_and_prior=preserved; recovery=True')


@pytest.mark.parametrize('stage', ['refresh', 'comparison', 'summary', 'candidates', 'assembly', 'metadata', 'invalid_row'])
def test_existing_errors_prevent_notification(scratch, stage):
    inputs, alerts = _inputs(), []
    failure = RuntimeError(stage)
    targets = dict(refresh='refresh_synthetic_monthly_repurchase_once', comparison='compare_synthetic_monthly_repurchase',
                   summary='_mismatch_fields', candidates='_replacement_rows', assembly='SyntheticMonthlyRepurchaseReconciliation')
    if stage in targets:
        with patch.object(api, targets[stage], side_effect=failure), pytest.raises(RuntimeError) as caught:
            _attempt(scratch, inputs, on_mismatch=alerts.append)
        assert caught.value is failure
    else:
        kwargs = {'full_definition': None} if stage == 'metadata' else {'full': {'2026-02': object()}}
        reason = 'repurchase_definition_unconfirmed' if stage == 'metadata' else 'invalid_repurchase_comparison_value'
        with pytest.raises(ValueError, match=f'^{reason}$'):
            _attempt(scratch, inputs, on_mismatch=alerts.append, **kwargs)
    assert alerts == []
    assert _attempt(scratch, inputs)[2].mismatches
    print(f'existing_error={stage}; alerts=0; propagation=preserved; recovery=True')


def _contender(channel, scratch):
    with channel:
        for _ in range(3):
            if not channel.poll(15) or channel.recv() != 'run':
                return
            alerts = []
            with patch.object(api, 'compare_synthetic_monthly_repurchase', wraps=api.compare_synthetic_monthly_repurchase) as compare:
                result = _attempt(scratch, _inputs(), on_mismatch=alerts.append)
            channel.send((result[0], compare.call_count, alerts))


def test_real_same_lock_contention_and_comparison_sink_after_unlock(scratch):
    ctx = get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, scratch))
    process.start()
    child.close()
    observed, received = [], []
    real_refresh = refresh.run_local_monthly_repurchase
    real_compare = api.compare_synthetic_monthly_repurchase

    def probe(stage):
        parent.send('run')
        observed.append((stage, parent.recv() if parent.poll(15) else 'timeout'))

    def refresh_body(*args, **kwargs):
        if not observed:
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
            with patch.object(refresh, 'run_local_monthly_repurchase', side_effect=refresh_body), \
                 patch.object(api, 'compare_synthetic_monthly_repurchase', side_effect=compare_body) as compare, \
                 patch.object(refresh, 'run_synthetic_refresh_once', wraps=run_synthetic_refresh_once) as lock:
                result = _attempt(scratch, _inputs(), on_mismatch=sink)
            expected = [result[2].mismatches]
            assert observed == [('refresh', ('skipped_overlap', 0, [])),
                                ('comparison', ('ran_offline', 1, expected)),
                                ('sink', ('ran_offline', 1, expected))]
            assert received == expected and compare.call_count == lock.call_count == 1
            process.join(10)
            assert process.exitcode == 0
            print('actual_same_child: refresh=skipped_overlap/compare0/alert0; comparison_and_sink=ran_offline/compare1/alert1; parent_lock=1; no_reacquisition=True')
        finally:
            if process.is_alive():
                process.terminate()
                process.join(10)
            process.close()

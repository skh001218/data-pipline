"""실제 합성 실행과 독립 원시 오라클로 잠금·후보·알림을 확인한다."""
from dataclasses import replace

import pytest

from generalization.source_v2 import local_object_rank_run as run
from generalization.source_v2 import local_object_rank_comparison as comparison
from generalization.source_v2.refresh_overlap import run_synthetic_refresh_once
from test_synthetic_object_rank_comparison import setup
from test_synthetic_object_rank_refresh import fixture, oracle


def inputs(grain='day_aggregate', mismatch=True):
    args, p, q, untouched = fixture(grain)
    compared, _, _, _ = setup(grain)
    args['scope'] = compared['full_metadata'].scope
    if mismatch:
        args['prior_rows'][untouched] = (('z', 7, 1),)
    args.update(full_config=args['config'], full_raw=compared['full_raw'],
                incremental_metadata=compared['incremental_metadata'],
                full_metadata=compared['full_metadata'])
    return args, untouched


def verifier(args, seen):
    def verify(metadata, rows):
        # SQL·대조 판정 대신 N 이전 전체 원시를 Counter로 독립 계산한다.
        expected = tuple((period, oracle(tuple(row for row in args['full_raw'].rows
                         if period.start <= row[2].date() < period.end_exclusive), metadata.top_n))
                         for period, _ in rows)
        assert rows == expected
        seen.append(rows)
        return run.SyntheticObjectRankEvidence(metadata, rows)
    return verify


@pytest.mark.parametrize('grain', ['day_aggregate', 'month_aggregate'])
def test_actual_flow(tmp_path, monkeypatch, grain):
    args, untouched = inputs(grain)
    prior = dict(args['prior_rows'])
    calls, seen, notices = [], [], []
    def locked():
        assert run_synthetic_refresh_once(tmp_path, args['name'], lambda: pytest.fail('lock lost')) == 'skipped_overlap'
    for name in ('refresh_synthetic_object_rank', 'compare_synthetic_object_rank'):
        original = getattr(run, name)
        def wrapped(*a, _name=name, _original=original, **kw):
            locked()
            calls.append(_name)
            return _original(*a, **kw)
        monkeypatch.setattr(run, name, wrapped)
    execute = comparison._execute_rank
    replay = []
    def tracked(model, rows):
        replay.extend(rows)
        return execute(model, rows)
    monkeypatch.setattr(comparison, '_execute_rank', tracked)
    verify = verifier(args, seen)
    def checked(meta, rows):
        locked()
        return verify(meta, rows)
    def sink(payload):
        locked()
        notices.append(payload)
    result = run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=checked, on_mismatch=sink)
    assert result.status == 'mismatch_offline' and result.verification_status == 'accepted'
    assert result.replacement_candidate is seen[0]
    assert calls == ['refresh_synthetic_object_rank', 'compare_synthetic_object_rank']
    assert tuple(replay) == args['full_raw'].rows
    assert notices == [((untouched, ('event_count',)),)]
    assert args['prior_rows'] == prior
    assert all(args['prior_rows'][p] is rows for p, rows in prior.items())
    assert run_synthetic_refresh_once(tmp_path, args['name'], lambda: None) == 'ran_offline'
    print('actual refresh/compare once; full raw replay once; verify/sink under mart lock; exact candidate; prior preserved')


@pytest.mark.parametrize('case', ['matched', 'failed', 'incomparable', 'busy'])
def test_no_notice_paths(tmp_path, case):
    args, _ = inputs(mismatch=case != 'matched')
    if case == 'failed':
        args['key_verified'] = False
    if case == 'incomparable':
        args['full_raw'] = replace(args['full_raw'], complete=False)
    def forbidden(*a):
        pytest.fail('unexpected verify/sink')
    def invoke():
        return run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=forbidden, on_mismatch=forbidden)
    if case == 'busy':
        # scope/config/입력까지 접근하면 실패한다. 잠금 키만 사용 가능하다.
        class Unreadable(dict):
            def __getattribute__(self, name):
                raise AssertionError('input accessed during contention')
        args.update(config=Unreadable(), prior_rows=Unreadable(), period_inputs=Unreadable(), full_raw=Unreadable())
        results = []
        run_synthetic_refresh_once(tmp_path, args['name'], lambda: results.append(invoke()))
        result = results[0]
    else:
        result = invoke()
    assert result.status == dict(matched='matched_offline', failed='failed_offline',
                                 incomparable='incomparable_offline', busy='skipped_overlap')[case]
    assert result.replacement_candidate is None
    assert result.verification_status == 'not_requested'
    print(case, result.status)


@pytest.mark.parametrize('case', ['copy', 'scope', 'definition', 'n', 'grain', 'missing', 'previous'])
def test_rejected_evidence_still_notifies(tmp_path, case):
    args, _ = inputs()
    seen, notices = [], []
    verify = verifier(args, seen)
    previous = run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=verify).replacement_candidate
    def rejected(meta, rows):
        evidence = verify(meta, rows)
        if case == 'copy':
            return replace(evidence, full_rows=tuple(list(rows)))
        if case == 'previous':
            return replace(evidence, full_rows=previous)
        if case == 'missing':
            return None
        if case == 'scope':
            meta = replace(meta, scope=replace(meta.scope, start=meta.scope.start.replace(day=1)))
        elif case == 'definition':
            meta = replace(meta, definition_identity=replace(meta.definition_identity, mart_name='other'))
        elif case == 'n':
            meta = replace(meta, top_n=True)
        elif case == 'grain':
            meta = replace(meta, grain='month_aggregate')
        return replace(evidence, metadata=meta)
    result = run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=rejected, on_mismatch=notices.append)
    assert result.status == 'mismatch_offline' and result.verification_status == 'rejected'
    assert result.replacement_candidate is None and len(notices) == 1
    print(f'{case}: replacement rejected; one local notice')


@pytest.mark.parametrize('sink_error', [RuntimeError('sink'), KeyboardInterrupt('sink')])
def test_original_verifier_exception_wins_and_capture_resets(tmp_path, sink_error):
    args, untouched = inputs()
    prior = dict(args['prior_rows'])
    error = ValueError('verifier')
    calls = []
    lock_results = []

    # 잠금 검사는 콜백 밖에서 단언해 수신기 예외 격리에 묻히지 않게 한다.
    def verify(*a):
        calls.append('verify')
        lock_results.append(run_synthetic_refresh_once(tmp_path, args['name'], lambda: None))
        raise error

    def sink(payload):
        lock_results.append(run_synthetic_refresh_once(tmp_path, args['name'], lambda: None))
        calls.append(('sink', payload))
        raise sink_error

    with pytest.raises(ValueError) as caught:
        run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=verify, on_mismatch=sink)
    assert caught.value is error
    assert calls == ['verify', ('sink', ((untouched, ('event_count',)),))]
    assert lock_results == ['skipped_overlap', 'skipped_overlap']
    assert args['prior_rows'] == prior
    assert all(args['prior_rows'][p] is rows for p, rows in prior.items())
    assert comparison._rank_capture.get() is None
    assert run_synthetic_refresh_once(tmp_path, args['name'], lambda: None) == 'ran_offline'
    print(f'verifier error + {type(sink_error).__name__}: original exception, one notice, lock reacquired, prior preserved')


def test_normal_sink_exception_only(tmp_path):
    args, _ = inputs()
    def sink(*a):
        raise RuntimeError('sink')
    result = run.run_synthetic_object_rank(**args, scratch=tmp_path, on_mismatch=sink)
    assert result.status == 'mismatch_offline'
    def interrupt(*a):
        raise KeyboardInterrupt('sink')
    with pytest.raises(KeyboardInterrupt):
        run.run_synthetic_object_rank(**args, scratch=tmp_path, on_mismatch=interrupt)


def test_nested_comparison_does_not_pollute_capture(tmp_path, monkeypatch):
    args, _ = inputs()
    nested_args, _, _, _ = setup('day_aggregate')
    execute = comparison._execute_rank
    nested = []
    def execute_with_nested_compare(model, rows):
        if not nested:
            nested.append(True)
            assert comparison.compare_synthetic_object_rank(**nested_args).status == 'matched_offline'
        return execute(model, rows)
    monkeypatch.setattr(comparison, '_execute_rank', execute_with_nested_compare)
    outer_capture = []
    token = comparison._rank_capture.set(outer_capture)
    try:
        seen = []
        result = run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=verifier(args, seen))
        assert result.verification_status == 'accepted'
        assert len(seen) == 1 and outer_capture == []
        assert comparison._rank_capture.get() is outer_capture
    finally:
        comparison._rank_capture.reset(token)
    assert comparison._rank_capture.get() is None
    print('nested comparison isolated; outer ContextVar restored')


@pytest.mark.parametrize('case', ['grain', 'scope', 'definition', 'n'])
def test_refresh_and_comparison_metadata_must_agree(tmp_path, case):
    args, _ = inputs()
    meta = args['incremental_metadata']
    if case == 'grain':
        meta = replace(meta, grain='month_aggregate')
    elif case == 'scope':
        meta = replace(meta, scope=replace(meta.scope, start=meta.scope.start.replace(day=1)))
    elif case == 'definition':
        meta = replace(meta, definition_identity=replace(meta.definition_identity, mart_name='other'))
    elif case == 'n':
        meta = replace(meta, top_n=3)
    args.update(incremental_metadata=meta, full_metadata=meta)
    def forbidden(*a):
        pytest.fail('incomparable must not verify or notify')
    result = run.run_synthetic_object_rank(**args, scratch=tmp_path, verify_full=forbidden, on_mismatch=forbidden)
    assert result.status == 'incomparable_offline'
    assert result.replacement_candidate is None
    assert comparison._rank_capture.get() is None


def test_failure_never_compares(tmp_path, monkeypatch):
    args, _ = inputs()
    args['key_verified'] = False
    def forbidden(*a, **kw):
        pytest.fail('failed refresh must not compare')
    monkeypatch.setattr(run, 'compare_synthetic_object_rank', forbidden)
    assert run.run_synthetic_object_rank(**args, scratch=tmp_path).status == 'failed_offline'


def test_scope_does_not_split_mart_lock(tmp_path):
    args, _ = inputs()
    args['scope'] = object()
    results = []
    run_synthetic_refresh_once(tmp_path, args['name'], lambda: results.append(
        run.run_synthetic_object_rank(**args, scratch=tmp_path)))
    assert results[0].status == 'skipped_overlap'

"""합성 월 비교의 실제 조회·계산 중 경합과 실패 보존을 검증한다."""
from collections.abc import Mapping
from multiprocessing import get_context
from os import getpid
from unittest.mock import patch

import pytest

from generalization.source_v2 import local_month_comparison as api
from test_synthetic_incremental_month_comparison import (
    APR, DEC, FEB, JAN, MAR, NEW, NOV, OLD, _daily, _events, _full,
    _oracle, _plan, _project,
)


_MART = 'synthetic_previous_month'
_OWNER = (DEC, APR)
_OTHER = (JAN, APR)


class _Input:
    def __init__(self, value):
        self.value, self.reads = value, 0

    def __getattr__(self, name):
        self.reads += 1
        return getattr(self.value, name)


class _Prior(Mapping):
    def __init__(self, rows, hook=None):
        self.rows, self.reads, self.hook = rows, 0, hook

    def __getitem__(self, key):
        self.reads += 1
        row = self.rows[key]
        # 실제 최초 직전 행 조회를 끝낸 뒤에도 소유자는 잠금을 유지해야 한다.
        if self.reads == 1 and self.hook is not None:
            self.hook()
        return row

    def __iter__(self):
        raise AssertionError('직전 행 전체 순회 금지')

    def __len__(self):
        raise AssertionError('직전 행 전체 길이 조회 금지')


def _fixtures():
    events = _events(NEW)
    return _plan(), _daily(events), _full(_daily(_events(OLD))), events


def _kwargs(period):
    return dict(result_from=period[0], result_until=period[1],
                observed_from=NOV, observed_until=APR)


def _attempt(scratch, period, stage=None, hook=None):
    plan, daily, rows, events = _fixtures()
    snapshot = rows.copy()
    daily = _Input(daily)
    prior = _Prior(rows, hook if stage == 'prior' else None)
    completed = []
    real_calculate = api.compare_synthetic_month_amount

    def calculate(*args, **kwargs):
        row = real_calculate(*args, **kwargs)
        completed.append(row.month_utc)
        # 실제 비교 함수 안에서 첫 월 계산까지 마친 시점에 동기화한다.
        if len(completed) == 1 and stage == 'comparison':
            hook()
        return row

    with patch.object(api, 'compare_synthetic_refresh_months',
                      wraps=api.compare_synthetic_refresh_months) as compare, \
         patch.object(api, 'compare_synthetic_month_amount', side_effect=calculate):
        result = api.refresh_synthetic_month_comparison_once(
            plan, daily, prior, scratch=scratch, mart_id=_MART, **_kwargs(period))
        counts = (daily.reads, prior.reads, compare.call_count, len(completed))
    assert rows == snapshot and all(rows[m] is r for m, r in snapshot.items())
    if result[0] == 'ran_offline':
        assert result[1] is not None
        months = tuple(m for m in (DEC, JAN, FEB, MAR) if period[0] <= m < period[1])
        # 독립 원본 이벤트 스캔으로 기대값을 산출한다.
        assert tuple(_project(r) for r in result[1]) == tuple(_oracle(events, m) for m in months)
        assert result[1][-1] is rows[MAR]
        assert all(not r.publication_allowed for r in result[1])
    return getpid(), counts, result


def _contender(channel, scratch):
    # 한 자식이 경합과 해제 후 재획득을 모두 수행한다.
    with channel:
        for _ in range(2):
            assert channel.poll(15) and channel.recv() == 'run'
            channel.send(_attempt(scratch, _OTHER))


@pytest.mark.parametrize('stage', ['prior', 'comparison'])
def test_other_period_skips_inside_real_work_then_same_child_reacquires(tmp_path, stage):
    assert hasattr(api, 'refresh_synthetic_month_comparison_once')
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    lockfile = scratch / f'{_MART}.lock'
    ctx = get_context('spawn')
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_contender, args=(child, scratch))
    process.start()
    child.close()
    held = []

    def while_held():
        inode = lockfile.stat().st_ino
        parent.send('run')
        assert parent.poll(15), '잠금 보유 중 자식 응답 시간 초과'
        skipped = parent.recv()
        assert skipped == (process.pid, (0, 0, 0, 0), ('skipped_overlap', None))
        held.append((inode, skipped))

    with parent:
        try:
            owner = _attempt(scratch, _OWNER, stage, while_held)
            assert len(held) == 1 and owner[0] != process.pid
            assert owner[1][0] > 0 and owner[1][1:] == (1, 1, 3)
            inode, skipped = held[0]
            parent.send('run')
            assert parent.poll(15), '해제 후 자식 응답 시간 초과'
            recovered = parent.recv()
            assert recovered[0] == process.pid
            assert recovered[1][0] > 0 and recovered[1][1:] == (1, 1, 2)
            assert recovered[2][0] == 'ran_offline'
            assert tuple(r.month_utc for r in recovered[2][1]) == (JAN, FEB, MAR)
            assert lockfile.stat().st_ino == inode
            assert tuple(scratch.iterdir()) == (lockfile,)
            process.join(15)
            assert process.exitcode == 0
            print(f'stage={stage}; counts=(input,prior,comparison,month); owner={owner[1]}; '
                  f'overlap={skipped}; after_release={recovered[1]}; '
                  f'normal=ran_offline; same_pid=True; same_inode={inode}; raw_oracle_match=True')
        finally:
            # 실패한 경우에도 생성한 자식만 제한 시간 안에 종료·회수한다.
            if process.is_alive():
                process.terminate()
                process.join(15)
            if not process.is_alive():
                process.close()


def test_standalone_refusal_and_failures_preserve_prior_and_release(tmp_path):
    plan, daily, prior, _ = _fixtures()
    snapshot = prior.copy()
    kwargs = _kwargs(_OWNER)

    def attempt(**overrides):
        return api.refresh_synthetic_month_comparison_once(
            plan, daily, prior, scratch=tmp_path, mart_id=_MART, **(kwargs | overrides))

    original = api.refresh_synthetic_month_comparison(plan, daily, prior, **kwargs)
    assert original is not None and attempt() == ('ran_offline', original)
    inode = (tmp_path / f'{_MART}.lock').stat().st_ino
    with patch.object(api, 'compare_synthetic_refresh_months',
                      side_effect=AssertionError('거부 후 계산 금지')) as compare:
        assert attempt(result_until=None) == ('ran_offline', None)
        assert compare.call_count == 0
    # 기존 API의 중간 계산 ValueError 거부 정책을 그대로 보존한다.
    with patch.object(api, 'compare_synthetic_month_amount',
                      side_effect=[prior[DEC], ValueError('synthetic_refusal')]) as calculate:
        assert attempt() == ('ran_offline', None)
        assert calculate.call_count == 2
    failure = RuntimeError('synthetic_comparison_failed')
    with patch.object(api, 'compare_synthetic_refresh_months', side_effect=failure):
        with pytest.raises(RuntimeError) as caught:
            attempt()
    assert caught.value is failure
    with patch.object(_Prior, '__getitem__', side_effect=failure):
        with pytest.raises(RuntimeError) as caught:
            api.refresh_synthetic_month_comparison_once(
                plan, daily, _Prior(prior), scratch=tmp_path, mart_id=_MART, **kwargs)
    assert caught.value is failure
    assert attempt() == ('ran_offline', original)
    assert (tmp_path / f'{_MART}.lock').stat().st_ino == inode
    assert prior == snapshot and all(prior[m] is r for m, r in snapshot.items())
    print('standalone_equal=True; normal=ran_offline; refusal=(ran_offline,None); '
          'refusal_comparison_calls=0; late_refusal_month_calls=2; '
          'exception_identity=True; prior_preserved=True; recovery=True')


@pytest.mark.parametrize('guard', ['invalid_mart', 'public_directory', 'symlink_lock'])
def test_lock_guards_precede_entire_standalone_api(tmp_path, guard):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    mart = _MART
    if guard == 'invalid_mart':
        mart = '../invalid'
    elif guard == 'public_directory':
        scratch.chmod(0o755)
    else:
        target = tmp_path / 'untouched'
        target.write_text('synthetic unchanged')
        (scratch / f'{mart}.lock').symlink_to(target)
    with patch.object(api, 'refresh_synthetic_month_comparison',
                      side_effect=AssertionError('잠금 가드 뒤 입력 접근 금지')) as original:
        with pytest.raises((ValueError, OSError)):
            api.refresh_synthetic_month_comparison_once(
                object(), object(), object(), scratch=scratch, mart_id=mart)
        assert original.call_count == 0
    if guard == 'symlink_lock':
        assert target.read_text() == 'synthetic unchanged'
    print(f'lock_guard={guard}; standalone_calls=0; candidate_not_returned=True')

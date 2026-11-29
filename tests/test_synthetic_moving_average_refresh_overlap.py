"""실제 전체 대조 중 프로세스 간 경합과 해제 후 재획득을 검증한다."""
from collections.abc import Mapping
from datetime import date
from multiprocessing import get_context
from os import getpid
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import daily_aggregate_candidate as daily
from generalization.source_v2 import local_moving_average_comparison as full
from generalization.source_v2 import local_moving_average_refresh as api
from generalization.source_v2.month_window_boundary import UTCObservationRange
from generalization.source_v2.moving_average import summarize_synthetic_seven_day_average
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_incremental_moving_average import _NEW, _OLD, _independent_full, _plan, _project


_MART = 'caller_owned_seven_day_average'
_SCOPE = UTCObservationRange(date(2026, 1, 24), date(2026, 2, 9))
_OWNER_PERIOD = UTCObservationRange(date(2026, 1, 30), date(2026, 2, 6))
_OTHER_PERIOD = UTCObservationRange(date(2026, 1, 30), date(2026, 2, 9))


class _Prior(Mapping):
    def __init__(self, rows):
        self.rows = rows
        self.reads = 0

    def __getitem__(self, key):
        self.reads += 1
        return self.rows[key]

    def __iter__(self):
        self.reads += 1
        return iter(self.rows)

    def __len__(self):
        self.reads += 1
        return len(self.rows)


def _inputs(period):
    days = tuple(date.fromordinal(n) for n in range(period.start.toordinal(), period.end.toordinal()))
    stable = tuple((str(day), f'{day}T12:00:00Z', 7)
                   for day in (date.fromordinal(n) for n in range(_SCOPE.start.toordinal(), _SCOPE.end.toordinal()))
                   if day != date(2026, 1, 31))
    before, after = stable + (('moved', _OLD, 14),), stable + (('moved', _NEW, 14),)
    config = _load(SYNTHETIC)
    original = daily.prepare_daily_aggregate(config, 'daily_event_totals', before)
    prior = _Prior({day: summarize_synthetic_seven_day_average(original, as_of_utc=day) for day in days})
    return config, prior, after, days


def _attempt(scratch, period, during_full=None):
    config, prior, events, days = _inputs(period)
    completed = []

    def replay_day(*args, **kwargs):
        row = summarize_synthetic_seven_day_average(*args, **kwargs)
        completed.append(row.as_of_utc)
        # 실제 원본 재구축과 첫 날짜 전체 계산을 끝낸 채 잠금을 보유한다.
        if len(completed) == 1 and during_full is not None:
            during_full()
        return row

    with patch.object(daily, '_expected_rows', wraps=daily._expected_rows) as raw, patch.object(
        api, 'compare_synthetic_refresh_days', wraps=api.compare_synthetic_refresh_days,
    ) as delta, patch.object(
        api, 'compare_synthetic_seven_day_average', wraps=api.compare_synthetic_seven_day_average,
    ) as compare, patch.object(full, 'summarize_synthetic_seven_day_average', side_effect=replay_day):
        result = api.refresh_verified_synthetic_seven_day_average_once(
            config, 'daily_event_totals', _plan(_NEW), prior, events,
            scratch=scratch, mart_id=_MART, period=period, incremental_scope=_SCOPE, full_scope=_SCOPE,
        )
        counts = (raw.call_count, prior.reads, delta.call_count, compare.call_count, len(completed))
    if result[0] == 'ran_offline':
        assert result[1] is not None
        assert {day: _project(row) for day, row in result[1]} == _independent_full(events, days)
        assert dict(result[1])[days[0]] is prior.rows[days[0]]
        assert all(not row.publication_allowed for _, row in result[1])
    return getpid(), counts, result


def _contend(channel, scratch):
    # 동일한 자식 프로세스에서 경합과 해제 뒤 명시적 재호출을 수행한다.
    with channel:
        for _ in range(2):
            assert channel.poll(10) and channel.recv() == 'run'
            channel.send(_attempt(scratch, _OTHER_PERIOD))


def test_other_period_skips_during_full_replay_then_same_child_reacquires(tmp_path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    lockfile = scratch / f'{_MART}.lock'
    ctx = get_context('spawn')
    parent, child = ctx.Pipe()
    contender = ctx.Process(target=_contend, args=(child, scratch))
    contender.start()
    child.close()
    held = []

    def during_full():
        inode = lockfile.stat().st_ino
        parent.send('run')
        assert parent.poll(10), '잠금 보유 중 자식 응답 시간 초과'
        skipped = parent.recv()
        assert skipped == (contender.pid, (0, 0, 0, 0, 0), ('skipped_overlap', None))
        held.append((inode, skipped))

    with parent:
        try:
            owner = _attempt(scratch, _OWNER_PERIOD, during_full)
            assert len(held) == 1 and owner[0] != contender.pid
            assert owner[1] == (2, 1, 1, 1, 7)
            inode, skipped = held[0]
            parent.send('run')
            assert parent.poll(10), '해제 후 자식 응답 시간 초과'
            recovered = parent.recv()
            assert recovered[0] == contender.pid
            assert recovered[1] == (2, 2, 1, 1, 10)
            assert recovered[2][0] == 'ran_offline' and len(recovered[2][1]) == 10
            assert lockfile.stat().st_ino == inode
            contender.join(10)
            assert contender.exitcode == 0
            print(f'counts=(raw,prior,delta,full,full_days); owner={owner}; '
                  f'overlap={skipped}; after_release={recovered}; same_inode={inode}')
        finally:
            # 실패 시에도 이 테스트가 시작한 자식만 종료하고 회수한다.
            if contender.is_alive():
                contender.terminate()
                contender.join(10)
            if not contender.is_alive():
                contender.close()


def test_original_results_refusals_and_exception_identity_survive_lock(tmp_path):
    scratch = tmp_path / 'private'
    scratch.mkdir(mode=0o700)
    config, prior, events, _ = _inputs(_OWNER_PERIOD)

    def attempt(plan, **overrides):
        kwargs = dict(period=_OWNER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE)
        kwargs.update(overrides)
        return api.refresh_verified_synthetic_seven_day_average_once(
            config, 'daily_event_totals', plan, prior, events, scratch=scratch, mart_id=_MART, **kwargs,
        )

    original = api.refresh_verified_synthetic_seven_day_average(
        config, 'daily_event_totals', _plan(_NEW), prior, events,
        period=_OWNER_PERIOD, incremental_scope=_SCOPE, full_scope=_SCOPE,
    )
    assert attempt(_plan(_NEW)) == ('ran_offline', original)
    assert attempt(_plan(None)) == ('ran_offline', None)
    with pytest.raises(ValueError, match='^moving_average_observation_unconfirmed$'):
        attempt(_plan(_NEW), full_scope=None)
    failure = RuntimeError('synthetic_full_replay_failed')
    with patch.object(api, 'compare_synthetic_seven_day_average', side_effect=failure):
        with pytest.raises(RuntimeError) as caught:
            attempt(_plan(_NEW))
    assert caught.value is failure
    assert attempt(_plan(_NEW)) == ('ran_offline', original)
    print('standalone_equal=True; refused=(ran_offline,None); exception_identity=True; recovered=True')

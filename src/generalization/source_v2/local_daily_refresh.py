"""Refresh the fixed synthetic daily aggregate without publishing anything."""
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import DirectEventChange, _utc_day, plan_synthetic_event_refresh_periods
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS
from .refresh_overlap import run_synthetic_refresh_once


_MART = "daily_event_totals"
_DailyRow = tuple[str, int, int]
_AggregateEvent = tuple[str, str, int]
_DayMismatches = tuple[tuple[date, tuple[str, ...]], ...]
_MismatchSink = Callable[[_DayMismatches], None]


def _notify_daily_mismatches(
    incremental: tuple[_DailyRow, ...], full: tuple[_DailyRow, ...],
    sink: _MismatchSink | None,
) -> None:
    """기존 불일치 tuple에서 유일한 정규 UTC 일자와 실제 수치 차이만 투영한다."""
    if sink is None:
        return

    def unique_days(rows):
        by_day = {}
        duplicates = set()
        for row in rows:
            if type(row) is not tuple or len(row) != 3 or type(row[0]) is not str:
                continue
            try:
                day = date.fromisoformat(row[0])
            except ValueError:
                continue
            if day.isoformat() != row[0]:
                continue
            if day in by_day:
                duplicates.add(day)
            by_day[day] = row
        return {day: row for day, row in by_day.items() if day not in duplicates}

    left, right = unique_days(incremental), unique_days(full)
    # 누락·중복 키는 0으로 추정하지 않는다. 두 기존 수치 외의 값은 전달하지 않는다.
    mismatches = []
    for day in sorted(left.keys() & right.keys()):
        fields = tuple(name for index, name in ((1, 'event_count'), (2, 'amount_minor_sum'))
                       if type(left[day][index]) is int and type(right[day][index]) is int
                       and left[day][index] != right[day][index])
        if fields:
            mismatches.append((day, fields))
    if not mismatches:
        return
    # 수신기 Exception만 격리하며 재시도하지 않는다. BaseException은 전파한다.
    try:
        sink(tuple(mismatches))
    except Exception:
        pass


@dataclass(frozen=True)
class LocalRefreshReceipt:
    status: Literal["matched_offline", "mismatch_offline", "failed_offline", "skipped_overlap"]
    reasons: tuple[str, ...] = ()
    affected_days: tuple[str, ...] = ()
    rows: tuple[_DailyRow, ...] = ()
    publication_allowed: Literal[False] = field(default=False, init=False)
    published_at: None = field(default=None, init=False)


def refresh_synthetic_daily(
    config, updated_events: tuple[_AggregateEvent, ...], prior_rows: tuple[_DailyRow, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...], changes: tuple[DirectEventChange, ...],
    confirmed_event_times: tuple[tuple[str, datetime], ...], changed_product_keys: tuple[str, ...],
    key_verified: bool, scratch: Path | None = None,
    on_mismatch: _MismatchSink | None = None,
) -> LocalRefreshReceipt:
    """Refresh once; cooperating synthetic callers pass the same private local scope.

    on_mismatch는 선택적인 로컬 메모리 수신기다. 기본은 무알림이며 실제 차이가
    있는 UTC 일자·필드명 tuple 한 건만 기존 잠금 안에서 전달한다. 추가 계산이나
    저장·외부 전송은 없으며 수신기 Exception은 기존 receipt에 영향을 주지 않는다.
    """
    receipt = LocalRefreshReceipt("skipped_overlap", ("same_mart_busy",))
    entered = False

    def refresh() -> None:
        nonlocal receipt, entered
        entered = True
        receipt = _refresh_synthetic_daily(
            config, updated_events, prior_rows, events=events, versions=versions, changes=changes,
            confirmed_event_times=confirmed_event_times, changed_product_keys=changed_product_keys,
            key_verified=key_verified, on_mismatch=on_mismatch,
        )

    try:
        if scratch is None:
            # Preserve standalone calls without introducing a shared default lock namespace.
            with TemporaryDirectory(prefix="synthetic-daily-refresh-") as private:
                run_synthetic_refresh_once(Path(private), _MART, refresh)
        else:
            run_synthetic_refresh_once(scratch, _MART, refresh)
    except (OSError, ValueError):
        if entered:
            raise
        return LocalRefreshReceipt("failed_offline", ("synthetic_refresh_lock_unavailable",))
    return receipt


def _refresh_synthetic_daily(
    config, updated_events: tuple[_AggregateEvent, ...], prior_rows: tuple[_DailyRow, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...], changes: tuple[DirectEventChange, ...],
    confirmed_event_times: tuple[tuple[str, datetime], ...], changed_product_keys: tuple[str, ...],
    key_verified: bool, on_mismatch: _MismatchSink | None = None,
) -> LocalRefreshReceipt:
    """Use the UTC daily plan and a complete post-change aggregate fixture."""
    # Bind the refresh to the existing planner; callers cannot supply precomputed dates.
    try:
        plan = plan_synthetic_event_refresh_periods(
            events, versions, changes=changes, confirmed_event_times=confirmed_event_times,
            changed_product_keys=changed_product_keys, key_verified=key_verified,
        )
    except ValueError:
        return LocalRefreshReceipt("failed_offline", ("invalid_synthetic_refresh_plan_input",))
    if plan.status != "ready_offline":
        return LocalRefreshReceipt("failed_offline", plan.reasons)
    days = tuple(period.start.isoformat() for period in plan.day_aggregate)
    selected = set(days)

    # Keep the aggregate fixture bounded and use the same explicit UTC convention as the plan.
    if (type(updated_events) is not tuple or len(updated_events) > _MAX_FIXTURE_ROWS
            or type(prior_rows) is not tuple or len(prior_rows) > _MAX_FIXTURE_ROWS):
        return LocalRefreshReceipt("failed_offline", ("synthetic_fixture_limit",))
    if any(type(row) is not tuple or len(row) != 3 or type(row[0]) is not str
           or type(row[1]) is not int or type(row[2]) is not int for row in prior_rows):
        return LocalRefreshReceipt("failed_offline", ("invalid_prior_daily_rows",))
    try:
        affected = tuple(event for event in updated_events
                         if _utc_day(datetime.fromisoformat(event[1])).isoformat() in selected)
    except (IndexError, TypeError, ValueError):
        return LocalRefreshReceipt("failed_offline", ("invalid_synthetic_event",))

    sliced = prepare_daily_aggregate(config, _MART, affected)
    if sliced.status != "ready_offline":
        return LocalRefreshReceipt("failed_offline", (sliced.reason or "daily_slice_failed",))
    # Reuse #179's splice: replacing a planned day drops its old row when it emptied.
    untouched = tuple(row for row in prior_rows if row[0] not in selected)
    incremental = tuple(sorted(untouched + sliced.rows))
    # The full rebuild is only an oracle; it never supplies the returned rows.
    full = prepare_daily_aggregate(config, _MART, updated_events)
    if full.status != "ready_offline":
        return LocalRefreshReceipt("failed_offline", (full.reason or "daily_rebuild_failed",))
    if incremental != full.rows:
        receipt = LocalRefreshReceipt("mismatch_offline", ("full_recalculation_mismatch",), days)
        # 기존 대조·receipt 조립 직후, 같은 잠금 callback 안에서 두 tuple만 사용한다.
        _notify_daily_mismatches(incremental, full.rows, on_mismatch)
        return receipt
    return LocalRefreshReceipt("matched_offline", affected_days=days, rows=incremental)

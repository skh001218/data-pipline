"""Refresh the fixed synthetic daily aggregate without publishing anything."""
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate, prepare_daily_aggregate
from .month_window_boundary import UTCObservationRange
from .object_rank import MartDefinitionIdentity
from .event_refresh_periods import DirectEventChange, _utc_day, plan_synthetic_event_refresh_periods
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS
from .refresh_overlap import run_synthetic_refresh_once


_MART = "daily_event_totals"
_DailyRow = tuple[str, int, int]
_AggregateEvent = tuple[str, str, int]
_DayMismatches = tuple[tuple[date, tuple[str, ...]], ...]
_MismatchSink = Callable[[_DayMismatches], None]


def _daily_mismatches(
    incremental: tuple[_DailyRow, ...], full: tuple[_DailyRow, ...],
) -> _DayMismatches:
    """기존 불일치 tuple에서 유일한 정규 UTC 일자와 실제 수치 차이만 투영한다."""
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
    return tuple(mismatches)


def _notify_daily_mismatches(mismatches: _DayMismatches, sink: _MismatchSink | None) -> None:
    if sink is None or not mismatches:
        return
    # 수신기 Exception만 격리하며 재시도하지 않는다. BaseException은 전파한다.
    try:
        sink(mismatches)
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
    return _run_synthetic_daily(
        config, updated_events, prior_rows, events=events, versions=versions, changes=changes,
        confirmed_event_times=confirmed_event_times, changed_product_keys=changed_product_keys,
        key_verified=key_verified, scratch=scratch, on_mismatch=on_mismatch,
    )


def _run_synthetic_daily(
    config, updated_events, prior_rows, *, events, versions, changes,
    confirmed_event_times, changed_product_keys, key_verified, scratch, on_mismatch,
    _on_compared=None,
) -> LocalRefreshReceipt:
    """두 공개 경로가 기본 임시 범위까지 같은 단일 잠금 수명주기를 공유한다."""
    receipt = LocalRefreshReceipt("skipped_overlap", ("same_mart_busy",))
    entered = False

    def refresh() -> None:
        nonlocal receipt, entered
        entered = True
        receipt = _refresh_synthetic_daily(
            config, updated_events, prior_rows, events=events, versions=versions, changes=changes,
            confirmed_event_times=confirmed_event_times, changed_product_keys=changed_product_keys,
            key_verified=key_verified, on_mismatch=on_mismatch, _on_compared=_on_compared,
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
    key_verified: bool, on_mismatch: _MismatchSink | None = None, _on_compared=None,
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
        mismatches = (_daily_mismatches(incremental, full.rows)
                      if on_mismatch is not None or _on_compared is not None else ())
        if _on_compared is not None:
            _on_compared(receipt, sliced, full, mismatches)
        _notify_daily_mismatches(mismatches, on_mismatch)
        return receipt
    return LocalRefreshReceipt("matched_offline", affected_days=days, rows=incremental)


@dataclass(frozen=True)
class SyntheticDailyReplacementEvidence:
    """독립 원본 검증을 마친 이번 실행의 정확한 전체 행과 정의·UTC 범위다."""

    definition_identity: MartDefinitionIdentity
    observation_scope: UTCObservationRange
    full_rows: tuple[_DailyRow, ...]


@dataclass(frozen=True)
class SyntheticDailyReplacementResult:
    """기존 receipt 객체와 저장·반영하지 않는 전체 교체 제안을 분리한다."""

    receipt: LocalRefreshReceipt
    replacement_candidate: tuple[_DailyRow, ...] | None = None


_FullVerifier = Callable[
    [MartDefinitionIdentity, UTCObservationRange, tuple[_DailyRow, ...]],
    SyntheticDailyReplacementEvidence | None,
]


def _replacement_scope_valid(scope, updated_events, prior_rows, sliced_rows, full_rows,
                             changes, confirmed_event_times):
    """명시 범위만 사용하며 이미 준비한 입력·행을 잘라내지 않고 점검한다."""
    try:
        for rows in (prior_rows, sliced_rows, full_rows):
            if type(rows) is not tuple:
                return False
            seen = set()
            for row in rows:
                if (type(row) is not tuple or len(row) != 3 or type(row[0]) is not str
                        or type(row[1]) is not int or type(row[2]) is not int):
                    return False
                day = date.fromisoformat(row[0])
                if day.isoformat() != row[0] or day in seen:
                    return False
                seen.add(day)
                scope.require_days((day,), reason='daily_row_outside_scope')
        scope.require_days((_utc_day(datetime.fromisoformat(row[1])) for row in updated_events),
                           reason='daily_input_outside_scope')
        scope.require_days((_utc_day(moment) for change in changes
                            for moment in (change.before, change.after) if moment is not None),
                           reason='daily_change_outside_scope')
        scope.require_days((_utc_day(moment) for _, moment in confirmed_event_times),
                           reason='daily_confirmation_outside_scope')
    except (ValueError, TypeError, IndexError):
        return False
    return True


def refresh_synthetic_daily_with_replacement(
    config, updated_events: tuple[_AggregateEvent, ...], prior_rows: tuple[_DailyRow, ...], *,
    events: tuple[Event, ...], versions: tuple[Version, ...], changes: tuple[DirectEventChange, ...],
    confirmed_event_times: tuple[tuple[str, datetime], ...], changed_product_keys: tuple[str, ...],
    key_verified: bool,
    incremental_definition_identity: MartDefinitionIdentity | None,
    full_definition_identity: MartDefinitionIdentity | None,
    incremental_scope: UTCObservationRange | None, full_scope: UTCObservationRange | None,
    verify_full: _FullVerifier | None, scratch: Path | None = None,
    on_mismatch: _MismatchSink | None = None,
) -> SyntheticDailyReplacementResult:
    """기존 대조와 단일 잠금 안에서 독립 검증된 전체 교체 후보만 추가한다.

    호출자는 같은 snapshot의 정의와 반열림 UTC 관측 범위를 양쪽에 명시해야
    한다. 영향일·결과행으로 경계를 추정하지 않는다. verify_full은 신뢰하는
    로컬 독립 원본 오라클이며 전체 수치·키·순서·완전성과 정의·범위를 검증한
    뒤 전달받은 바로 그 불변 tuple의 근거를 반환해야 한다. API는 임의 콜백의
    독립성을 증명하지 않는다. 대조 판정만으로 만든 근거는 사용할 수 없다.
    복제·이전 실행·부분 행 근거는 거부한다. 실제 수치 차이와 누락이 섞인
    경우도 전체 검증이 필요하다. 알림 투영은 한 번만 공유하며 검증 예외는
    알림 후 원래 객체로 전파한다. 검증 예외와 수신기 BaseException이 겹치면
    검증 예외를 우선한다. 그 외에는 수신기 Exception만 격리하며 저장·교체·외부
    전송은 하지 않는다.
    """
    result = None

    def compared(receipt, sliced: DailyAggregateCandidate, full: DailyAggregateCandidate,
                 mismatches: _DayMismatches):
        nonlocal result
        candidate = None
        identity = full.definition_identity
        if (mismatches and verify_full is not None
                and type(identity) is MartDefinitionIdentity
                and type(sliced.definition_identity) is MartDefinitionIdentity
                and type(incremental_definition_identity) is MartDefinitionIdentity
                and type(full_definition_identity) is MartDefinitionIdentity
                and identity == sliced.definition_identity == incremental_definition_identity
                == full_definition_identity
                and type(incremental_scope) is UTCObservationRange
                and type(full_scope) is UTCObservationRange
                and incremental_scope == full_scope
                and _replacement_scope_valid(full_scope, updated_events, prior_rows,
                                             sliced.rows, full.rows, changes, confirmed_event_times)):
            try:
                evidence = verify_full(identity, full_scope, full.rows)
            except BaseException:
                # 검증 실패에도 같은 잠금 안에서 한 번 알리고 원래 검증 예외를 지킨다.
                try:
                    _notify_daily_mismatches(mismatches, on_mismatch)
                except BaseException:
                    pass
                raise
            if (type(evidence) is SyntheticDailyReplacementEvidence
                    and type(evidence.definition_identity) is MartDefinitionIdentity
                    and evidence.definition_identity == identity
                    and type(evidence.observation_scope) is UTCObservationRange
                    and evidence.observation_scope == full_scope
                    and evidence.full_rows is full.rows):
                candidate = full.rows
        # 독립 검증과 후보·반환 객체 조립까지 원래 잠금을 놓지 않는다.
        result = SyntheticDailyReplacementResult(receipt, candidate)

    receipt = _run_synthetic_daily(
        config, updated_events, prior_rows, events=events, versions=versions, changes=changes,
        confirmed_event_times=confirmed_event_times, changed_product_keys=changed_product_keys,
        key_verified=key_verified, scratch=scratch, on_mismatch=on_mismatch, _on_compared=compared,
    )
    return result if result is not None else SyntheticDailyReplacementResult(receipt)

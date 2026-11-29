"""단일 mart 잠금 안에서 합성 순위 실행·대조·독립 후보 검증을 연결한다."""
from dataclasses import dataclass, field
from typing import Literal

from .event_refresh_periods import Period
from .local_object_rank_comparison import (
    LocalObjectRankComparison, RankComparisonMetadata, _rank_capture,
    compare_synthetic_object_rank,
)
from .local_object_rank_refresh import RankRow, refresh_synthetic_object_rank
from .refresh_overlap import run_synthetic_refresh_once


FullRankRows = tuple[tuple[Period, tuple[RankRow, ...]], ...]


@dataclass(frozen=True)
class SyntheticObjectRankEvidence:
    """독립 원시 검증을 통과한 당회 전체 tuple과 정확한 산출 메타데이터다."""

    metadata: RankComparisonMetadata
    full_rows: FullRankRows


@dataclass(frozen=True)
class LocalObjectRankRun:
    status: Literal['matched_offline', 'mismatch_offline', 'incomparable_offline',
                    'failed_offline', 'skipped_overlap']
    reasons: tuple[str, ...] = ()
    comparison: LocalObjectRankComparison | None = None
    verification_status: Literal['not_requested', 'rejected', 'accepted'] = 'not_requested'
    replacement_candidate: FullRankRows | None = None
    execution_ready: Literal[False] = field(default=False, init=False)


def _notify(payload, sink):
    if sink is not None:
        try:
            sink(payload)
        except Exception:
            # 정상 경로는 일반 수신 예외만 격리하고 재시도하지 않는다.
            pass


def _evidence_matches(evidence, metadata, rows):
    # bool/int 동등성도 허용하지 않으며 복제·이전 실행 tuple을 거부한다.
    if type(evidence) is not SyntheticObjectRankEvidence:
        return False
    actual = evidence.metadata
    return (type(actual) is RankComparisonMetadata
            and type(actual.definition_identity) is type(metadata.definition_identity)
            and type(actual.top_n) is int
            and type(actual.scope) is type(metadata.scope)
            and actual.scope_confirmed is True
            and actual == metadata and evidence.full_rows is rows)


def run_synthetic_object_rank(
    config, name, period_inputs, prior_rows, *, grain, scope, scope_confirmed,
    events, versions, changes, confirmed_event_times, changed_product_keys, key_verified,
    full_config, full_raw, incremental_metadata, full_metadata, scratch,
    verify_full=None, on_mismatch=None,
) -> LocalObjectRankRun:
    """실제 기존 함수로 한 번 갱신·전체 replay 대조하고 별도 후보만 반환한다.

    같은 private scratch와 실제 mart name을 사용하는 호출은 범위에 관계없이
    하나의 잠금을 공유한다. 잠금 전에는 데이터 입력을 읽지 않는다. 검증기는
    대조 판정과 별개인 신뢰하는 독립 원시 오라클이며 정의·N·그레인·범위 및
    전달된 전체 tuple의 키·값·순서·완전성을 검증한 명시 근거를 반환해야 한다.
    콜백의 독립성 자체는 이 API로 증명하지 않는다. 저장·게시·외부 알림은 없다.
    일치는 진단만 반환하며 순위 전체를 불필요하게 반환하지 않는다.
    """
    result = LocalObjectRankRun('skipped_overlap', ('same_mart_busy',))
    entered = False

    def body():
        nonlocal result, entered
        entered = True
        refreshed = refresh_synthetic_object_rank(
            config, name, period_inputs, prior_rows, grain=grain, scope=scope,
            scope_confirmed=scope_confirmed, events=events, versions=versions,
            changes=changes, confirmed_event_times=confirmed_event_times,
            changed_product_keys=changed_product_keys, key_verified=key_verified,
        )
        if refreshed.status != 'ready_offline':
            result = LocalObjectRankRun('failed_offline', refreshed.reasons)
            return
        # 갱신의 실제 범위·그레인과 비교의 명시 산출 계약도 같아야 한다.
        if (type(incremental_metadata) is not RankComparisonMetadata
                or incremental_metadata.grain != grain
                or incremental_metadata.scope != scope
                or incremental_metadata.scope_confirmed is not scope_confirmed):
            result = LocalObjectRankRun('incomparable_offline', ('rank_refresh_metadata_mismatch',))
            return
        captured = []
        token = _rank_capture.set(captured)
        try:
            comparison = compare_synthetic_object_rank(
                config, full_config, name, refreshed.rows, full_raw,
                incremental_metadata=incremental_metadata, full_metadata=full_metadata,
            )
        finally:
            # 실패·중첩·BaseException을 포함한 모든 종료에서 바인딩을 되돌린다.
            _rank_capture.reset(token)
        if comparison.status != 'mismatch_offline':
            result = LocalObjectRankRun(comparison.status, comparison.reasons, comparison)
            return
        payload = tuple((diff.period, diff.differing_fields) for diff in comparison.differences)
        candidate = None
        verification = 'not_requested'
        if verify_full is not None:
            verification = 'rejected'
            if len(captured) == 1:
                full_rows = captured[0]
                try:
                    evidence = verify_full(full_metadata, full_rows)
                except BaseException:
                    # 검증 오류가 수신기 BaseException과 겹쳐도 원래 객체를 우선한다.
                    try:
                        _notify(payload, on_mismatch)
                    except BaseException:
                        pass
                    raise
                if _evidence_matches(evidence, full_metadata, full_rows):
                    candidate = full_rows
                    verification = 'accepted'
        _notify(payload, on_mismatch)
        result = LocalObjectRankRun(comparison.status, comparison.reasons, comparison,
                                    verification, candidate)

    try:
        run_synthetic_refresh_once(scratch, name, body)
    except (OSError, ValueError):
        if entered:
            raise
        return LocalObjectRankRun('failed_offline', ('synthetic_refresh_lock_unavailable',))
    return result

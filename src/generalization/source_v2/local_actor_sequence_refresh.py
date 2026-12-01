"""확인된 전체 합성 사용자 post-image만으로 순서형 퍼널 후보를 만든다."""
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from itertools import groupby
from typing import Literal

import duckdb

from ._mart_checks import require_check
from .actor_sequence import generate_actor_sequence
from .event_time_join_local import _MAX_FIXTURE_ROWS


SequenceEvent = tuple[str, str, str, datetime]
SequenceRow = tuple[str, str, str | None, str | None, str]


@dataclass(frozen=True)
class ActorSequenceChange:
    """추가는 before=None, 삭제는 after=None, 정정·이동은 양쪽 원본이 필요하다."""
    kind: Literal['added', 'modified', 'deleted']
    before: SequenceEvent | None
    after: SequenceEvent | None


@dataclass(frozen=True)
class CompleteActorSequence:
    """변경되지 않은 이벤트까지 포함한 한 사용자의 전체 변경 후 증거다."""
    rows: tuple[SequenceEvent, ...]
    complete: bool


@dataclass(frozen=True)
class LocalActorSequenceRefresh:
    status: Literal['ready_offline', 'failed_offline']
    reasons: tuple[str, ...] = ()
    rows: dict[str, SequenceRow] | None = None
    affected_actors: tuple[str, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def _key(value):
    # 키를 정규화하지 않는다. 순서를 보장할 수 있는 유효 ASCII만 허용한다.
    return type(value) is str and bool(value) and all(33 <= ord(c) <= 126 for c in value)


def _event(row):
    # 단계에 해당하지 않는 이벤트도 전체 이력에 포함하고 SQL이 걸러낸다.
    if (type(row) is not tuple or len(row) != 4 or not _key(row[0]) or not _key(row[1])
            or type(row[2]) is not str or not row[2]
            or type(row[3]) is not datetime or row[3].tzinfo is None
            or row[3].utcoffset() != timedelta(0)):
        raise ValueError


def _validated_rows(prior_rows) -> dict[str, SequenceRow]:
    if not isinstance(prior_rows, Mapping) or len(prior_rows) > _MAX_FIXTURE_ROWS:
        raise ValueError
    # boundary_unconfirmed는 이전 정책이므로 허용하지 않는다.
    # 검증한 행 객체를 바로 담아 조립 때 입력 매핑을 다시 읽지 않는다.
    validated = {}
    for actor, row in prior_rows.items():
        if (not _key(actor) or actor in validated or len(validated) >= _MAX_FIXTURE_ROWS
                or type(row) is not tuple or len(row) != 5 or row[0] != actor
                or not _key(row[1]) or any(v is not None and not _key(v) for v in row[2:4])
                or row[4] not in ('not_reached', 'reached', 'outside_window')
                or (row[2] is None and row[3] is not None)
                or (row[3] is None) != (row[4] == 'not_reached')
                or len(set(v for v in row[1:4] if v is not None)) != sum(v is not None for v in row[1:4])):
            raise ValueError
        validated[actor] = row
    return validated


def _execute_sequence(model, rows):
    """기존 생성 SQL과 actor-grain 검사를 격리된 메모리에서 그대로 실행한다."""
    # 빈 입력은 executemany에 넘기지 않고 별도 처리한다.
    if not rows:
        return ()
    with duckdb.connect(':memory:', config={
        'threads': '1', 'enable_external_access': 'false',
        'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false',
    }) as db:
        db.execute("set TimeZone = 'UTC'")
        db.execute('create table synthetic_common_events '
                   '(actor_id varchar, event_id varchar, action varchar, event_ts_utc timestamptz)')
        db.executemany('insert into synthetic_common_events values (?, ?, ?, ?)', rows)
        # SELECT 원문을 그대로 구체화하고 같은 모델의 그레인 검사로 확인한다.
        db.sql(model.sql).create('synthetic_actor_sequence_result')
        if db.execute(model.actor_grain_check_sql).fetchall():
            raise ValueError
        return tuple(db.table('synthetic_actor_sequence_result').fetchall())


def _direct_sequence(rows):
    expected = {}
    ordered = sorted(rows, key=lambda row: (row[0], row[3], row[1]))
    for actor, history in groupby(ordered, key=lambda row: row[0]):
        view = next((row for row in history if row[2] == 'view'), None)
        if view is None:
            continue
        cart = next((row for row in history if row[2] == 'cart'), None)
        paid = next((row for row in history if row[2] == 'order_paid'), None) if cart else None
        status = 'not_reached' if paid is None else (
            'reached' if paid[3] - view[3] <= timedelta(hours=168) else 'outside_window'
        )
        expected[actor] = (actor, view[1], cart[1] if cart else None, paid[1] if paid else None, status)
    return expected


def _checked_sequence(model, rows):
    actual = _execute_sequence(model, rows)
    expected = _direct_sequence(rows)
    require_check('ordered_actor_raw',
                  len(actual) == len(expected) and {row[0]: row for row in actual} == expected,
                  'independent_actor_sequence_mismatch')
    return actual


def refresh_synthetic_actor_sequence(
    config, name: str, actor_inputs: Mapping[str, CompleteActorSequence],
    prior_rows: Mapping[str, SequenceRow], *, changes: tuple[ActorSequenceChange, ...],
) -> LocalActorSequenceRefresh:
    """같은 정의의 prior에 영향 사용자만 교체한 메모리 후보를 반환한다.

    prior는 같은 UTC 경과 168시간 포함 정책으로 계산한 직전 합성 후보만
    허용한다. 이전 정책 결과를 소급 채택하거나 마이그레이션하지 않는다.
    이벤트 키는 전역 ID가 아니라 (actor_id, event_id)이다. 이동은 양쪽
    사용자에 영향을 준다. 전체 이력의 완전성은 신뢰하는 호출자가 명시하며
    확인된 빈 tuple과 누락을 구분한다. 함수는 부분 증거로 완전성을 추론하지
    않는다. 무영향 입력은 조회하지 않고 prior 행 객체를 그대로 보존한다.
    모든 검증·SQL 검사가 끝나기 전에는 후보를 공개하지 않는다. 저장하거나
    기존 결과를 교체하지 않으며 실패 진단에는 원본·예외 내용을 담지 않는다.
    """
    try:
        prior = _validated_rows(prior_rows)
        if (not isinstance(actor_inputs, Mapping) or type(changes) is not tuple
                or len(changes) > _MAX_FIXTURE_ROWS):
            raise ValueError
        model = generate_actor_sequence(config, name)
        affected = set()
        changed_keys = set()
        active = []
        for change in changes:
            if type(change) is not ActorSequenceChange:
                raise ValueError
            if change.kind not in ('added', 'modified', 'deleted'):
                raise ValueError
            if ((change.before is None) != (change.kind == 'added')
                    or (change.after is None) != (change.kind == 'deleted')):
                raise ValueError
            images = tuple(row for row in (change.before, change.after) if row is not None)
            for row in images:
                _event(row)
            keys = {row[:2] for row in images}
            # 같은 키를 여러 변경에 나누어 넣으면 삭제·추가 등의 증거가 모호해진다.
            if changed_keys & keys:
                raise ValueError
            changed_keys.update(keys)
            if len(changed_keys) > _MAX_FIXTURE_ROWS:
                raise ValueError
            if change.before == change.after:
                continue
            active.append(change)
            affected.update(row[0] for row in images)
        if len(affected) > _MAX_FIXTURE_ROWS:
            raise ValueError

        post = {}
        for actor in sorted(affected):
            evidence = actor_inputs[actor]
            if (type(evidence) is not CompleteActorSequence or evidence.complete is not True
                    or type(evidence.rows) is not tuple
                    or len(post) + len(evidence.rows) > _MAX_FIXTURE_ROWS):
                raise ValueError
            for row in evidence.rows:
                _event(row)
                if row[0] != actor or row[:2] in post:
                    raise ValueError
                post[row[:2]] = row

        # 추가·정정은 정확한 after, 삭제·이동은 old key 부재까지 확인한다.
        for change in active:
            before, after = change.before, change.after
            if after is not None and post.get(after[:2]) != after:
                raise ValueError
            if before is not None and (after is None or before[:2] != after[:2]):
                if before[:2] in post:
                    raise ValueError
        refreshed = _checked_sequence(model, tuple(post.values())) if affected else ()
        # 검사 성공 후에도 출력 키를 확인하고 모든 영향 prior를 제거한 뒤 조립한다.
        replacements = {}
        for row in refreshed:
            if row[0] not in affected or row[0] in replacements:
                raise ValueError
            replacements[row[0]] = row
        candidate = {actor: row for actor, row in prior.items() if actor not in affected}
        candidate.update(_validated_rows(replacements))
        if len(candidate) > _MAX_FIXTURE_ROWS:
            raise ValueError
        return LocalActorSequenceRefresh('ready_offline', rows=candidate,
                                         affected_actors=tuple(sorted(affected)))
    except Exception:
        # 매핑·DuckDB·구성 오류도 원문을 외부로 내보내지 않고 원자적으로 실패한다.
        return LocalActorSequenceRefresh('failed_offline', ('actor_sequence_refresh_rejected',))

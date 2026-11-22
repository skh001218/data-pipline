"""소유 fixture 입력에서 이번 run의 세션 재개방 관측치를 계산한다."""

from collections.abc import Set
from datetime import date

from psycopg import Connection, sql
from psycopg.rows import tuple_row


def session_reopen_report(
    connection: Connection,
    *,
    schema: str,
    table: str,
    processed_date: date,
    previous_d_source_event_ids: Set[str],
) -> dict[str, list[str] | int]:
    """이전 final 세션 중 D에 새 이벤트 ID가 있는 키와 건수를 반환한다.

    호출자가 소유 fixture 스키마, 유효 silver staging 및 이전 유효 real D의
    원본 이벤트 ID 집합을 제공한다.
    """
    if not schema.startswith("t2_") or schema == "t2_":
        raise ValueError("세션 품질 보고에는 t2_<식별자> fixture 스키마가 필요합니다.")

    query = sql.SQL("""
        select candidate.source_event_id, candidate.session_key, previous.status
        from {} as candidate
        left join {} as previous on previous.session_key = candidate.session_key
        where candidate.event_date = %s and candidate.data_origin = 'real'
          and candidate.source_event_id is not null
    """).format(
        sql.Identifier(schema, table),
        sql.Identifier(schema, "session_index_previous"),
    )
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute(query, (processed_date,))
        rows = cursor.fetchall()

    # 정확히 같은 ID는 속성이 달라진 경우에도 새 이벤트가 아니다.
    current_ids = {event_id for event_id, _, _ in rows}
    new_ids = current_ids.difference(previous_d_source_event_ids)
    keys = sorted({
        session_key
        for event_id, session_key, status in rows
        if event_id in new_ids and status == "final"
    })
    return {
        "reopened_after_final_keys": keys,
        "reopened_after_final_count": len(keys),
    }

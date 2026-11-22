"""호출자가 지정한 run의 staging 테이블에 silver 원본 행을 적재한다."""

from collections.abc import Iterable
from typing import Any

from psycopg import Connection, sql

_COLUMNS = (
    ("event_time", "TEXT"),
    ("event_type", "TEXT"),
    ("product_id", "TEXT"),
    ("category_id", "TEXT"),
    ("category_code", "TEXT"),
    ("brand", "TEXT"),
    ("price_raw", "TEXT"),
    ("price", "NUMERIC"),
    ("user_id", "TEXT"),
    ("user_session", "TEXT"),
    ("source_file_id", "TEXT"),
    ("source_record_no", "BIGINT"),
    ("source_event_id", "TEXT"),
    ("event_date", "DATE"),
    ("event_ts_utc", "TIMESTAMPTZ"),
    ("session_key", "TEXT"),
    ("data_origin", "TEXT"),
    ("quality_flags", "TEXT[]"),
)


def load_silver_rows(
    connection: Connection,
    rows: Iterable[dict[str, Any]],
    *,
    schema: str,
    table: str,
) -> int:
    """새 staging 테이블을 만들고 적재 건수를 반환한다.

    원문 금액과 silver에서 정제한 Decimal 또는 None을 그대로 전송한다.
    호출자가 사전 승인된 fixture 스키마와 run별 테이블을 제공하고 커밋·롤백을 관리한다.
    """
    for name in (schema, table):
        if not name or name != name.strip() or "\x00" in name or len(name.encode("utf-8")) > 63:
            raise ValueError("staging 식별자는 1~63바이트의 유효한 이름이어야 합니다.")
    if not schema.startswith("t2_") or schema == "t2_":
        raise ValueError("staging에는 t2_<식별자> fixture 스키마가 필요합니다.")
    if connection.autocommit:
        raise ValueError("staging COPY에는 호출자가 관리하는 트랜잭션이 필요합니다.")

    relation = sql.Identifier(schema, table)
    columns = tuple(name for name, _ in _COLUMNS)
    definitions = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(data_type))
        for name, data_type in _COLUMNS
    )
    create = sql.SQL("CREATE TABLE {} ({})").format(relation, definitions)
    copy = sql.SQL("COPY {} ({}) FROM STDIN").format(
        relation, sql.SQL(", ").join(map(sql.Identifier, columns))
    )

    count = 0
    with connection.cursor() as cursor:
        # 신규 생성으로 같은 이름의 객체와 동시 생성 충돌을 PostgreSQL에서 거부한다.
        cursor.execute(create)
        with cursor.copy(copy) as stream:
            for row in rows:
                if row["data_origin"] != "real":
                    raise ValueError("staging COPY는 data_origin=real 행만 받습니다.")
                stream.write_row(tuple(row[column] for column in columns))
                count += 1
    return count

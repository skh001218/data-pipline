"""v19 데모 파일 매핑을 호출자 소유 단일 트랜잭션에 연결한다.

유한 입력에만 적용한다. DB 연결/DDL/비밀 해석이나 실제 writer 등록은 하지 않는다.
"""
from collections.abc import Callable
from os import PathLike
from pathlib import Path
from typing import Literal, Protocol, TextIO

from .demo_input_events import NasaTables, Rees46Tables, map_nasa, map_rees46
from .demo_input_retail import RetailTables, map_retail

DemoSource = Literal['rees46', 'nasa_http', 'online_retail_ii']
DemoTables = Rees46Tables | NasaTables | RetailTables


class DemoBulkError(RuntimeError):
    """공개할 수 있는 고정 단계 코드. 원본 writer 예외는 출력하지 않는다."""


class DemoTransaction(Protocol):
    """세 소스가 공유하는 미게시 트랜잭션. 소유권과 회수는 제공자 책임이다.

    write는 source_id에 해당하는 행만 스테이징하고 자체 commit하면 안 된다.
    성공 메서드는 None을 반환하고 실패하면 예외를 발생시킨다. 실패한 begin이 남긴 자원과
    commit 결과를 알 수 없는 경우의 증거·연결 처리는 제공자가 책임진다.
    """

    def write(self, source_id: DemoSource, tables: DemoTables) -> None: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...


def load_demo_batch(*, rees46_stream: TextIO, rees46_sha256: str,
                    nasa_path: str | Path, nasa_contract: dict,
                    retail_path: str | PathLike[str], retail_contract: dict,
                    writer: Callable[[], DemoTransaction] | None = None) -> None:
    """승인된 호출자가 직접 주입한 쓰기 제공자 없이는 입력 열기 전에 거부한다.

    경로, 설정이나 환경으로 제공자를 찾지 않는다. 소스별 테이블 묶음은 합치지
    않으며, 향후 실제 대상/출처 확인과 격리 승인은 별도 필요하다.
    """
    if not callable(writer):
        raise DemoBulkError('approved_writer_unavailable')

    # 마지막 파일의 행과 EOF까지 성공하기 전에는 writer를 호출하지 않는다.
    rees46 = map_rees46(rees46_stream, rees46_sha256)
    nasa = map_nasa(nasa_path, nasa_contract)
    retail = map_retail(retail_path, retail_contract)

    try:
        transaction = writer()
    except Exception:
        raise DemoBulkError('writer_begin_refused') from None

    try:
        # 같은 products 이름을 쓰더라도 두 소스의 키를 여기서 합치지 않는다.
        batches: tuple[tuple[DemoSource, DemoTables], ...] = (
            ('rees46', rees46), ('nasa_http', nasa), ('online_retail_ii', retail),
        )
        for source_id, tables in batches:
            if transaction.write(source_id, tables) is not None:
                raise DemoBulkError('write_refused')
    except BaseException as failure:
        try:
            if transaction.rollback() is not None:
                raise DemoBulkError('rollback_unconfirmed')
        except Exception:
            # 쓰기 실패를 감추거나 회수 완료로 표시하지 않는다.
            raise DemoBulkError('write_refused_rollback_unconfirmed') from None
        if not isinstance(failure, Exception):
            raise
        raise DemoBulkError('write_refused') from None

    try:
        if transaction.commit() is not None:
            raise DemoBulkError('commit_outcome_unknown')
    except Exception:
        # 전송 후 응답만 없어졌을 수도 있다. rollback·재시도로 결과를 추측하지 않는다.
        raise DemoBulkError('commit_outcome_unknown') from None

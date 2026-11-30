"""실제 파일 리더와 트랜잭션 쓰기 대역을 연결해 오프라인 적재 경계를 확인한다."""
from datetime import timezone
from decimal import Decimal
from hashlib import sha256
from io import StringIO
from typing import Any

import pytest

from generalization.demo_bulk_offline import DemoBulkError, load_demo_batch
from test_demo_input_events import HEADER, NASA, ROW, nasa_contract
from test_demo_input_retail import contract, row, workbook


class MemoryWriter:
    # 공개 상태는 commit에서만 바뀐다. 두 번째 적재 전후에 실패를 주입할 수 있다.
    def __init__(self, fail=None):
        self.published: dict[str, Any] = {'previous': 'untouched'}
        self.pending: dict[str, Any] = {}
        self.calls = []
        self.fail = fail

    def begin(self):
        self.calls.append('begin')
        return self

    def write(self, source_id, tables):
        self.calls.append(source_id)
        self.pending[source_id] = tables
        if source_id == self.fail:
            raise RuntimeError('private writer details')

    def commit(self):
        self.calls.append('commit')
        if self.fail == 'commit':
            raise RuntimeError('private commit details')
        self.published = self.pending.copy()

    def rollback(self):
        self.calls.append('rollback')
        self.pending.clear()


def inputs(tmp_path, *, bad_retail=False):
    # 모두 기존 합성 fixture 생성기를 재사용한다. 입력은 실제 자료에서 가져오지 않는다.
    csv = HEADER + ROW
    nasa = tmp_path / 'synthetic.log'
    nasa.write_text(NASA, encoding='latin-1')
    retail = workbook(tmp_path / 'synthetic.xlsx', [[row()], [row(invoice='' if bad_retail else '002')]])
    return dict(rees46_stream=StringIO(csv), rees46_sha256=sha256(csv.encode()).hexdigest(),
                nasa_path=nasa, nasa_contract=nasa_contract(), retail_path=retail,
                retail_contract=contract())


def test_no_writer_refuses_before_input_access(tmp_path):
    # 스트림 읽기와 파일 열기보다 쓰기 권한 경계가 먼저 작동해야 한다.
    class Unreadable(StringIO):
        def read(self, size: int | None = -1, /) -> str:
            raise AssertionError('input must not be read')

    with pytest.raises(DemoBulkError, match='^approved_writer_unavailable$'):
        load_demo_batch(rees46_stream=Unreadable(), rees46_sha256='', nasa_path=tmp_path / 'absent',
                        nasa_contract={}, retail_path=tmp_path / 'absent', retail_contract={})


def test_three_mappers_write_in_one_transaction(tmp_path):
    writer = MemoryWriter()
    load_demo_batch(**inputs(tmp_path), writer=writer.begin)
    assert writer.calls == ['begin', 'rees46', 'nasa_http', 'online_retail_ii', 'commit']
    result = writer.published
    assert result['rees46']['products'] == [{'source_id': 'rees46', 'product_id': '00123'}]
    assert result['rees46']['app_events'][0]['created_at'].tzinfo is timezone.utc
    assert result['nasa_http']['access_log'][0]['action'] == '200'
    assert 'data_origin' not in result['nasa_http']['access_log'][0]
    assert result['online_retail_ii']['order_items'][0]['unit_price'] == Decimal('2.5499999999999998')
    assert 'total_amount' not in result['online_retail_ii']['orders'][0]


def test_late_invalid_input_never_opens_writer(tmp_path):
    writer = MemoryWriter()
    with pytest.raises(ValueError, match='^missing_invoice$'):
        load_demo_batch(**inputs(tmp_path, bad_retail=True), writer=writer.begin)
    assert writer.calls == [] and writer.pending == {} and writer.published == {'previous': 'untouched'}


@pytest.mark.parametrize('fail,code,tail', [
    ('nasa_http', 'write_refused', ['nasa_http', 'rollback']),
    ('commit', 'commit_outcome_unknown', ['online_retail_ii', 'commit']),
])
def test_writer_failure_never_retries_or_partially_publishes_in_double(tmp_path, fail, code, tail):
    writer = MemoryWriter(fail=fail)
    with pytest.raises(DemoBulkError, match=f'^{code}$'):
        load_demo_batch(**inputs(tmp_path), writer=writer.begin)
    assert writer.calls[-2:] == tail and writer.calls.count('begin') == 1
    assert writer.published == {'previous': 'untouched'}
    if fail != 'commit':
        assert writer.pending == {} and 'commit' not in writer.calls

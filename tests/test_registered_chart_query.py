from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import Mock

import pytest

from nl_mart.data_pipline_query import Dimension, Measure, RegisteredQueryCapability, build_presentation_plan
from nl_mart.query_presentation import build_slack_presentation
from nl_mart.registered_chart_query import ChartQueryCard, PublishedQueryCapability, RegisteredChartQuery
from nl_mart.stage2_query import QueryStatus, ReleaseIdentity, SlackQueryContext


CAP = RegisteredQueryCapability('sales.total', '판매', (Dimension('day', '날짜', 'time'),
    Dimension('region', '지역', 'category')), (Measure('amount', '매출', '원', True),
    Measure('orders', '주문 수', '건', True), Measure('buyers', '고유 구매자', '명', False)), 'Asia/Seoul')
WATERMARK = datetime(2026, 11, 10, 12, 30, tzinfo=UTC)
ACTOR = SlackQueryContext('user', 'channel', 'thread')
WRONG_THREAD = SlackQueryContext('user', 'channel', 'other')
RELEASE = ReleaseIdentity(1, 'private-ref', 'a' * 64)
ROWS = tuple(dict(region=label, amount=amount, orders=1, buyers=1)
             for label, amount in (('가', '40.50'), ('나', '30.75'), ('다', '20.25'), ('라', '9.50')))


def test_summary_rank_and_exact_other_split_units(monkeypatch):
    render = Mock(return_value=b'png')
    monkeypatch.setattr('nl_mart.query_presentation.render_chart_png', render)
    plan = build_presentation_plan({'metric': CAP.metric, 'dimensions': ['region'],
        'measures': ['amount', 'orders'], 'text': '막대로', 'top': 2}, CAP)
    result = build_slack_presentation(plan, ROWS, data_as_of=WATERMARK, font_path='unused')
    assert result.summary == ('결과 4개', '매출 합계: 101.00 원 · 주문 수 합계: 4 건')
    assert result.data_as_of == '2026-11-10 21:30+09:00'
    first, second = [call.kwargs for call in render.call_args_list]
    assert (first['unit'], second['unit']) == ('원', '건')
    assert first['rows'] == (('가', Decimal('40.50')), ('나', Decimal('30.75')), ('기타', Decimal('29.75')))
    assert dict(second['rows']) == {'가': 1, '나': 1, '기타': 2}
    assert '차원' not in result.interpretation and '지역' in result.interpretation
    for banned in ('구독', '재연', '미검증', '해시', 'receipt', 'private-ref', RELEASE.checksum):
        assert banned not in str(asdict(result))
        assert banned not in str(result.slack_blocks())
    assert result.slack_blocks()[-1]['text']['text'] == '데이터 기준 시각: 2026-11-10 21:30+09:00'


def test_rejects_nonadditive_other_and_duplicate_grain(monkeypatch):
    render = Mock(return_value=b'png')
    monkeypatch.setattr('nl_mart.query_presentation.render_chart_png', render)
    plan = build_presentation_plan({'dimensions': ['region'], 'measures': ['buyers'], 'top': 1}, CAP)
    with pytest.raises(ValueError, match='additive'):
        build_slack_presentation(plan, ROWS, data_as_of=WATERMARK, font_path='unused')
    with pytest.raises(ValueError, match='duplicate'):
        build_slack_presentation(plan, [ROWS[0], ROWS[0]], data_as_of=WATERMARK, font_path='unused')
    render.assert_not_called()


@pytest.fixture
def ports(monkeypatch):
    monkeypatch.setattr('nl_mart.query_presentation.render_chart_png', Mock(return_value=b'png'))
    state = dict(lookup=Mock(return_value=PublishedQueryCapability(CAP, RELEASE, WATERMARK)),
                 read_committed=Mock(return_value=RELEASE), can_read=Mock(return_value=True),
                 read_rows=Mock(return_value=ROWS), send=Mock())
    return RegisteredChartQuery(**state, font_path='unused'), state


def _prepare(service):
    return service.prepare(ACTOR, {'metric': CAP.metric, 'dimensions': ['region'], 'measures': ['amount'],
                                  'text': '히트맵으로', 'chart': 'heatmap'}, user_text='막대로')


def test_only_confirmed_same_context_reads_exact_release_and_delivers(ports):
    service, state = ports
    card = _prepare(service)
    assert isinstance(card, ChartQueryCard) and card.chart == 'bar'
    assert set(asdict(card)) == {'token', 'metrics', 'dimensions', 'period', 'filters', 'chart', 'data_as_of'}
    assert service.click(WRONG_THREAD, card.token) is QueryStatus.UNCONFIRMED
    state['read_rows'].assert_not_called()
    assert service.click(ACTOR, card.token) is QueryStatus.SENT
    state['read_rows'].assert_called_once()
    assert state['read_rows'].call_args.args[0] == RELEASE
    assert state['send'].call_args.args[0] == ACTOR
    assert service.click(ACTOR, card.token) is QueryStatus.UNCONFIRMED
    assert state['send'].call_count == 1


def test_superseded_released_and_late_revoked_queries_never_deliver(ports):
    service, state = ports
    old, current = _prepare(service), _prepare(service)
    assert service.click(ACTOR, old.token) is QueryStatus.UNCONFIRMED
    state['read_committed'].return_value = None
    assert service.click(ACTOR, current.token) is QueryStatus.UNAVAILABLE
    state['read_rows'].assert_not_called()
    state['read_committed'].return_value = RELEASE
    card = _prepare(service)
    state['can_read'].side_effect = [True, False]
    assert service.click(ACTOR, card.token) is QueryStatus.DENIED
    state['send'].assert_not_called()


def test_only_unmasked_catalog_columns_can_be_installed_as_chart_capabilities():
    columns = [{'name': 'day', 'role': 'time', 'masked': False},
               {'name': 'region', 'role': 'dimension', 'masked': False},
               *({'name': m.id, 'role': 'measure', 'masked': False} for m in CAP.measures)]
    def install(entries):
        return PublishedQueryCapability.from_catalog(
            metric=CAP.metric, label=CAP.label, timezone=CAP.timezone, dimensions=CAP.dimensions,
            measures=CAP.measures, release=RELEASE, data_as_of=WATERMARK,
            structure={'status': 'ok', 'columns': entries},
        )

    assert install(columns) == PublishedQueryCapability(CAP, RELEASE, WATERMARK)
    for invalid in (columns[:-1], [*columns, columns[0]], [{**columns[0], 'masked': True}, *columns[1:]]):
        with pytest.raises(ValueError):
            install(invalid)

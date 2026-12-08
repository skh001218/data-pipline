import json
from unittest.mock import Mock

import pytest

from db_explorer.stage2_source import SourceProvenance, Stage2Source
from generalization.source_v2.inspect_offline import MetadataSnapshot
from nl_mart.daily_design_selection import (
    DesignSelectionError, RegisteredDesignSource, RegisteredMetricDescription, select_daily_design,
)
from nl_mart.data_pipline_design import DesignContext
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.planning import Question
from nl_mart.source_scope import ConnectedSource
from nl_mart.stage2_design import Stage2Design

from test_game_design_evaluation import FIXTURE, QUESTION_KEYS, REPLAY
from test_stage2_design import pipeline, scripted_response


@pytest.fixture
def registered():
    result = {}
    for table, columns in FIXTURE['tables'].items():
        metadata = MetadataSnapshot({table: {'exists': True, 'columns': {
            name: {'exists': True, 'type_name': kind, 'nullable': False} for name, kind in columns.items()
        }}}, effective_write_capability=None)
        source = Stage2Source(SourceProvenance(f'src_{table}', 3, 'e' * 64, 'PRIVATE_ARTIFACT',
                                               f'{FIXTURE["source"]}.{table}'), metadata, Mock(spec_set=[]))
        enum = {'payment_status': ('COMPLETED', 'CANCELED', 'REFUNDED')} if table == 'purchases' else {}
        result[table] = RegisteredDesignSource(source, enum)
    return result


def proposal(case):
    return {'route': 'create', 'source': case['table'], 'name': case['id'].replace('-', '_'), 'day': case['day'],
            'timezone': FIXTURE['timezone'], 'filter': case.get('filter'), 'operation': case['op'],
            'column': case.get('column')}


def scripted(value):
    return ScriptedAdapter([RawResponse(json.dumps(value))])


@pytest.mark.parametrize('case', FIXTURE['cases'], ids=lambda case: case['id'])
def test_game_cases_select_then_use_existing_design_review(registered, case):
    if 'ask' in case:
        route, slots = REPLAY[case['id']]
        adapter = scripted({'route': 'clarify', 'slots': sorted(slots)} if route == 'create' else {'route': route})
    else:
        adapter = scripted(proposal(case))
    result = select_daily_design(case['text'], registered=registered, adapter=adapter)
    prompt = json.loads(adapter.requests[0].prompt)
    assert 'PRIVATE_ARTIFACT' not in adapter.requests[0].prompt
    assert prompt['request'] == case['text']
    assert prompt['catalog']['purchases']['approved_enum']['payment_status'] == ['COMPLETED', 'CANCELED', 'REFUNDED']
    assert all(not entry.source.artifacts.mock_calls for entry in registered.values())
    if 'ask' in case:
        assert isinstance(result, Question) and result.key == QUESTION_KEYS.get(case['ask'], case['ask'])
        return
    assert isinstance(result, Stage2Design)
    table = case['table']
    provenance = registered[table].source.provenance
    connected = ConnectedSource(provenance.source_id, 'fixture', ((provenance.relation, tuple(FIXTURE['tables'][table])),), 3)
    context = DesignContext('user', 'channel', provenance.source_id, (provenance.relation,))
    mart = {'name': proposal(case)['name'], 'op': 'aggregate', 'grains': ['day'],
            'measures': ['sum_paid_amount' if case['op'] == 'sum' else 'daily_count']}
    flow, _ = pipeline(result, connected, context, scripted_response(mart, 'daily aggregate'))
    review = flow.start(case['text'], context=context)
    card = flow.follow_up(review.continuation, {'example_calculation': 'confirm'}, context=context).detail
    plan = result.approved_plan(card)
    assert plan.mart_name == proposal(case)['name']
    assert plan.provenance == provenance and plan.date_column == case['day'] and plan.timezone == FIXTURE['timezone']
    assert (plan.filter_column, plan.filter_value) == tuple(case.get('filter', (None, None)))
    if case['op'] == 'sum':
        assert plan.measure_column == case['column']
    else:
        assert (plan.measures[0].operation, plan.measures[0].column) == (case['op'], case.get('column'))


def test_unapproved_literal_is_not_sent_and_cannot_enter_design(registered):
    original = registered['purchases']
    registered['purchases'] = RegisteredDesignSource(original.source, {})
    adapter = scripted(proposal(FIXTURE['cases'][0]))
    question = select_daily_design('일별 완료 결제액', registered=registered, adapter=adapter)
    assert isinstance(question, Question) and question.key == 'status_scope'
    assert 'COMPLETED' not in adapter.requests[0].prompt


def test_registered_metrics_are_metadata_only_and_query_does_not_prepare_a_design():
    adapter = scripted({'route': 'query'})
    metric = RegisteredMetricDescription('dm_daily_payment.total', '완료 결제액의 일별 합계')
    result = select_daily_design('11월 1~10일 결제액 보여줘', registered={}, adapter=adapter,
                                 registered_metrics=(metric,))
    assert isinstance(result, Question) and result.key == 'query_scope'
    prompt = json.loads(adapter.requests[0].prompt)
    assert prompt['catalog'] == {}
    assert prompt['registered_metrics'] == [{'name': metric.name, 'description': metric.description}]
    assert 'not design clarification' in prompt['query_routing']


def test_missing_metrics_keep_the_existing_design_clarification(registered):
    adapter = scripted({'route': 'clarify', 'slots': ['status_scope']})
    result = select_daily_design('결제액 마트', registered=registered, adapter=adapter)
    assert isinstance(result, Question) and result.key == 'status_scope'
    assert 'registered_metrics' not in json.loads(adapter.requests[0].prompt)


@pytest.mark.parametrize('change', [{'day': 'foreign_time'}, {'source': 'foreign_source'}, {'sql': 'SELECT 1'}])
def test_out_of_scope_proposals_fail_before_design(registered, change):
    with pytest.raises(ValueError):
        select_daily_design('일별 완료 결제액', registered=registered,
                            adapter=scripted(proposal(FIXTURE['cases'][0]) | change))


@pytest.mark.parametrize(('change', 'field', 'rule'), [
    ({'name': '결제 합계'}, 'name', 'ascii_identifier_required'),
    ({'source': 'game_demo.purchases'}, 'source', 'registered_catalog_key_required'),
    ({'day': 'purchases.purchased_at'}, 'day', 'registered_date_column_required'),
    ({'timezone': '+09:00'}, 'timezone', 'iana_timezone_required'),
    ({'operation': 'SUM'}, 'operation', 'aggregate_allowlist'),
    ({'filter': 'COMPLETED'}, 'filter', 'exact_column_value_pair_required'),
    ({'column': 'private_amount'}, 'column', 'registered_measure_column_required'),
])
def test_diagnostics_report_rule_not_model_value(registered, change, field, rule):
    with pytest.raises(DesignSelectionError) as raised:
        select_daily_design('daily sales', registered=registered,
                            adapter=scripted(proposal(FIXTURE['cases'][0]) | change))
    assert (raised.value.field, raised.value.rule) == (field, rule)
    assert next(iter(change.values())) not in str(raised.value)

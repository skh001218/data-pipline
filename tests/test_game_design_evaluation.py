"""Synthetic adapter replay; measures binding and fail-closed review, not LLM accuracy."""

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from db_explorer.stage2_source import SourceProvenance, Stage2Source
from generalization.source_v2.inspect_offline import MetadataSnapshot
from nl_mart.daily_design_policy import daily_design_question
from nl_mart.data_pipline_design import DesignContext, DesignReview
from nl_mart.stage2_design import Stage2Design, Stage2Measure
from nl_mart.source_scope import ConnectedSource
from test_stage2_design import pipeline, scripted_response


FIXTURE = json.loads(Path(__file__).with_name('fixtures').joinpath('game_design_evaluation.json').read_text())
# Replay decisions are kept separate from the expected human questions.
REPLAY = {
    'ambiguous-sales': ('create', frozenset({'status_scope', 'timezone'})),
    'ambiguous-date': ('create', frozenset({'date_column', 'timezone'})),
    'ambiguous-buyer': ('create', frozenset({'status_scope', 'grain'})),
    'ambiguous-zone': ('create', frozenset({'timezone'})),
    'query-not-create': ('query', frozenset()),
    'unsupported-join': ('unsupported', frozenset()),
}
QUESTION_KEYS = {'payment_status': 'status_scope', 'activity_timestamp': 'date_column'}


@pytest.mark.parametrize('case', FIXTURE['cases'], ids=lambda case: case['id'])
def test_registered_game_design_replay(case):
    if 'ask' in case:
        route, unresolved = REPLAY[case['id']]
        question = daily_design_question(route=route, unresolved=unresolved)
        assert question is not None and question.key == QUESTION_KEYS.get(case['ask'], case['ask'])
        assert question.message
        return
    assert daily_design_question(route='create', unresolved=frozenset()) is None
    table = case['table']
    columns = FIXTURE['tables'][table]
    schema = FIXTURE['source']
    relation = f'{schema}.{table}'
    provenance = SourceProvenance(f'src_{table}', 3, 'e' * 64, 'private-artifact-reference', relation)
    metadata = MetadataSnapshot({table: {'exists': True, 'columns': {
        name: {'exists': True, 'type_name': kind, 'nullable': False} for name, kind in columns.items()
    }}}, effective_write_capability=None)
    artifacts = Mock(spec_set=[])
    source = Stage2Source(provenance, metadata, artifacts)
    connected = ConnectedSource(provenance.source_id, 'fixture', ((relation, tuple(columns)),), 3)
    context = DesignContext('fixture-user', 'fixture-channel', provenance.source_id, (relation,))
    filter_column, filter_value = case.get('filter', (None, None))
    column = case.get('column')
    count_measures = () if case['op'] == 'sum' else (Stage2Measure('daily_count', case['op'], column),)
    design = Stage2Design(source, mart_name='daily_metric', date_column=case['day'], timezone=FIXTURE['timezone'],
                          measure_column=column if not count_measures else None, measures=count_measures,
                          filter_column=filter_column, filter_value=filter_value)
    scripted_mart = {'name': 'daily_metric', 'op': 'aggregate', 'grains': ['day'],
                     'measures': ['daily_count' if count_measures else 'sum_paid_amount']}
    flow, adapter = pipeline(design, connected, context, scripted_response(scripted_mart, '일별 집계 초안'))
    review = flow.start(case['text'], context=context)
    assert isinstance(review.detail, DesignReview) and review.detail.kind == 'examples'
    draft = flow.follow_up(review.continuation, {'example_calculation': 'confirm'}, context=context).detail
    plan = design.approved_plan(draft)
    assert plan.provenance == provenance
    assert (plan.date_column, plan.timezone, plan.filter_column, plan.filter_value) == (
        case['day'], FIXTURE['timezone'], filter_column, filter_value)
    assert (plan.measures, plan.measure_column) == (count_measures, column if not count_measures else None)
    (request,) = adapter.requests
    prompt = json.loads(request.prompt)
    assert prompt['request'] == case['text']
    assert set(prompt['schema']['tables']) == {table}
    assert prompt['profile_summaries'] == []
    assert all(text not in request.prompt for text in (*review.detail.examples, provenance.object_id, '2000-01-01'))
    assert review.model_output() == {'status': 'review_required'}
    assert not artifacts.mock_calls


def test_unknown_policy_never_falls_through_to_create():
    with pytest.raises(ValueError, match='unrecognized_design_policy'):
        daily_design_question(route='create', unresolved=frozenset({'unchecked'}))

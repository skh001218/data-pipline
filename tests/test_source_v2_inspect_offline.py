"""제품 모듈의 합성 inspect 경로만 검증한다. DB나 CLI provider는 만들지 않는다."""
import json
from copy import deepcopy

import pytest

from generalization.source_v2.inspect_offline import MetadataSnapshot, inspect_with_test_provider


CONFIG = {
    'contract_version': 2, 'source_id': 'fixture',
    'connection': {'kind': 'postgres', 'secret_ref': 'FIXTURE_REF', 'read_from': 'replica_or_cdc'},
    'tables': {
        'items': {'role': 'event_stream', 'capture': 'cdc', 'key': ['order_id', 'line_no'],
                  'time': 'created_at', 'mapping': {'action': 'event_type'}},
        'orders': {'role': 'entity_state', 'capture': 'cdc', 'key': 'id'},
    },
    'relationships': ['items.order_id -> orders.id'],
}


def observe(request):
    # 제공자에는 설정 원문/비밀 참조/연결 옵션이 전달되지 않는다.
    assert set(request) == {'items', 'orders'}
    assert request['items']['key'] == ('order_id', 'line_no')
    assert set(request['items']['columns']) == {'order_id', 'line_no', 'created_at', 'event_type'}
    return {table: {'exists': True, 'duplicate_keys': False, 'columns': {
        col: {'exists': True, 'role_type_compatible': True,
              'type_name': 'timestamp' if col == 'created_at' else 'text'}
        for col in requirement['columns']}} for table, requirement in request.items()}


FK = ((('items', ('order_id',)), ('orders', ('id',))),)


def test_draft_is_from_observed_fk_and_not_live_success():
    result = inspect_with_test_provider(CONFIG, lambda request: MetadataSnapshot(observe(request), False, FK))
    assert result['scope'] == 'synthetic_metadata_only'
    assert result['allowed_on_supplied_observations'] and not result['execution_ready']
    assert result['issues'] == [] and 'FIXTURE_REF' not in json.dumps(result)
    assert result['tables']['items']['columns']['created_at']['type_name'] == 'timestamp'
    assert result['tables']['items']['duplicate_keys'] is False
    assert result['relationship_drafts'] == [{'from_table': 'items', 'from_columns': ['order_id'],
        'to_table': 'orders', 'to_columns': ['id'], 'requires_review': True}]
    no_fk = inspect_with_test_provider(CONFIG, lambda request: MetadataSnapshot(observe(request), False))
    assert no_fk['relationship_drafts'] == []  # 설정 화살표를 FK 관측으로 둔갑시키지 않는다.


@pytest.mark.parametrize('case,path,code', [
    ('writes', 'connection.effective_write_capability', 'writes_observed'),
    ('unknown', 'connection.effective_write_capability', 'write_capability_unknown'),
    ('table', 'tables.orders', 'table_absent'),
    ('column', 'tables.items.columns.event_type', 'column_absent'),
    ('type', 'tables.items.columns.created_at', 'type_incompatible'),
    ('duplicate', 'tables.items.key', 'duplicate_keys'),
])
def test_refuses_observed_or_missing_required_evidence(case, path, code):
    def provider(request):
        observed = observe(request)
        if case == 'table':
            observed['orders']['exists'] = False
        if case == 'column':
            observed['items']['columns']['event_type']['exists'] = False
        if case == 'type':
            observed['items']['columns']['created_at']['role_type_compatible'] = False
        if case == 'duplicate':
            observed['items']['duplicate_keys'] = True
        return MetadataSnapshot(observed, {'writes': True, 'unknown': None}.get(case, False), FK)

    result = inspect_with_test_provider(CONFIG, provider)
    assert not result['allowed_on_supplied_observations'] and not result['execution_ready']
    assert {'path': path, 'code': code} in result['issues']
    assert result['relationship_drafts'] == []


def test_invalid_config_never_invokes_provider():
    invalid = deepcopy(CONFIG)
    invalid['connection']['read_only'] = False

    def forbidden(_):
        pytest.fail('invalid configuration invoked the provider')

    result = inspect_with_test_provider(invalid, forbidden)
    assert not result['configuration_valid'] and not result['execution_ready']
    assert any(issue['path'] == 'connection.read_only' for issue in result['issues'])

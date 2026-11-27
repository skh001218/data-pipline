"""실제 서비스 대신 순수 경계만 주입하는 Slack 최소 검사."""
from copy import deepcopy
from decimal import Decimal

from generalization.slack_menu import SlackController


class Service:
    catalog = {'sources': {'nasa_http': {
        'date_from': '1995-07-01', 'date_to': '1995-07-07', 'contract_version': 1,
        'dimension_values': {'action': ['200', '404']},
        'metrics': {'action_ratio': {'label': '요청 상태 비율', 'description': '일별 상태 비율',
                                    'unit': 'ratio', 'version': '1', 'grains': ['day'],
                                    'dimensions': ['action']}}}}}

    def __init__(self):
        self.calls = []

    def parse(self, text):
        return query(metric=text or 'action_ratio')

    def validate(self, value):
        return deepcopy(value)

    def run(self, value):
        self.calls.append(value)
        return {'query': value, 'rows': [], 'metric_definition': self.catalog['sources']['nasa_http']['metrics']['action_ratio'],
                'query_hash': 'a' * 64, 'data_origin': 'local',
                'data_from': '1995-07-01', 'data_to': '1995-07-07'}


def query(**changes):
    value = {'source_id': 'nasa_http', 'metric': 'action_ratio',
             'dimension_filters': {'action': '404'}, 'grain': 'day',
             'from': '1995-07-01', 'to': '1995-07-07'}
    value.update(changes)
    return value


def test_command_and_catalogue_menu(tmp_path):
    service = Service()
    controller = SlackController(service, allowed_channels=['C1'], output_dir=tmp_path)
    menu = controller.command('', channel_id='C1', user_id='U1')
    assert menu['kind'] == 'menu'
    assert menu['view']['type'] == 'modal'
    result = controller.command('action_ratio', channel_id='C1', user_id='U1')
    assert result['kind'] == 'result'
    assert len(service.calls) == 1
    assert '데이터가 없어요' in result['summary']
    assert '1995-07-01' in result['summary']
    assert 'local' in result['definition'] and 'a' * 64 in result['definition']


def test_channel_metric_filter_and_grain_rejected_before_run(tmp_path):
    service = Service()
    controller = SlackController(service, allowed_channels=['C1'], output_dir=tmp_path)
    assert controller.command('', channel_id='C2', user_id='U1') == {'kind': 'ignored'}
    assert controller.command('forged', channel_id='C1', user_id='U1')['kind'] == 'error'
    menu = controller.command('', channel_id='C1', user_id='U1')
    token = menu['view']['private_metadata']
    for change in ({'dimension_filters': {'action': 'secret'}}, {'grain': 'month'},
                   {'dimension_filters': {}}, {'metric': 'fake'}, {'table': 'private'}):
        assert controller.submit(query(_menu_token=token, **change), channel_id='C1', user_id='U1')['kind'] == 'error'
    assert not service.calls
    empty = SlackController(service, allowed_channels=[], output_dir=tmp_path)
    assert empty.command('action_ratio', channel_id='C1', user_id='U1') == {'kind': 'ignored'}


def test_menu_context_binding_and_submission(tmp_path):
    service = Service()
    controller = SlackController(service, allowed_channels=['C1', 'C2'], output_dir=tmp_path)
    menu = controller.command('', channel_id='C1', user_id='U1')
    token = menu['view']['private_metadata']
    for channel, user in [('C2', 'U1'), ('C1', 'U2')]:
        assert controller.submit(query(_menu_token=token), channel_id=channel, user_id=user)['kind'] == 'error'
    assert controller.submit(query(), channel_id='C1', user_id='U1')['kind'] == 'error'
    assert not service.calls
    assert controller.submit(query(_menu_token=token), channel_id='C1', user_id='U1')['kind'] == 'result'
    assert '_menu_token' not in service.calls[0]


def test_modules_import_lazily_and_menu_choices_match_catalogue(tmp_path, monkeypatch):
    import importlib
    import os
    import sys

    def forbidden(*args, **kwargs):
        raise AssertionError('import 중 환경 접근 금지')

    monkeypatch.setattr(os, 'getenv', forbidden)
    app_module = importlib.import_module('generalization.slack_app')
    importlib.import_module('generalization.slack_chart')
    assert 'slack_bolt' not in sys.modules
    assert 'matplotlib' not in sys.modules
    service = Service()
    service.catalog = deepcopy(service.catalog)
    source = service.catalog['sources']['nasa_http']
    source['metrics']['daily_activity'] = dict(source['metrics']['action_ratio'], dimensions=[])
    controller = SlackController(service, allowed_channels=['C1'], output_dir=tmp_path)
    menu = controller.command('', channel_id='C1', user_id='U1')['view']
    selected = {'source_id': 'nasa_http', 'metric': 'daily_activity'}
    updated = controller.menu_view(menu['private_metadata'], selected, channel_id='C1', user_id='U1')
    assert [block['block_id'] for block in updated['blocks']] == ['source_id', 'metric', 'grain', 'from__nasa_http', 'to__nasa_http']
    metric_options = updated['blocks'][1]['element']['options']
    assert {option['value'] for option in metric_options} == set(source['metrics'])
    state = {'state': {'values': {
        'source_id': {'source_id': {'selected_option': {'value': 'nasa_http'}}},
        'dimension__action': {'dimension__action': {'selected_option': {'value': '404'}}},
        'from': {'from': {'selected_date': '1995-07-01'}}}}}
    assert app_module._selection(state) == {'source_id': 'nasa_http', 'dimension_filters': {'action': '404'}, 'from': '1995-07-01'}


def test_real_sdk_injected_client_and_png(tmp_path, monkeypatch):
    """실제 Bolt는 실행하고 외부 API 메서드만 정확히 대역한다."""
    from pathlib import Path
    import time
    from slack_bolt.request import BoltRequest
    from slack_sdk import WebClient
    from slack_sdk.web import SlackResponse
    from generalization.slack_app import create_bolt_app

    client = WebClient(token='offline-fixture-only')
    recorded = []

    def offline(api_method):
        def call(self, **kwargs):
            # Bolt가 요청별 새 client를 만들더라도 실제 네트워크 호출은 절대 하지 않는다.
            assert self is client, '명시적으로 주입한 client가 요청 경로에서 보존되어야 합니다.'
            recorded.append((api_method, kwargs))
            return SlackResponse(client=self, http_verb='POST', api_url=api_method,
                                 req_args={}, data={'ok': True, 'team_id': 'TEAM1', 'user_id': 'BOT_USER',
                                                     'bot_id': 'BOT1', 'view': {'id': 'V1'}},
                                 headers={}, status_code=200)
        return call

    for method, api in [('auth_test', 'auth.test'), ('views_open', 'views.open'),
                        ('views_update', 'views.update'), ('chat_postEphemeral', 'chat.postEphemeral'),
                        ('files_upload_v2', 'files.uploadV2')]:
        monkeypatch.setattr(WebClient, method, offline(api))

    def wait_for(api, count=1):
        deadline = time.monotonic() + 2
        while sum(method == api for method, _ in recorded) < count and time.monotonic() < deadline:
            time.sleep(0.01)
        assert sum(method == api for method, _ in recorded) == count

    service = Service()
    controller = SlackController(service, allowed_channels=['C1'], output_dir=tmp_path)
    app = create_bolt_app(controller, token='offline-fixture-only', client=client)
    assert not recorded  # 앱 생성은 토큰 인증 API도 호출하지 않는다.
    payload = {'command': '/mart', 'text': '', 'channel_id': 'C1', 'user_id': 'U1',
               'trigger_id': 'T1', 'team_id': 'TEAM1', 'api_app_id': 'APP1'}
    assert app.dispatch(BoltRequest(body=payload, mode='socket_mode')).status == 200
    wait_for('views.open')
    assert not service.calls
    token = next(data['view']['private_metadata'] for method, data in recorded if method == 'views.open')
    state = {'source_id': {'source_id': {'selected_option': {'value': 'nasa_http'}}},
             'metric': {'metric': {'selected_option': {'value': 'action_ratio'}}},
             'dimension__action': {'dimension__action': {'selected_option': {'value': '404'}}},
             'grain': {'grain': {'selected_option': {'value': 'day'}}},
             'from': {'from': {'selected_date': '1995-07-01'}},
             'to': {'to': {'selected_date': '1995-07-07'}}}
    modal = {'type': 'view_submission', 'team': {'id': 'TEAM1'}, 'user': {'id': 'U1'},
             'api_app_id': 'APP1', 'view': {'type': 'modal', 'id': 'V1', 'callback_id': 'mart_menu',
                                          'private_metadata': token, 'state': {'values': state}}}
    assert app.dispatch(BoltRequest(body=modal, mode='socket_mode')).status == 200
    wait_for('chat.postEphemeral')
    assert len(service.calls) == 1
    tampered = deepcopy(modal)
    tampered['view']['state']['values']['dimension__action']['dimension__action']['selected_option']['value'] = 'secret'
    assert app.dispatch(BoltRequest(body=tampered, mode='socket_mode')).status == 200
    wait_for('chat.postEphemeral', 2)
    assert len(service.calls) == 1

    # A 경로의 실제 PNG 한 장으로 차트 생성과 업로드 인자 연결을 함께 확인한다.
    value = Decimal('123456789.123456789123456789')
    original_run = service.run

    def run_with_row(selected):
        result = original_run(selected)
        result['rows'] = [{'event_date': '1995-07-01', 'value': value}]
        result['contract_version'] = 1
        return result

    service.run = run_with_row
    payload['text'] = 'action_ratio'
    assert app.dispatch(BoltRequest(body=payload, mode='socket_mode')).status == 200
    wait_for('chat.postEphemeral', 3)
    assert len(service.calls) == 2
    uploads = [data for method, data in recorded if method == 'files.uploadV2']
    assert len(uploads) == 1 and uploads[0]['channel'] == 'C1'
    assert Path(uploads[0]['file']).read_bytes().startswith(b'\x89PNG\r\n\x1a\n')
    message = [data for method, data in recorded if method == 'chat.postEphemeral'][-1]
    assert str(value) in message['text']
    assert '시각화용 float' in message['blocks'][1]['text']['text']
    assert message['channel'] == 'C1' and message['user'] == 'U1'

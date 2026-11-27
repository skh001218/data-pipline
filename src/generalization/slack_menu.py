"""카탈로그 기반 A 명령과 B 메뉴. 외부 SDK 없이 검사할 수 있는 경계."""
from copy import deepcopy
from datetime import date
from secrets import token_urlsafe
from time import monotonic

_QUERY_KEYS = {'source_id', 'metric', 'dimension_filters', 'grain', 'from', 'to'}


def _option(value, label=None):
    return {'text': {'type': 'plain_text', 'text': str(label or value)[:75]}, 'value': str(value)}


class SlackController:
    def __init__(self, service, *, allowed_channels, output_dir):
        self.service = service
        self.allowed_channels = frozenset(allowed_channels)
        self.output_dir = output_dir
        self._contexts = {}

    def _allowed(self, channel_id, user_id):
        return bool(user_id) and channel_id in self.allowed_channels

    def _context(self, token, channel_id, user_id):
        context = self._contexts.get(token)
        if not context or context[:2] != (channel_id, user_id) or monotonic() - context[2] > 1800:
            raise ValueError('메뉴 사용자·채널이 일치하지 않거나 메뉴가 만료되었습니다.')
        return context

    def context_channel(self, token, *, user_id):
        """modal에 채널이 없어도 외부 metadata 대신 서버 문맥으로 복원한다."""
        context = self._contexts.get(token)
        if not context:
            raise ValueError('메뉴가 만료되었습니다.')
        self._context(token, context[0], user_id)
        return context[0]

    def command(self, text, *, channel_id, user_id):
        if not self._allowed(channel_id, user_id):
            return {'kind': 'ignored'}
        try:
            if not text.strip():
                now = monotonic()
                self._contexts = {key: value for key, value in self._contexts.items() if now - value[2] <= 1800}
                if len(self._contexts) >= 512:
                    self._contexts.pop(next(iter(self._contexts)))
                token = token_urlsafe(24)
                self._contexts[token] = (channel_id, user_id, now)
                return {'kind': 'menu', 'view': self.menu_view(token, {}, channel_id=channel_id, user_id=user_id)}
            return self._execute(self.service.parse(text))
        except (ValueError, KeyError, TypeError):
            return self._error()

    @staticmethod
    def _error():
        # 예외 원문에는 SQL·사용자 입력이 들어갈 수 있어 공개하지 않는다.
        return {'kind': 'error', 'text': '허용된 지표·필터·일별 기간과 메뉴 사용자·채널을 확인해 주세요.'}

    def _guard(self, query):
        source = self.service.catalog['sources'][query['source_id']]
        metric = source['metrics'][query['metric']]
        if query['grain'] != 'day' or query['grain'] not in metric['grains']:
            raise ValueError('허용되지 않은 단위')
        filters = query['dimension_filters']
        if not isinstance(filters, dict):
            raise ValueError('잘못된 필터')
        for dimension, value in filters.items():
            if dimension not in metric['dimensions'] or not isinstance(value, str) or value not in source['dimension_values'].get(dimension, []):
                raise ValueError('허용되지 않은 필터')
        if query['metric'] == 'action_ratio' and 'action' not in filters:
            raise ValueError('상태 비율에는 단일 action이 필요합니다.')
        if date.fromisoformat(query['from']) > date.fromisoformat(query['to']):
            raise ValueError('역전된 기간')
        return source, metric

    def _execute(self, query):
        normalized = self.service.validate(deepcopy(query))
        # 서비스 검증 뒤에도 실행 직전 현재 카탈로그와 지표·차원·단위를 대조한다.
        source, metric = self._guard(normalized)
        result = self.service.run(normalized)
        result = dict(result, query=normalized, metric_definition=deepcopy(metric),
                      contract_version=source['contract_version'])
        from generalization.slack_chart import render_response
        return dict(render_response(result, self.output_dir), kind='result')

    def submit(self, query, *, channel_id, user_id):
        if not self._allowed(channel_id, user_id):
            return {'kind': 'ignored'}
        try:
            if not isinstance(query, dict) or set(query) != _QUERY_KEYS | {'_menu_token'}:
                raise ValueError('잘못된 메뉴 입력')
            self._context(query['_menu_token'], channel_id, user_id)
            selected = {key: deepcopy(query[key]) for key in _QUERY_KEYS}
            source, _ = self._guard(selected)
            if not self._dates_in_source(source, selected['from'], selected['to']):
                raise ValueError('메뉴 조회 기간이 선택한 소스의 데이터 범위를 벗어났습니다.')
            return self._execute(selected)
        except (ValueError, KeyError, TypeError):
            return self._error()

    @staticmethod
    def _dates_in_source(source, start, end):
        # Keep modal dates within the chosen publication before running any query.
        return (date.fromisoformat(source['date_from']) <= date.fromisoformat(start)
                <= date.fromisoformat(end) <= date.fromisoformat(source['date_to']))

    def menu_view(self, token, selected, *, channel_id, user_id):
        self._context(token, channel_id, user_id)
        sources = self.service.catalog['sources']
        if not sources or len(sources) > 100:
            raise ValueError('메뉴 소스 개수 제한')
        source_id = selected.get('source_id', next(iter(sources)))
        source = sources[source_id]
        metrics = source['metrics']
        if not metrics or len(metrics) > 100:
            raise ValueError('메뉴 지표 개수 제한')
        metric_id = selected.get('metric', next(iter(metrics)))
        metric = metrics[metric_id]
        blocks = []

        def select(name, label, options, initial=None, optional=False):
            if not options or len(options) > 100:
                raise ValueError('메뉴 선택지 개수 제한')
            element = {'type': 'static_select', 'action_id': name, 'options': options}
            if initial is not None:
                element['initial_option'] = next(item for item in options if item['value'] == initial)
            blocks.append({'type': 'input', 'block_id': name, 'label': {'type': 'plain_text', 'text': label},
                           'optional': optional, 'dispatch_action': name in ('source_id', 'metric'), 'element': element})

        select('source_id', '소스', [_option(key) for key in sources], source_id)
        select('metric', '지표', [_option(key, value['label']) for key, value in metrics.items()], metric_id)
        for dimension in metric['dimensions']:
            values = source['dimension_values'].get(dimension, [])
            required = metric_id == 'action_ratio' and dimension == 'action'
            initial = selected.get('dimension_filters', {}).get(dimension, values[0] if required and values else None)
            select('dimension__' + dimension, dimension, [_option(value) for value in values], initial, not required)
        select('grain', '단위', [_option('day', '일별')], 'day')
        start, end = selected.get('from', source['date_from']), selected.get('to', source['date_to'])
        if not self._dates_in_source(source, start, end):
            start, end = source['date_from'], source['date_to']
        for name, label, chosen in [('from', '시작일', start), ('to', '종료일', end)]:
            # Slack preserves input if BOTH IDs match; a new source changes the date block ID.
            blocks.append({'type': 'input', 'block_id': f'{name}__{source_id}', 'label': {'type': 'plain_text', 'text': label},
                           'element': {'type': 'datepicker', 'action_id': name, 'initial_date': chosen}})
        return {'type': 'modal', 'callback_id': 'mart_menu', 'private_metadata': token,
                'title': {'type': 'plain_text', 'text': '로컬 마트'},
                'submit': {'type': 'plain_text', 'text': '보기'}, 'close': {'type': 'plain_text', 'text': '닫기'},
                'blocks': blocks}

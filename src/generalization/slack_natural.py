"""오프라인 D 해석·확인 경계. resolver는 주입하며 전송·등록·로그를 만들지 않는다."""
from copy import deepcopy
from datetime import date
import json
import re
from secrets import token_urlsafe
from threading import Lock
from time import monotonic

from generalization.catalog import validate_query


IR_FIELDS = frozenset({'source_id', 'metric', 'dimension_filters', 'grain', 'from', 'to'})
_PRIVATE_DIMENSION = re.compile(r'(?:actor|user|customer|session|host|ip|url|object|email|token|secret|password)', re.I)
_SENSITIVE = re.compile(
    r'https?://|www\.|[\w.+-]+@[\w.-]+\.[a-z]{2,}|'
    r'(?<![\w])(?:\d{1,3}\.){3}\d{1,3}(?![\w])|'
    r'\b[0-9a-f]{0,4}:[0-9a-f:]*:[0-9a-f:]+\b|'
    r'\b(?:[a-z0-9-]+\.)+(?:com|net|org|local|internal|edu|gov)\b|'
    r'\b(?:xox[baprs]-|sk-|AKIA)[a-z0-9_-]+|'
    r'\b(?:user|actor|customer|session|host|ip|url|email|token|secret|password|authorization)'
    r'(?:[_ -]?id)?\s*[:=]\s*\S+|'
    r'\b[CUW][A-Z0-9]{8,}\b|\b\d{3}-\d{2}-\d{4}\b|'
    r'\b(?:\+?\d[ -]?){10,15}\b|'
    r'(?<!\w)/[\w./?=&%-]+', re.I)


def _safe_text(value):
    return (isinstance(value, str) and len(value) <= 4096
            and not _SENSITIVE.search(value)
            and not any(ord(c) < 32 and c not in '\n\t' for c in value))


class NaturalBoundary:
    """resolver(payload)->여섯 필드 dict/JSON. B controller만 실행 권한을 갖는다.

    llm_dimension_allowlist는 계약에서 명시적으로 가져온 {source_id: [차원]}이다.
    미지정 차원은 전송·D 선택 모두 금지한다. pending과 질문/응답은 메모리에만 둔다.
    """

    def __init__(self, controller, resolver, *, llm_dimension_allowlist,
                 clock=monotonic, ttl=300, max_pending=128):
        if not callable(resolver) or not 0 < ttl <= 1800 or not 0 < max_pending <= 512:
            raise ValueError('잘못된 오프라인 경계 설정')
        self.controller = controller
        self.resolver = resolver
        self.allowlist = deepcopy(llm_dimension_allowlist)
        self.clock, self.ttl, self.max_pending = clock, ttl, max_pending
        self._pending = {}
        self._pending_lock = Lock()

    def fallback(self, *, channel_id, user_id):
        """추후 조건 바꾸기 버튼에서도 호출할 기존 B 메뉴 인터페이스."""
        return self.controller.command('', channel_id=channel_id, user_id=user_id)

    def _payload(self, question):
        if not _safe_text(question) or not question.strip():
            raise ValueError('민감하거나 빈 입력')
        sources = {}
        catalog = self.controller.service.catalog
        for sid, source in catalog['sources'].items():
            # 허용하지 않은 실제 차원 값은 질문에 들어 있어도 resolver에 보내지 않는다.
            allowed = self.allowlist.get(sid, [])
            if not isinstance(allowed, (list, tuple)) or any(not isinstance(d, str) for d in allowed):
                raise ValueError('명시적 차원 허용 목록 필요')
            values = {}
            for dimension, raw in source.get('dimension_values', {}).items():
                permitted = dimension in allowed and not _PRIVATE_DIMENSION.search(dimension)
                if not permitted:
                    if any(isinstance(v, str) and v and v.casefold() in question.casefold() for v in raw):
                        raise ValueError('비공개 차원 값 입력')
                    continue
                if (not isinstance(raw, list) or len(raw) > 200
                        or any(not _safe_text(v) or not v or len(v) > 64 for v in raw)):
                    raise ValueError('차원 값 전송 한도 또는 민감정보 위반')
                values[dimension] = list(raw)
            metrics = {}
            for mid, metric in source['metrics'].items():
                metrics[mid] = {key: deepcopy(metric[key]) for key in ('label', 'description', 'unit')}
                metrics[mid]['dimensions'] = list(metric['dimensions'])
            sources[sid] = dict(metrics=metrics, dimension_values=values,
                               date_from=source['date_from'], date_to=source['date_to'])
        # 스키마·테이블·버전·행·결과는 화이트리스트 투영에 포함하지 않는다.
        def check(value):
            if isinstance(value, dict):
                return all(_safe_text(k) and check(v) for k, v in value.items())
            if isinstance(value, list):
                return all(check(v) for v in value)
            return _safe_text(value)
        if not check(sources):
            raise ValueError('카탈로그 설명의 민감정보')
        return {'question': question, 'sources': sources}

    def _validate(self, candidate, payload):
        if not isinstance(candidate, dict) or set(candidate) != IR_FIELDS:
            raise ValueError('여섯 필드 IR 필요')
        normalized = validate_query(self.controller.service.catalog, deepcopy(candidate))
        # 상대 기간은 기존 검증기의 소스 마지막 날짜 기준 결과로 확정한다.
        query = {key: normalized[key] for key in IR_FIELDS}
        self.controller._guard(query)
        source = payload['sources'][query['source_id']]
        metric = source['metrics'][query['metric']]
        if (set(query['dimension_filters']) != set(metric['dimensions'])
                or any(v not in source['dimension_values'].get(k, [])
                       for k, v in query['dimension_filters'].items())):
            raise ValueError('D 허용 범위 밖 차원')
        if not (date.fromisoformat(source['date_from']) <= date.fromisoformat(query['from'])
                <= date.fromisoformat(query['to']) <= date.fromisoformat(source['date_to'])):
            raise ValueError('소스 기간 밖')
        return query

    def _prune(self):
        now = self.clock()
        self._pending = {k: v for k, v in self._pending.items() if now - v['created'] < self.ttl}

    def interpret(self, question, *, channel_id, user_id):
        if not self.controller._allowed(channel_id, user_id):
            return {'kind': 'ignored'}
        try:
            payload = self._payload(question)
            raw = self.resolver(deepcopy(payload))
            if isinstance(raw, str):
                # 중복 JSON 키도 모호한 해석으로 거절한다.
                def unique(pairs):
                    result = {}
                    for key, value in pairs:
                        if key in result:
                            raise ValueError('중복 JSON 키')
                        result[key] = value
                    return result
                if len(raw) > 16384:
                    raise ValueError('응답 크기 초과')
                raw = json.loads(raw, object_pairs_hook=unique)
            query = self._validate(raw, payload)
            # resolver가 실행 중 카탈로그를 바꾸어도 최초 표시 전에 다시 검사한다.
            query = self._validate(query, self._payload(question))
            token = token_urlsafe(24)
            # Bolt 리스너가 동시에 동작해도 발급·만료·소비가 서로 덮어쓰지 않는다.
            with self._pending_lock:
                self._prune()
                if len(self._pending) >= self.max_pending:
                    self._pending.pop(next(iter(self._pending)))
                self._pending[token] = dict(channel=channel_id, user=user_id, created=self.clock(), query=deepcopy(query))
            filters = ', '.join(f'{k}={v}' for k, v in sorted(query['dimension_filters'].items())) or '없음'
            text = (f"{query['source_id']} · {query['metric']} · 필터 {filters} · 일별 · "
                    f"{query['from']}~{query['to']} (상대 날짜 기준: 소스 마지막 날짜)")
            return {'kind': 'confirmation', 'token': token, 'query': deepcopy(query), 'text': text,
                    'actions': [{'action_id': 'g4_confirm', 'text': '보기', 'value': token},
                                {'action_id': 'g4_change', 'text': '조건 바꾸기', 'value': token}]}
        except Exception:
            # resolver 예외·출력·질문은 응답이나 로그에 복사하지 않는다.
            return self.fallback(channel_id=channel_id, user_id=user_id)

    def confirm(self, token, *, channel_id, user_id, action):
        """서버 토큰과 명시적 버튼 동작만 받는다. 클라이언트 IR은 받지 않는다."""
        if not self.controller._allowed(channel_id, user_id):
            return {'kind': 'ignored'}
        # 확인 문맥 대조와 소비를 한 잠금 안에서 처리하고, 조회는 잠금 밖에서 실행한다.
        with self._pending_lock:
            self._prune()
            pending = self._pending.get(token) if isinstance(token, str) else None
            if pending and (pending['channel'], pending['user']) == (channel_id, user_id):
                del self._pending[token]
            else:
                pending = None
        if pending is None:
            return self.fallback(channel_id=channel_id, user_id=user_id)
        if action != 'g4_confirm':
            return self.fallback(channel_id=channel_id, user_id=user_id)
        try:
            query = self._validate(pending['query'], self._payload('확인'))
            menu = self.fallback(channel_id=channel_id, user_id=user_id)
            if menu.get('kind') != 'menu':
                return menu
            menu_token = menu['view']['private_metadata']
            try:
                return self.controller.submit(dict(query, _menu_token=menu_token),
                                              channel_id=channel_id, user_id=user_id)
            finally:
                # D가 소유한 B 실행 토큰도 재사용하지 못하도록 소비한다.
                self.controller._contexts.pop(menu_token, None)
        except Exception:
            return self.fallback(channel_id=channel_id, user_id=user_id)

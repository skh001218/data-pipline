"""게시된 고정 마트의 일별 지표 목록과 A/B 공통 입력 검증."""
from copy import deepcopy
from datetime import date, timedelta
import re

# 패턴 정의는 질의 가능 목록이 아니다. 식별자 차원은 MVP에서 노출하지 않는다.
PATTERNS = {
    'daily_activity': {'grain': ['event_date'], 'metrics': ['event_count', 'actor_count']},
    'top_objects': {'grain': ['event_date', 'object_id'], 'metrics': ['event_count', 'object_rank']},
    'action_ratio': {'grain': ['event_date', 'action'], 'metrics': ['action_ratio']},
    'session_summary': {'grain': ['session_key'], 'metrics': ['event_count', 'session_duration_seconds']},
    'ordered_funnel': {'grain': ['event_date', 'step'], 'metrics': ['reach_count', 'conversion_rate']},
    'daily_revenue': {'grain': ['event_date'], 'metrics': ['net_amount', 'order_count', 'cancel_amount']},
    'customer_summary': {'grain': ['actor_id'], 'metrics': ['order_count', 'net_amount', 'first_order_date', 'last_order_date']},
}
# SQL 관계·열은 여기서만 선택한다. 사용자 입력을 식별자로 변환하지 않는다.
SPECS = {
    'rees46': ('event', {
        'active_users': ('mart_daily_kpi', 'session_start_date', 'active_users', '활동 사용자 수', 'count', []),
        'sessions': ('mart_daily_kpi', 'session_start_date', 'sessions', '세션 수', 'count', []),
    }),
    'nasa_http': ('request', {
        'event_count': ('daily_activity', 'event_date', 'event_count', '이벤트 수', 'count', []),
        'actor_count': ('daily_activity', 'event_date', 'actor_count', '고유 행위자 수', 'count', []),
        'action_ratio': ('action_ratio', 'event_date', 'ratio', '행위별 비율', 'ratio', ['action']),
    }),
    'online_retail_ii': ('transaction', {
        'event_count': ('daily_activity', 'event_date', 'event_count', '이벤트 수', 'count', []),
        'actor_count': ('daily_activity', 'event_date', 'actor_count', '고유 행위자 수', 'count', []),
        'net_amount': ('daily_revenue', 'event_date', 'net_amount', '원부호 순금액', 'amount', []),
        'order_count': ('daily_revenue', 'event_date', 'order_count', '취소 포함 송장 수', 'count', []),
        'cancel_amount': ('daily_revenue', 'event_date', 'cancel_amount', '원부호 취소 금액', 'amount', []),
    }),
}


def identifier(value):
    if not isinstance(value, str) or re.fullmatch(r'[a-z_][a-z0-9_]{0,62}', value) is None:
        raise ValueError('안전한 게시 식별자가 필요합니다')
    return value


def iso_date(value):
    if not isinstance(value, str) or re.fullmatch(r'\d{4}-\d{2}-\d{2}', value) is None:
        raise ValueError('ISO 날짜가 필요합니다')
    return date.fromisoformat(value)


def build_catalog(contracts, publications):
    sources = {}
    for c in contracts:
        sid = c['source_id']
        if sid in sources or sid not in SPECS or c['log_type'] != SPECS[sid][0]:
            raise ValueError('지원하지 않거나 중복된 소스')
        if sid not in publications:
            continue
        p = publications[sid]
        schema = identifier(p['schema'])
        start, end = iso_date(p['date_from']), iso_date(p['date_to'])
        if start > end or type(c['contract_version']) is not int or c['contract_version'] < 1:
            raise ValueError('게시 기간 또는 계약 버전 오류')
        metrics = {}
        for mid, (table, day, column, label, unit, dims) in SPECS[sid][1].items():
            if table not in c['marts'] or table not in p['tables']:
                continue
            description = '일별 값만 조회하며 기간 전체 distinct/비율로 합산하지 않습니다.'
            if sid == 'online_retail_ii':
                description += ' InvoiceDate의 Europe/London 해석은 구현 가정입니다. 금액은 Quantity×Price 원부호, 취소 포함 송장 수입니다.'
            if mid == 'action_ratio':
                description += ' NULL 행위 포함 일별 분모; 소수 6자리 반올림; action 한 값 필수.'
            metrics[mid] = dict(label=label,description=description,unit=unit,version='v1',
                grains=['day'],dimensions=list(dims),pattern='daily_activity' if table == 'mart_daily_kpi' else table)
        # 허용 action만 공개하며 호스트/고객/대상 식별자는 노출하지 않는다.
        dims = {}
        if any('action' in m['dimensions'] for m in metrics.values()):
            actions = p.get('dimension_values', {}).get('action', [])
            if not isinstance(actions, list) or any(not isinstance(v, str) or re.fullmatch(r'[1-5][0-9]{2}', v) is None for v in actions):
                raise ValueError('허용 action 게시값 오류')
            dims['action'] = sorted(set(actions))
            if not dims['action']:
                metrics.pop('action_ratio', None)
        sources[sid] = dict(date_from=start.isoformat(),date_to=end.isoformat(),
            contract_version=c['contract_version'],metrics=metrics,dimension_values=dims,
            schema=schema)
    return {'sources':sources,'patterns':deepcopy(PATTERNS)}


def validate_query(catalog, query):
    keys = {'source_id','metric','dimension_filters','grain','from','to','relative_period'}
    if not isinstance(query, dict) or set(query) - keys:
        raise ValueError('미등록 질의 키')
    sid, mid = query.get('source_id'), query.get('metric')
    if not isinstance(sid,str) or sid not in catalog['sources']:
        raise ValueError('미등록 소스')
    source = catalog['sources'][sid]
    if not isinstance(mid,str) or mid not in source['metrics']:
        raise ValueError('미등록 지표')
    if query.get('grain', 'day') != 'day':
        raise ValueError('day 그레인만 지원합니다')
    filters = query.get('dimension_filters', {})
    dims = source['metrics'][mid]['dimensions']
    if not isinstance(filters,dict) or set(filters) != set(dims):
        raise ValueError('지표별 차원 필터를 정확히 지정해야 합니다')
    if any(not isinstance(v,str) or v not in source['dimension_values'][k] for k,v in filters.items()):
        raise ValueError('허용 밖 차원 값')
    start, end = query.get('from'), query.get('to')
    relative = None
    if start in ('last_7_days','last_30_days'):
        if end is not None:
            raise ValueError('상대기간에 to를 함께 지정할 수 없습니다')
        anchor = iso_date(source['date_to'])
        days = 7 if start == 'last_7_days' else 30
        relative = dict(expression=start,anchor=anchor.isoformat())
        start, end = (anchor-timedelta(days=days-1)).isoformat(), anchor.isoformat()
    a,b = iso_date(start), iso_date(end)
    if a > b or (b-a).days >= 1000:
        raise ValueError('기간 순서 오류 또는 1000일 상한 초과')
    result = dict(source_id=sid,metric=mid,dimension_filters=dict(filters),grain='day',**{'from':start,'to':end})
    # 재검증 시 상대기간 표시는 정규화된 기간과 anchor를 다시 대조한다.
    if relative is None and 'relative_period' in query:
        r = query['relative_period']
        if not isinstance(r,dict) or set(r) != {'expression','anchor'} or r['expression'] not in ('last_7_days','last_30_days'):
            raise ValueError('상대기간 메타데이터 오류')
        expected = validate_query(catalog,dict(result,**{'from':r['expression'],'to':None}))
        if expected['from'] != start or expected['to'] != end or r != expected['relative_period']:
            raise ValueError('상대기간 메타데이터 불일치')
        relative = dict(r)
    if relative:
        result['relative_period'] = relative
    return result


def parse_command(catalog, text):
    if not isinstance(text,str):
        raise ValueError('명령 문자열이 필요합니다')
    parts = text.split()
    if len(parts) < 2:
        raise ValueError('소스와 지표를 지정해야 합니다')
    q = dict(source_id=parts[0],metric=parts[1],dimension_filters={})
    seen = set()
    for part in parts[2:]:
        if part.count('=') != 1:
            raise ValueError('key=value 형식 오류')
        key,value = part.split('=')
        if key in seen or not value:
            raise ValueError('중복 키 또는 빈 값')
        seen.add(key)
        if key in ('grain','from','to'):
            q[key] = value
        elif key == 'action':
            q['dimension_filters'][key] = value
        else:
            raise ValueError('미등록 명령 키')
    return validate_query(catalog,q)

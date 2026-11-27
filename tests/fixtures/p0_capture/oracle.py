"""검사 모델을 가져오지 않는 별도 전체 이력 오라클이다."""
from datetime import datetime, timedelta

def instant(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))

def eligible(rows, previous, at, overlap):
    # 검사 모델의 문자열 비교 대신 시각 차이를 직접 계산한다.
    return sorted(r['key'] for r in rows
                  if instant(r['commit_time']) <= instant(at)
                  and instant(previous) - timedelta(minutes=overlap) <= instant(r['event_time']) <= instant(at))

def full_cdc(fixture, through):
    # 변경을 순차 적용하지 않고 키별 마지막 변경으로 현재 상태를 구한다.
    keys = {r['key'] for r in fixture['snapshot']['rows']} | {c['key'] for c in fixture['changes']}
    result = []
    for key in sorted(keys):
        history = [c for c in fixture['changes'] if c['key'] == key and fixture['snapshot']['checkpoint'] < c['lsn'] <= through]
        if history:
            latest = max(history, key=lambda c:c['lsn'])
            if latest['op'] != 'DELETE':
                result.append(latest['after'])
        else:
            result.extend(r for r in fixture['snapshot']['rows'] if r['key'] == key)
    return result

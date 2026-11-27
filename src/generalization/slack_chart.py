"""LLM 없이 정확한 원래 수치와 local 실행 근거를 표시한다."""
from pathlib import Path
from uuid import uuid4


def _plain(text):
    return {'type': 'section', 'text': {'type': 'plain_text', 'text': text[:3000]}}


def render_response(result, output_dir):
    query = result['query']
    metric = result['metric_definition']
    if result['data_origin'] != 'local':
        raise ValueError('G3는 local 결과만 표시합니다.')
    rows = result['rows']
    if len(rows) > 1000:
        raise ValueError('결과 행 상한을 초과했습니다.')
    filters = ', '.join(f'{key}={value}' for key, value in sorted(query['dimension_filters'].items()))
    period = f"{query['from']}~{query['to']}"
    prefix = f"{metric['label']} · {filters} · 일별 · {period}"
    valid = [row for row in rows if row['value'] is not None]
    if not valid:
        summary = f"해당 기간에 데이터가 없어요. 이 데이터의 기간은 {result['data_from']}~{result['data_to']}입니다."
    else:
        # Decimal을 float로 바꾸는 곳은 그림 좌표뿐이며 원래 마지막 값은 그대로 표시한다.
        summary = f"{prefix} · 마지막 값 {valid[-1]['value']} {metric['unit']} ({valid[-1]['event_date']})"
    definition = (f"{query['source_id']}/{query['metric']} · 지표 버전 {metric['version']} · "
                  f"계약 버전 {result['contract_version']} · local · 쿼리 해시 {result['query_hash']}\n"
                  f"{metric['description']}\n조회 기간 {period} · 실제 데이터 {result['data_from']}~{result['data_to']}")
    if query.get('relative_period'):
        definition += f"\n상대기간 {query['relative_period']} → {period} (소스 데이터 마지막 날 기준)"
    png_path = None
    if valid:
        # matplotlib은 실제 그림이 필요한 호출에서만 가져오며 전역 backend를 변경하지 않는다.
        from matplotlib.figure import Figure
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        output = Path(output_dir)
        output.mkdir(parents=True, exist_ok=True)
        figure = Figure(figsize=(8, 4), layout='constrained')
        canvas = FigureCanvasAgg(figure)
        axis = figure.subplots()
        axis.plot([str(row['event_date']) for row in rows],
                  [float(row['value']) if row['value'] is not None else float('nan') for row in rows], marker='o')
        axis.set_xlabel('event_date (day)')
        axis.set_ylabel(str(metric['unit']))
        axis.tick_params(axis='x', labelrotation=35)
        png_path = str(output / f'mart-{uuid4().hex}.png')
        canvas.print_png(png_path)
        figure.clear()
        definition += '\n그래프 좌표는 시각화용 float이며 요약의 마지막 값은 원래 수치입니다.'
    return {'png_path': png_path, 'summary': summary, 'definition': definition,
            'blocks': [_plain(summary), _plain(definition)]}

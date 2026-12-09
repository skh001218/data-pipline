"""Format only approved query results; no model, SQL, or transport dependency."""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, localcontext
from pathlib import Path
from zoneinfo import ZoneInfo

from .data_pipline_query import PresentationPlan
from .query_chart_png import render_chart_png


@dataclass(frozen=True)
class ChartAttachment:
    title: str
    png: bytes


@dataclass(frozen=True)
class SlackQueryPresentation:
    interpretation: str
    summary: tuple[str, ...]
    data_as_of: str
    headings: tuple[str, ...]
    table: tuple[tuple[str, ...], ...]
    charts: tuple[ChartAttachment, ...]

    def slack_blocks(self) -> list[dict]:
        """A bounded Block Kit payload; images travel as tool attachments."""
        def text_block(value: str) -> dict:
            return {'type': 'section', 'text': {'type': 'plain_text', 'text': value[:2900], 'emoji': False}}

        blocks = [text_block(self.interpretation), text_block('\n'.join(self.summary))]
        if self.table:
            lines = [' | '.join(self.headings), *(' | '.join(row) for row in self.table)]
            blocks.append(text_block('\n'.join(lines)))
        blocks.append(text_block('데이터 기준 시각: ' + self.data_as_of))
        return blocks


def _escape(value: object) -> str:
    text = str(value)
    if not text.isprintable() or len(text) > 240:
        raise ValueError('invalid display text')
    return text.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;').replace('`', '′')


def _number(raw: object) -> Decimal | None:
    if raw is None:
        return None
    if type(raw) not in (int, Decimal, str):
        raise ValueError('invalid result value')
    result = Decimal(raw)
    # Bound output formatting and exact Decimal summation before rendering.
    if not result.is_finite() or len(result.as_tuple().digits) > 50 or not -30 <= result.as_tuple().exponent <= 30:
        raise ValueError('invalid result value')
    return result


def _fmt(value: Decimal | None, unit: str = '') -> str:
    return '—' if value is None else f'{value:,f}{(" " + unit) if unit else ""}'


def _chart_rows(points, plan, measure):
    # Rank categories independently per measure, and never sum nonadditive results.
    category_indices = [i for i, dimension in enumerate(plan.dimensions) if dimension.kind == 'category']
    current = dict(points)
    for idx in category_indices:
        totals = defaultdict(Decimal)
        observed = set()
        for key, value in current.items():
            observed.add(key[idx])
            if value is not None:
                totals[key[idx]] += value
        categories = sorted(observed, key=lambda item: (item not in totals, -totals[item], item))
        if len(categories) <= plan.top:
            continue
        if not measure.additive:
            raise ValueError('category limit requires additive measure')
        keep = set(categories[:plan.top])
        other = '기타' if '기타' not in observed else next(
            f'기타({i})' for i in range(2, len(observed) + 3) if f'기타({i})' not in observed
        )
        combined = {}
        for key, value in current.items():
            projected = key if key[idx] in keep else (*key[:idx], other, *key[idx + 1:])
            if projected not in combined or combined[projected] is None:
                combined[projected] = value
            elif value is not None:
                combined[projected] += value
        current = combined
    if plan.chart == 'bar' and len(plan.dimensions) == 1 and category_indices:
        ordered = sorted(current.items(), key=lambda point: (point[1] is None, -(point[1] or Decimal(0)), point[0]))
    else:
        ordered = sorted(current.items())
    return tuple((*key, value) for key, value in ordered)


def build_slack_presentation(
    plan: PresentationPlan, rows: Sequence[Mapping[str, object]], *, data_as_of: datetime, font_path: str | Path,
    filter_labels: Mapping[str, str] | None = None,
    fixed_filters: tuple[tuple[str, str], ...] = (),
) -> SlackQueryPresentation:
    """Use a verified result at the exact plan grain; duplicate cells fail closed."""
    if len(rows) > 20_000 or not isinstance(data_as_of, datetime) or data_as_of.utcoffset() is None:
        raise ValueError('invalid result size or data timestamp')
    dimensions = tuple(d.label for d in plan.dimensions)
    points = {}
    for row in rows:
        key_parts = tuple(row[d.id] for d in plan.dimensions)
        if any(type(value) is not str or not value or not value.isprintable() or len(value) > 100 for value in key_parts):
            raise ValueError('invalid result dimension')
        if key_parts in points:
            raise ValueError('duplicate result grain')
        points[key_parts] = tuple(_number(row[m.id]) for m in plan.measures)
    captions = []
    charts = []
    with localcontext() as context:
        # 80 integer digits + 30 fractional digits + at most five carry digits.
        context.prec = 120
        for i, measure in enumerate(plan.measures):
            values = [row[i] for row in points.values() if row[i] is not None]
            label, unit = _escape(measure.label), _escape(measure.unit)
            if values and measure.additive:
                captions.append(f'{label} 합계: {_fmt(sum(values, Decimal(0)), unit)}')
            elif values:
                captions.append(f'{label} 범위: {_fmt(min(values))} ~ {_fmt(max(values), unit)}')
            else:
                captions.append(f'{label}: 값 없음')
            chart_rows = _chart_rows(((key, vals[i]) for key, vals in points.items()), plan, measure)
            charts.append(ChartAttachment(measure.label, render_chart_png(
                chart=plan.chart, dimensions=dimensions, measure=measure.label, unit=measure.unit,
                rows=chart_rows, font_path=font_path, title=measure.label,
            )))
    labels = filter_labels or {}
    shown_filters = (*fixed_filters, *((labels.get(name, name), value) for name, value in plan.filters))
    filters = ', '.join(f'{_escape(name)} = {_escape(value)}' for name, value in shown_filters) or '없음'
    period = f'{plan.start} ~ {plan.end}' if plan.start is not None else '전체 게시 범위'
    interpretation = ('지표: ' + ', '.join(_escape(m.label) for m in plan.measures)
                      + f' · 기간: {period} · 기준: ' + ' × '.join(_escape(d) for d in dimensions)
                      + f' · 필터: {filters}')
    summary = (f'결과 {len(points):,}개', ' · '.join(captions[:2]))
    if len(captions) > 2:
        summary += (' · '.join(captions[2:]),)
    headings = tuple(_escape(d) for d in dimensions) + tuple(
        f'{_escape(m.label)} ({_escape(m.unit)})' for m in plan.measures
    )
    table = tuple((*map(_escape, key), *map(_fmt, values)) for key, values in sorted(points.items())[:8])
    visible_time = data_as_of.astimezone(ZoneInfo(plan.timezone)).isoformat(sep=' ', timespec='minutes')
    return SlackQueryPresentation(interpretation, summary, visible_time, headings, table, tuple(charts))

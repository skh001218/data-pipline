"""Draw bounded, preprocessed query results as PNGs using the slack-charts extra."""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
from io import BytesIO
from math import ceil, isfinite
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from PIL import ImageDraw, ImageFont

_MAX_ROWS = 512
_MAX_LABEL = 256
_MAX_AXIS_TEXT = 4096
_MAX_HEAT_AXIS = 64
_DIMENSION_COUNTS = {
    "line": (1,),
    "bar": (1,),
    "stacked_bar": (1, 2),
    "heatmap": (2,),
    "table": range(9),
}
_INK = "#172b42"
_MUTED = "#465970"
_GRID = "#d7e0e8"
_PALE = "#f1f5f9"
_BLUE = "#1766ad"
_SERIES = (
    _BLUE, "#d47821", "#248467", "#9250ac", "#c14157", "#537f27",
    "#4262b6", "#986232", "#248795", "#ad477f", "#58478d", "#737643",
    "#245074", "#c25425", "#356755", "#a03188", "#943737", "#6b943d",
    "#5689ce", "#bb9428", "#427576",
)


def _label(value: object) -> str:
    if value is None:
        return "—"
    if type(value) is str:
        if len(value) > _MAX_LABEL:
            value = value[:_MAX_LABEL - 1] + "…"
        return " ".join(value.split())
    if type(value) in (date, datetime, time):
        return value.isoformat()
    if type(value) is bool:
        return str(value)
    if type(value) in (int, float, Decimal):
        _number(value)
        return format(value, ".16g") if type(value) is Decimal else str(value)
    raise ValueError("unsupported chart label type")


def _number(value: object) -> float | None:
    if value is None:
        return None
    if type(value) not in (int, float, Decimal):
        raise ValueError("chart measures must be numeric or None")
    try:
        number = float(value)
    except (OverflowError, ValueError):
        raise ValueError("chart measures must be finite and within ±1e300") from None
    if not isfinite(number) or abs(number) > 1e300 or (number == 0 and value != 0):
        raise ValueError("chart measures must be finite and within the supported numeric range")
    return number


def _number_text(value: float | None) -> str:
    if value is None:
        return "—"
    return format(0 if value == 0 else value, ".8g")


class _Canvas:
    def __init__(self, draw: ImageDraw.ImageDraw, font: ImageFont.FreeTypeFont):
        self.draw = draw
        self.font = font

    def text(self, xy, value, width, *, fill=_INK, anchor="lm", font=None):
        font = font or self.font
        if font.getlength(value) > width:
            # Fit a prefix in pixels so wide characters also stay inside their cell.
            low, high = 0, len(value)
            while low < high:
                middle = (low + high + 1) // 2
                if font.getlength(value[:middle] + "…") <= width:
                    low = middle
                else:
                    high = middle - 1
            value = value[:low] + "…" if width >= font.getlength("…") else ""
        self.draw.text(xy, value, font=font, fill=fill, anchor=anchor)


def _scale(values):
    low, high = min(0, min(values, default=0)), max(0, max(values, default=0))
    return low, high if high != low else 1


def _table(canvas, rows, headings, width):
    column_width = (width - 48) / len(headings)
    for index, row in enumerate((headings, *rows)):
        top = 78 + 26 * index
        if index % 2 == 0:
            canvas.draw.rectangle((24, top, width - 24, top + 25), fill=_PALE)
        for column, value in enumerate(row):
            right = column == len(headings) - 1
            x = 24 + (column + right) * column_width + (-8 if right else 8)
            canvas.text((x, top + 13), value, column_width - 16, anchor="rm" if right else "lm")


def _bars(canvas, labels, values, width, height):
    left, right, top, bottom = 200, width - 48, 90, height - 55
    low, high = _scale([value for value in values if value is not None])

    def x(value):
        return left + (right - left) * ((value - low) / (high - low))

    for index in range(5):
        tick = low + (high - low) * (index / 4)
        tick_x = x(tick)
        canvas.draw.line((tick_x, top, tick_x, bottom), fill=_GRID)
        canvas.text((tick_x, bottom + 17), _number_text(tick), 92, anchor="mm", fill=_MUTED)
    baseline = x(0)
    for index, (label, value) in enumerate(zip(labels, values)):
        y = top + 13 + 26 * index
        canvas.text((left - 10, y), label, left - 34, anchor="rm")
        if value is None:
            canvas.text((baseline + (-6 if high == 0 else 6), y), "—", 20,
                        anchor="rm" if high == 0 else "lm", fill=_MUTED)
        else:
            end = x(value)
            canvas.draw.rectangle((min(baseline, end), y - 7, max(baseline, end), y + 7), fill=_BLUE)


def _line_or_stack(canvas, labels, columns, legend, width, height, *, line):
    left, right, top, bottom = 116, width - (210 if legend else 36), 92, height - 47
    if line:
        values = [column[0] for column in columns if column[0] is not None]
    else:
        values = [
            sum(value for value in column if value is not None and sign * value > 0)
            for column in columns for sign in (-1, 1)
        ]
    low, high = _scale(values)

    def y(value):
        return bottom - (bottom - top) * ((value - low) / (high - low))

    for index in range(5):
        tick = low + (high - low) * (index / 4)
        tick_y = y(tick)
        canvas.draw.line((left, tick_y, right, tick_y), fill=_GRID)
        canvas.text((left - 9, tick_y), _number_text(tick), left - 30, anchor="rm", fill=_MUTED)
    baseline = y(0)
    canvas.draw.line((left, baseline, right, baseline), fill=_MUTED)
    slot = (right - left) / len(labels)
    label_step = max(1, ceil(88 / slot))
    label_indices = set(range(0, len(labels), label_step))
    if len(labels) > 1 and len(labels) - 1 not in label_indices:
        if len(label_indices) > 1 and (len(labels) - 1 - max(label_indices)) * slot < 64:
            label_indices.remove(max(label_indices))
        label_indices.add(len(labels) - 1)
    previous = None
    for index, (label, values) in enumerate(zip(labels, columns)):
        x = left + (index + 0.5) * slot
        if index in label_indices:
            canvas.text((x, bottom + 19), label, min(86, slot * label_step - 4), anchor="mm")
        if line:
            value = values[0]
            if value is None:
                previous = None
                continue
            point_y = y(value)
            if previous is not None:
                canvas.draw.line((*previous, x, point_y), fill=_BLUE, width=3)
            radius = 3 if slot >= 8 else 1
            canvas.draw.ellipse((x - radius, point_y - radius, x + radius, point_y + radius), fill=_BLUE)
            previous = (x, point_y)
        else:
            positive = negative = 0
            half = min(30, slot * 0.37)
            for series, value in enumerate(values):
                if value is None or value == 0:
                    continue
                start = positive if value >= 0 else negative
                end = start + value
                if value >= 0:
                    positive = end
                else:
                    negative = end
                canvas.draw.rectangle((x - half, min(y(start), y(end)), x + half, max(y(start), y(end))),
                                      fill=_SERIES[series])
    for index, name in enumerate(legend):
        legend_y = top + 24 * index
        canvas.draw.rectangle((right + 20, legend_y - 6, right + 32, legend_y + 6), fill=_SERIES[index])
        canvas.text((right + 40, legend_y), name, 148)


def _heat_color(value, low, high):
    if value is None:
        return (226, 232, 239)
    fraction = (value - low) / (high - low) if high > low else 0.5
    return tuple(round(start + (end - start) * fraction)
                 for start, end in zip((218, 238, 255), (14, 67, 122)))


def _heatmap(canvas, x_labels, y_labels, cells, width):
    left, top = 186, 106
    cell_width = min(132, (width - left - 150) / len(x_labels))
    cell_height = 27
    finite = [value for value in cells.values() if value is not None]
    low, high = (min(finite), max(finite)) if finite else (0, 0)
    label_step = max(1, ceil(70 / cell_width))
    for column, x_label in enumerate(x_labels):
        x = left + column * cell_width
        if column % label_step == 0:
            canvas.text((x + cell_width / 2, top - 14), _label(x_label),
                        min(122, cell_width * label_step - 4), anchor="mm")
        for row, y_label in enumerate(y_labels):
            y = top + row * cell_height
            if column == 0:
                canvas.text((left - 10, y + cell_height / 2), _label(y_label), left - 34, anchor="rm")
            value = cells.get((x_label, y_label))
            color = _heat_color(value, low, high)
            canvas.draw.rectangle((x, y, x + cell_width - 1, y + cell_height - 1), fill=color)
            if cell_width >= 54:
                canvas.text((x + cell_width / 2, y + cell_height / 2), _number_text(value),
                            cell_width - 6, anchor="mm", fill="white" if color[0] < 106 else _INK)
    key_x = left + len(x_labels) * cell_width + 20
    if finite:
        for index in range(60):
            value = high - (high - low) * (index / 59)
            canvas.draw.line((key_x, top + index, key_x + 13, top + index), fill=_heat_color(value, low, high))
        canvas.text((key_x + 20, top + 4), _number_text(high), 86)
        if low != high:
            canvas.text((key_x + 20, top + 55), _number_text(low), 86)
    if len(finite) < len(x_labels) * len(y_labels):
        canvas.draw.rectangle((key_x, top + 72, key_x + 13, top + 85), fill=_heat_color(None, low, high))
        canvas.text((key_x + 20, top + 79), "Missing", 86, fill=_MUTED)


def render_chart_png(
    *,
    chart: str,
    dimensions: tuple[str, ...],
    measure: str,
    unit: str,
    rows: tuple[tuple, ...],
    font_path: str | Path,
    title: str = "",
) -> bytes:
    """Render rows in supplied order with the final cell as the numeric measure.

    For stacked bars the second dimension identifies the series (optional).
    For heatmaps it identifies the vertical axis. Both require unique
    coordinate pairs. Tables allow up to eight dimensions. The renderer
    accepts up to 512 rows for single-axis charts and tables, 512 categories
    by 21 series for stacked bars, and 64 values per heatmap axis. Dimension
    values can contain up to 4096 characters. Labels are shortened to fit,
    and oversize data raises ValueError.
    """
    if type(chart) is not str or chart not in _DIMENSION_COUNTS:
        raise ValueError("unsupported chart type")
    if type(dimensions) is not tuple or len(dimensions) not in _DIMENSION_COUNTS[chart]:
        raise ValueError("invalid number of chart dimensions")
    if any(type(label) is not str for label in (*dimensions, measure, unit, title)):
        raise ValueError("chart captions must be strings")
    max_rows = _MAX_ROWS
    if chart == "heatmap":
        max_rows = _MAX_HEAT_AXIS ** 2
    elif chart == "stacked_bar" and len(dimensions) == 2:
        max_rows *= len(_SERIES)
    if type(rows) is not tuple or len(rows) > max_rows:
        raise ValueError(f"chart rows must be a tuple with at most {max_rows} rows")

    labels, values, coordinates = [], [], []
    for row in rows:
        if type(row) is not tuple or len(row) != len(dimensions) + 1:
            raise ValueError("chart row width must equal the number of dimensions plus one measure")
        axis = row[:-1]
        if any(type(value) is str and len(value) > _MAX_AXIS_TEXT for value in axis):
            raise ValueError("chart dimension value is too long")
        labels.append(tuple(_label(value) for value in axis))
        values.append(_number(row[-1]))
        coordinates.append(axis)

    x_labels, y_labels, cells = [], [], {}
    if rows and len(dimensions) == 2 and chart in ("stacked_bar", "heatmap"):
        cells = dict(zip(coordinates, values))
        if len(cells) != len(rows):
            raise ValueError("chart coordinates must be unique")
        x_labels = list(dict.fromkeys(x for x, _ in coordinates))
        y_labels = list(dict.fromkeys(y for _, y in coordinates))
        if chart == "stacked_bar":
            if len(x_labels) > _MAX_ROWS:
                raise ValueError(f"stacked_bar accepts at most {_MAX_ROWS} categories")
            if len(y_labels) > len(_SERIES):
                raise ValueError(f"stacked_bar accepts at most {len(_SERIES)} series")
        if chart == "heatmap" and max(len(x_labels), len(y_labels)) > _MAX_HEAT_AXIS:
            raise ValueError(f"heatmap accepts at most {_MAX_HEAT_AXIS} values per axis")

    from PIL import Image, ImageDraw, ImageFont

    path = Path(font_path)
    if not path.is_file():
        raise FileNotFoundError("chart font file does not exist")
    font = ImageFont.truetype(str(path), 15)
    heading_font = ImageFont.truetype(str(path), 24)
    width, height = 960, 432
    if not rows:
        height = 160
    elif chart == "bar":
        height = 145 + 26 * len(rows)
    elif chart == "table":
        width = max(width, 150 * (len(dimensions) + 1))
        height = 116 + 26 * len(rows)
    elif chart == "heatmap":
        height = max(222, 132 + 27 * len(y_labels))
    elif chart == "stacked_bar":
        height = max(height, 116 + 24 * len(y_labels))

    image = Image.new("RGB", (width, height), "white")
    canvas = _Canvas(ImageDraw.Draw(image), font)
    measure_label = _label(measure)
    if unit:
        measure_label = f"{measure_label} ({_label(unit)})"
    if title:
        canvas.text((24, 30), _label(title), width - 48, font=heading_font)
    captions = " / ".join((*map(_label, dimensions), measure_label))
    canvas.text((24, 60 if title else 34), captions, width - 48, fill=_MUTED)

    if not rows:
        canvas.text((24, 106), "No data", width - 48, fill=_MUTED)
    elif chart == "table":
        _table(canvas, [(*label, _label(row[-1])) for label, row in zip(labels, rows)],
               (*map(_label, dimensions), measure_label), width)
    elif chart == "bar":
        _bars(canvas, [row[0] for row in labels], values, width, height)
    elif chart == "heatmap":
        _heatmap(canvas, x_labels, y_labels, cells, width)
    elif y_labels:
        _line_or_stack(canvas, list(map(_label, x_labels)),
                       [[cells.get((x, y)) for y in y_labels] for x in x_labels],
                       list(map(_label, y_labels)), width, height, line=False)
    else:
        _line_or_stack(canvas, [row[0] for row in labels], [(value,) for value in values],
                       [], width, height, line=chart == "line")
    if rows and chart in ("line", "stacked_bar") and all(value is None for value in values):
        canvas.text((width / 2, 220), "No numeric data", 200, anchor="mm", fill=_MUTED)

    with BytesIO() as output:
        image.save(output, format="PNG")
        return output.getvalue()

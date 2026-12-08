from datetime import date
from decimal import Decimal
from io import BytesIO
import os
from pathlib import Path

import pytest

from nl_mart.query_chart_png import render_chart_png

pytest.importorskip("PIL")

from PIL import Image, ImageChops, ImageFont


CASES = (
    ("line", ("Date",), ((date(2026, 1, 1), 3), (date(2026, 1, 2), -2))),
    ("bar", ("Product",), (("Zebra", 4), ("Apple", 9), ("Pear", -2))),
    ("stacked_bar", ("Date", "Country"), (("Jan", "KR", 2), ("Jan", "GB", 5), ("Feb", "KR", -3))),
    ("heatmap", ("Week", "Country"), (("01", "KR", -4), ("01", "GB", 7), ("02", "GB", 3))),
    ("table", ("Date", "Country"), (("Jan", "KR", Decimal("2.125")), ("Feb", "GB", 3))),
)
BLUE = (23, 102, 173)


@pytest.fixture(scope="module")
def korean_font():
    configured = os.environ.get("QUERY_CHART_FONT_PATH")
    if not configured:
        pytest.skip("set QUERY_CHART_FONT_PATH to a local Noto Sans CJK Korean font")
    path = Path(configured)
    assert path.is_file(), f"QUERY_CHART_FONT_PATH is not a file: {path}"
    return path


@pytest.fixture(scope="module")
def font_path():
    configured = os.environ.get("QUERY_CHART_FONT_PATH")
    if configured:
        return Path(configured)
    try:
        return Path(ImageFont.truetype("DejaVuSans.ttf", 15).path)
    except OSError:
        pytest.skip("set QUERY_CHART_FONT_PATH to a local TrueType or OpenType font")


def _render(chart, dimensions, rows, font_path, **captions):
    options = {"measure": "Revenue", "unit": "GBP", "title": "Query result"}
    options.update(captions)
    return render_chart_png(chart=chart, dimensions=dimensions, rows=rows, font_path=font_path, **options)


def _decode(png):
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(BytesIO(png)) as image:
        assert image.format == "PNG"
        image.load()
        assert image.mode == "RGB"
        return image.copy()


@pytest.mark.parametrize(("chart", "dimensions", "rows"), CASES)
def test_renders_data_empty_and_null_results(chart, dimensions, rows, font_path):
    populated = _decode(_render(chart, dimensions, rows, font_path))
    empty = _decode(_render(chart, dimensions, (), font_path))
    null_rows = tuple((*row[:-1], None) for row in rows)
    all_null = _decode(_render(chart, dimensions, null_rows, font_path))
    mixed = _decode(_render(chart, dimensions, (rows[0], *null_rows[1:]), font_path))
    assert populated.width == empty.width
    assert populated.height > empty.height
    assert populated.size == all_null.size == mixed.size
    assert ImageChops.difference(populated, all_null).getbbox()
    assert ImageChops.difference(mixed, all_null).getbbox()


def test_line_connects_adjacent_values_and_leaves_a_null_gap(font_path):
    rows = (("Jan", 4), ("Feb", None), ("Mar", 4))
    gap = _decode(_render("line", ("Month",), rows, font_path))
    filled = _decode(_render("line", ("Month",), (rows[0], ("Feb", 4), rows[2]), font_path))
    assert gap.getpixel((520, 92)) != BLUE
    assert filled.getpixel((520, 92)) == BLUE
    assert gap.getpixel((250, 92)) == BLUE


def test_horizontal_bars_keep_supplied_rank_order(font_path):
    image = _decode(_render("bar", CASES[1][1], CASES[1][2], font_path))
    assert image.getpixel((500, 103)) == BLUE
    assert image.getpixel((750, 103)) != BLUE
    assert image.getpixel((750, 129)) == BLUE
    assert image.getpixel((230, 155)) == BLUE


def test_stacks_positive_and_negative_values_and_fits_21_series(font_path):
    rows = tuple(("Jan", f"Series {index}", 1 if index < 20 else -1) for index in range(21))
    image = _decode(_render("stacked_bar", ("Month", "Series"), rows, font_path))
    stack_colors = {image.getpixel((433, y)) for y in range(92, image.height - 46)}
    legend_colors = {image.getpixel((776, 92 + 24 * index)) for index in range(21)}
    assert len(legend_colors) == 21
    assert legend_colors <= stack_colors
    assert image.getpixel((433, image.height - 50)) == image.getpixel((776, 572))


def test_stacked_bar_supports_a_single_dimension(font_path):
    png = _decode(_render("stacked_bar", ("Month",), (("Jan", 1), ("Feb", 2)), font_path))
    assert png.getpixel((720, 130)) == BLUE


def test_stacked_bar_supports_a_month_at_the_full_series_limit(font_path):
    rows = tuple((day, f"Series {i}", i - 10) for day in range(1, 32) for i in range(21))
    original = _render("stacked_bar", ("Day", "Series"), rows, font_path)
    updated = _render("stacked_bar", ("Day", "Series"), (*rows[:-1], (31, "Series 20", 30)), font_path)
    assert original != updated


def test_heatmap_has_distinct_colors_for_extrema_and_missing_cells(font_path):
    image = _decode(_render("heatmap", CASES[3][1], CASES[3][2], font_path))
    assert image.getpixel((190, 110)) == (218, 238, 255)
    assert image.getpixel((190, 137)) == (14, 67, 122)
    assert image.getpixel((322, 110)) == (226, 232, 239)


def test_table_includes_rows_beyond_the_generic_top_limit(font_path):
    rows = tuple((f"Product {index}", index) for index in range(30))
    original = _decode(_render("table", ("Product",), rows, font_path))
    updated = _decode(_render("table", ("Product",), (*rows[:-1], ("Last product", 29)), font_path))
    diff = ImageChops.difference(original, updated).getbbox()
    assert diff and diff[1] > 78 + 29 * 26


def test_korean_glyphs_and_axis_unit_captions(korean_font):
    rows = (("대한민국", 3), ("영국", 4))
    options = {"title": "일별 매출", "measure": "매출", "unit": "원"}
    chart = _decode(_render("bar", ("국가",), rows, korean_font, **options))
    new_title = _decode(_render("bar", ("국가",), rows, korean_font, **{**options, "title": "주별 주문"}))
    new_axis = _decode(_render("bar", ("지역",), rows, korean_font, **options))
    new_unit = _decode(_render("bar", ("국가",), rows, korean_font, **{**options, "unit": "건"}))
    title_region = (0, 0, 960, 49)
    caption_region = (0, 49, 960, 79)
    assert ImageChops.difference(chart.crop(title_region), new_title.crop(title_region)).getbbox()
    assert ImageChops.difference(chart.crop(caption_region), new_axis.crop(caption_region)).getbbox()
    assert ImageChops.difference(chart.crop(caption_region), new_unit.crop(caption_region)).getbbox()


@pytest.mark.parametrize(
    ("chart", "dimensions", "rows", "message"),
    (
        ("pie", ("x",), (), "unsupported chart type"),
        ("line", ("x", "y"), (), "invalid number"),
        ("bar", ("x",), (("a",),), "row width"),
        ("bar", ("x",), (("a", True),), "numeric"),
        ("bar", ("x",), (("a", "3"),), "numeric"),
        ("line", ("x",), (("a", float("inf")),), "finite"),
        ("line", ("x",), (("a", Decimal("NaN")),), "finite"),
        ("line", ("x",), (("a", 10**400),), "finite"),
        ("table", ("x",), (("a", 1),) * 513, "at most 512"),
        ("table", ("x",), (("한" * 4097, 1),), "too long"),
        ("heatmap", ("x", "y"), (("a", "b", 1), ("a", "b", 2)), "unique"),
        ("heatmap", ("x", "y"), tuple((i, "a", 1) for i in range(65)), "at most 64"),
        ("stacked_bar", ("x", "y"), tuple(("a", i, 1) for i in range(22)), "at most 21"),
    ),
)
def test_invalid_or_oversized_data_rejected_before_loading_font(chart, dimensions, rows, message, tmp_path):
    with pytest.raises(ValueError, match=message):
        _render(chart, dimensions, rows, tmp_path / "absent.otf")


def test_missing_injected_font_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="chart font"):
        _render("table", (), (), tmp_path / "absent.otf")

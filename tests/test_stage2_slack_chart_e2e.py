"""Offline Slack chart acceptance with the shared disposable PostgreSQL fixture.

Game uses the original handoff at STAGE2_GAME_SOURCE_SQL. Retail uses synthetic
invoice lines modeled on Online Retail II and the approved rules in
docs/plan.md (D-26). STAGE2_CHART_FONT selects a local Noto font.
STAGE2_CHART_OUTPUT_DIR optionally retains the rendered PNGs.
"""

from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal
from io import BytesIO
import json
import os
from pathlib import Path
from unittest.mock import Mock

import pytest
from psycopg import sql
from psycopg.rows import dict_row

from nl_mart import query_presentation, registered_chart_query
from nl_mart.data_pipline_query import (
    Dimension, Measure, RegisteredQueryCapability, build_presentation_plan,
)
from nl_mart.query_presentation import build_slack_presentation
from nl_mart.registered_chart_query import ChartQueryCard, PublishedQueryCapability, RegisteredChartQuery
from nl_mart.stage2_query import QueryStatus, ReleaseIdentity, SlackQueryContext
from test_stage2_gold_store import postgres  # noqa: F401 - shared Unix-socket fixture


DATA_AS_OF = datetime(2026, 11, 11, 1, 2, tzinfo=UTC)
DAY = Dimension("day", "일자", "time")
MODE = Dimension("game_mode", "게임 모드", "category")
COUNTRY = Dimension("country", "국가", "category")
PRODUCT = Dimension("product", "상품", "category")
PAYMENT = Measure("paid_amount", "완료 결제액", "원", True)
PLAYS = Measure("plays", "플레이 수", "건", True)
NET = Measure("net_amount", "순매출", "GBP", True)
SALE_LINES = Measure("sale_line_count", "판매 행 수", "건", True)
ORDERS = Measure("order_count", "주문 수", "건", False)

GAME_PAYMENT = RegisteredQueryCapability(
    "game.completed_payments", "게임 결제", (DAY,), (PAYMENT,), "Asia/Seoul",
)
GAME_PLAY = RegisteredQueryCapability(
    "game.play_activity", "게임 플레이", (DAY, MODE), (PLAYS,), "Asia/Seoul",
    {"game_mode": ("RAID", "RANKED", "STORY")},
)
RETAIL_RELEASE = ReleaseIdentity(427, "fixture-private-release-ref", "a" * 64)
RETAIL_PUBLISHED = PublishedQueryCapability.from_catalog(
    metric="retail.sample_sales", label="소매 판매", timezone="Europe/London",
    structure={
        "status": "ok",
        "columns": [
            {"name": "day", "role": "time", "masked": False},
            {"name": "country", "role": "dimension", "masked": False},
            {"name": "product", "role": "dimension", "masked": False},
            {"name": "net_amount", "role": "measure", "masked": False},
            {"name": "sale_line_count", "role": "measure", "masked": False},
            {"name": "order_count", "role": "measure", "masked": False},
            {"name": "invoice", "role": "dimension", "masked": True},
        ],
    },
    dimensions=(DAY, COUNTRY, PRODUCT), measures=(NET, SALE_LINES, ORDERS),
    release=RETAIL_RELEASE, data_as_of=DATA_AS_OF,
    allowed_filters={"country": ("United Kingdom", "France", "Germany"), "product": ("MUG", "TEA", "TIN")},
)
RETAIL = RETAIL_PUBLISHED.capability
GAME_PERIOD = ("2026-11-01", "2026-11-10")
RETAIL_PERIOD = ("2011-06-01", "2011-06-03")


def _assert_unix_socket(admin):
    assert admin.execute(
        "SELECT inet_server_addr(), current_setting('listen_addresses')"
    ).fetchone() == (None, "")


@pytest.fixture(scope="module")
def chart_font():
    path = os.environ.get("STAGE2_CHART_FONT")
    if not path:
        pytest.skip("set STAGE2_CHART_FONT to a local Noto font with Korean glyphs")
    image_font = pytest.importorskip("PIL.ImageFont")
    font = image_font.truetype(path, 24)
    assert "Noto" in font.getname()[0]
    assert bytes(font.getmask("한")) != bytes(font.getmask("\U0010ffff"))
    return Path(path)


@pytest.fixture(scope="module")
def game_chart_db(request, chart_font):
    source_sql = os.environ.get("STAGE2_GAME_SOURCE_SQL")
    if not source_sql:
        pytest.skip("set STAGE2_GAME_SOURCE_SQL to the original game handoff SQL")
    admin, _ = request.getfixturevalue("postgres")
    _assert_unix_socket(admin)
    admin.execute(Path(source_sql).read_bytes(), prepare=False)
    admin.execute("SET TIME ZONE 'UTC'")
    admin.execute("""
        CREATE TEMP VIEW bound_game_payment AS
        SELECT timezone('Asia/Seoul', purchased_at)::date AS day, paid_amount
        FROM game_demo.purchases WHERE payment_status IN ('COMPLETED');

        CREATE TEMP VIEW bound_game_play AS
        SELECT timezone('Asia/Seoul', started_at)::date AS day, game_mode
        FROM game_demo.play_sessions;
    """)
    return admin


@pytest.fixture(scope="module")
def retail_chart_db(chart_font, postgres):
    admin, _ = postgres
    _assert_unix_socket(admin)
    admin.execute("""
        CREATE TEMP TABLE retail_invoice_lines (
            invoice text, occurred_at timestamptz, country text, product text,
            quantity integer, unit_price numeric(8, 2)
        );
        INSERT INTO retail_invoice_lines VALUES
            ('outside-prev', '2011-05-31 22:59+00', 'France', 'MUG', 1, 1000.00),
            ('100', '2011-05-31 23:00+00', 'United Kingdom', 'MUG', 2, 4.25),
            ('100', '2011-05-31 23:00+00', 'United Kingdom', 'TEA', 1, 3.00),
            ('101', '2011-06-01 09:00+00', 'France', 'TEA', 3, 3.00),
            ('C102', '2011-06-01 23:30+00', 'United Kingdom', 'MUG', -1, 4.25),
            ('103', '2011-06-02 11:00+00', 'France', 'MUG', 1, 4.25),
            ('104', '2011-06-02 12:00+00', 'Germany', 'TIN', 1, 2.50),
            ('105', '2011-06-03 18:00+00', 'United Kingdom', 'TEA', 4, 3.00),
            ('C106', '2011-06-03 22:59+00', 'France', 'TEA', -1, 3.00),
            ('outside-next', '2011-06-03 23:00+00', 'United Kingdom', 'TEA', 1, 1000.00);

        CREATE TEMP VIEW bound_retail_sales AS
        SELECT timezone('Europe/London', occurred_at)::date AS day, country, product,
               quantity * unit_price AS signed_amount,
               CASE WHEN left(invoice, 1) <> 'C' THEN invoice END AS sale_invoice
        FROM retail_invoice_lines;
    """)
    return admin


# These are fixture-owned query bindings. Ground truth below queries the raw sources directly.
BINDINGS = {
    GAME_PAYMENT.metric: ("bound_game_payment", {"paid_amount": "sum(paid_amount)"}),
    GAME_PLAY.metric: ("bound_game_play", {"plays": "count(*)"}),
    RETAIL.metric: ("bound_retail_sales", {
        "net_amount": "sum(signed_amount)",
        "sale_line_count": "count(sale_invoice)",
        "order_count": "count(DISTINCT sale_invoice)",
    }),
}


def _bound_rows(admin, plan):
    relation, aggregates = BINDINGS[plan.metric]
    dimensions = sql.SQL(", ").join(sql.Identifier(dimension.id) for dimension in plan.dimensions)
    measures = sql.SQL(", ").join(
        sql.SQL("{} AS {}").format(sql.SQL(aggregates[measure.id]), sql.Identifier(measure.id))
        for measure in plan.measures
    )
    predicates = [sql.SQL("day BETWEEN %s AND %s")]
    values = [plan.start, plan.end]
    for column, value in plan.filters:
        predicates.append(sql.SQL("{} = %s").format(sql.Identifier(column)))
        values.append(value)
    statement = sql.SQL("SELECT {}, {} FROM {} WHERE {} GROUP BY {} ORDER BY {}").format(
        dimensions, measures, sql.Identifier("pg_temp", relation), sql.SQL(" AND ").join(predicates),
        dimensions, dimensions,
    )
    with admin.cursor(row_factory=dict_row) as cursor:
        rows = cursor.execute(statement, values).fetchall()
    for row in rows:
        if "day" in row:
            row["day"] = row["day"].isoformat()
    return rows


def _verify_png(payload):
    from PIL import Image

    # verify() checks PNG integrity without decoding. Reopen to validate actual pixels.
    assert payload.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(BytesIO(payload)) as image:
        assert image.format == "PNG"
        image.verify()
    with Image.open(BytesIO(payload)) as image:
        image.load()
        assert image.mode == "RGB"
        assert image.width >= 900 and image.height >= 140
        plot = image.crop((0, 80, image.width, image.height))
        assert len(plot.getcolors(maxcolors=plot.width * plot.height)) > 8


def _accept_chart(
    admin, capability, period, dimensions, measures, chart, oracle, artifact,
    chart_font, monkeypatch, *, text="", filters=None,
):
    request = {
        "metric": capability.metric, "start": period[0], "end": period[1],
        "dimensions": dimensions, "measures": measures,
    }
    if filters:
        request["filters"] = filters
    user_text = text or "조회 결과를 보여줘"
    plan = build_presentation_plan({**request, "text": user_text}, capability)
    assert plan.chart == chart
    assert tuple(dimension.id for dimension in plan.dimensions) == dimensions
    assert tuple(measure.id for measure in plan.measures) == measures

    published = RETAIL_PUBLISHED if capability == RETAIL else PublishedQueryCapability(
        capability, ReleaseIdentity(1, "fixture-game-release", "b" * 64), DATA_AS_OF,
    )
    context = SlackQueryContext("fixture-user", "fixture-channel", "fixture-thread")
    read_rows = Mock(side_effect=lambda release, approved: _bound_rows(admin, approved))
    send = Mock()
    render = Mock(wraps=query_presentation.render_chart_png)
    build = Mock(wraps=build_slack_presentation)
    monkeypatch.setattr(query_presentation, "render_chart_png", render)
    monkeypatch.setattr(registered_chart_query, "build_slack_presentation", build)
    query = RegisteredChartQuery(
        lookup=lambda metric: published if metric == capability.metric else None,
        read_committed=lambda metric: published.release if metric == capability.metric else None,
        can_read=lambda actor, approved: actor == context and approved == plan,
        read_rows=read_rows, send=send, font_path=chart_font,
    )
    card = query.prepare(context, request, user_text=user_text)
    assert isinstance(card, ChartQueryCard) and card.chart == chart
    assert card.period == period
    assert card.metrics == tuple(measure.label for measure in plan.measures)
    assert card.dimensions == tuple(dimension.label for dimension in plan.dimensions)
    assert card.filters == tuple((dict(plan.filter_labels)[name], value) for name, value in plan.filters)
    read_rows.assert_not_called()
    build.assert_not_called()
    send.assert_not_called()

    assert query.click(context, card.token) == QueryStatus.SENT
    read_rows.assert_called_once_with(published.release, plan)
    (built_plan, rows) = build.call_args.args
    assert built_plan == plan
    build.assert_called_once_with(
        plan, rows, data_as_of=DATA_AS_OF, font_path=chart_font,
        filter_labels={dimension.id: dimension.label for dimension in capability.dimensions},
    )
    assert [tuple(row[key] for key in (*dimensions, *measures)) for row in rows] == oracle
    (recipient, presentation) = send.call_args.args
    send.assert_called_once_with(context, presentation)
    assert recipient == context
    assert presentation.headings == (
        *(dimension.label for dimension in plan.dimensions),
        *(f"{measure.label} ({measure.unit})" for measure in plan.measures),
    )
    assert presentation.data_as_of == (
        "2026-11-11 10:02+09:00" if capability.timezone == "Asia/Seoul" else "2026-11-11 01:02+00:00"
    )
    assert presentation.summary[0] == f"결과 {len(oracle)}개"
    assert presentation.table == tuple(
        (*row[:len(dimensions)], *(f"{Decimal(value):,f}" for value in row[len(dimensions):]))
        for row in oracle[:8]
    )

    output = os.environ.get("STAGE2_CHART_OUTPUT_DIR")
    for index, (attachment, call, measure) in enumerate(zip(
        presentation.charts, render.call_args_list, plan.measures, strict=True,
    )):
        expected_points = [(*row[:len(dimensions)], Decimal(row[len(dimensions) + index])) for row in oracle]
        if chart == "bar":
            expected_points.sort(key=lambda point: (-point[-1], point[0]))
        assert attachment.title == measure.label
        assert call.kwargs == {
            "chart": chart, "dimensions": tuple(dimension.label for dimension in plan.dimensions),
            "measure": measure.label, "unit": measure.unit, "rows": tuple(expected_points),
            "font_path": chart_font, "title": measure.label,
        }
        _verify_png(attachment.png)
        if output:
            directory = Path(output)
            directory.mkdir(parents=True, exist_ok=True)
            png = directory / f"{artifact}-{measure.id}.png"
            assert png.name.isascii()
            png.write_bytes(attachment.png)
            saved = png.read_bytes()
            assert saved == attachment.png
            _verify_png(saved)
    return presentation


def test_game_completed_payment_line(game_chart_db, chart_font, monkeypatch):
    oracle = game_chart_db.execute("""
        SELECT to_char(purchased_at AT TIME ZONE 'Asia/Seoul', 'YYYY-MM-DD'), SUM(paid_amount)
        FROM game_demo.purchases
        WHERE payment_status = 'COMPLETED'
          AND purchased_at >= TIMESTAMPTZ '2026-11-01 00:00+09'
          AND purchased_at < TIMESTAMPTZ '2026-11-11 00:00+09'
        GROUP BY 1 ORDER BY 1
    """).fetchall()
    assert oracle == [
        ("2026-11-01", 6600), ("2026-11-02", 11000), ("2026-11-03", 2200),
        ("2026-11-08", 5500), ("2026-11-09", 11000), ("2026-11-10", 11000),
    ]
    assert sum(total for _, total in oracle) == 47300
    presentation = _accept_chart(
        game_chart_db, GAME_PAYMENT, GAME_PERIOD, ("day",), ("paid_amount",),
        "line", oracle, "game-line", chart_font, monkeypatch,
    )
    assert presentation.summary == ("결과 6개", "완료 결제액 합계: 47,300.00 원")


def test_game_mode_bar(game_chart_db, chart_font, monkeypatch):
    oracle = game_chart_db.execute("""
        SELECT game_mode, count(session_id)
        FROM game_demo.play_sessions
        WHERE started_at >= TIMESTAMPTZ '2026-11-01 00:00+09'
          AND started_at < TIMESTAMPTZ '2026-11-11 00:00+09'
        GROUP BY game_mode ORDER BY game_mode
    """).fetchall()
    assert oracle == [("RAID", 3), ("RANKED", 3), ("STORY", 12)]
    _accept_chart(
        game_chart_db, GAME_PLAY, GAME_PERIOD, ("game_mode",), ("plays",),
        "bar", oracle, "game-mode-bar", chart_font, monkeypatch,
    )


@pytest.mark.parametrize("chart, text", [("stacked_bar", ""), ("heatmap", "히트맵으로 보여줘")])
def test_game_day_by_mode(game_chart_db, chart_font, monkeypatch, chart, text):
    oracle = game_chart_db.execute("""
        SELECT to_char(started_at AT TIME ZONE 'Asia/Seoul', 'YYYY-MM-DD'), game_mode, count(session_id)
        FROM game_demo.play_sessions
        WHERE started_at >= TIMESTAMPTZ '2026-11-01 00:00+09'
          AND started_at < TIMESTAMPTZ '2026-11-11 00:00+09'
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchall()
    assert oracle == [
        ("2026-11-01", "STORY", 3), ("2026-11-02", "STORY", 4), ("2026-11-03", "STORY", 3),
        ("2026-11-08", "RANKED", 2), ("2026-11-09", "RAID", 1), ("2026-11-09", "STORY", 1),
        ("2026-11-10", "RAID", 2), ("2026-11-10", "RANKED", 1), ("2026-11-10", "STORY", 1),
    ]
    presentation = _accept_chart(
        game_chart_db, GAME_PLAY, GAME_PERIOD, ("day", "game_mode"), ("plays",),
        chart, oracle, f"game-day-mode-{chart}", chart_font, monkeypatch, text=text,
    )
    assert presentation.summary == ("결과 9개", "플레이 수 합계: 18 건")


@pytest.mark.parametrize("axis, totals", [
    ("country", (("France", "10.25"), ("Germany", "2.50"), ("United Kingdom", "19.25"))),
    ("product", (("MUG", "8.50"), ("TEA", "21.00"), ("TIN", "2.50"))),
])
def test_retail_ranked_bar(retail_chart_db, chart_font, monkeypatch, axis, totals):
    oracle = retail_chart_db.execute(sql.SQL("""
        SELECT {}, SUM(unit_price * quantity)
        FROM retail_invoice_lines
        WHERE occurred_at >= TIMESTAMPTZ '2011-06-01 00:00+01'
          AND occurred_at < TIMESTAMPTZ '2011-06-04 00:00+01'
        GROUP BY 1 ORDER BY 1
    """).format(sql.Identifier(axis))).fetchall()
    assert oracle == [(category, Decimal(total)) for category, total in totals]
    _accept_chart(
        retail_chart_db, RETAIL, RETAIL_PERIOD, (axis,), ("net_amount",),
        "bar", oracle, f"retail-{axis}-bar", chart_font, monkeypatch,
    )


def test_retail_day_by_country_heatmap(retail_chart_db, chart_font, monkeypatch):
    oracle = retail_chart_db.execute("""
        SELECT to_char(occurred_at AT TIME ZONE 'Europe/London', 'YYYY-MM-DD'),
               country, SUM(unit_price * quantity)
        FROM retail_invoice_lines
        WHERE occurred_at >= TIMESTAMPTZ '2011-06-01 00:00+01'
          AND occurred_at < TIMESTAMPTZ '2011-06-04 00:00+01'
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchall()
    assert oracle == [
        ("2011-06-01", "France", Decimal("9.00")),
        ("2011-06-01", "United Kingdom", Decimal("11.50")),
        ("2011-06-02", "France", Decimal("4.25")),
        ("2011-06-02", "Germany", Decimal("2.50")),
        ("2011-06-02", "United Kingdom", Decimal("-4.25")),
        ("2011-06-03", "France", Decimal("-3.00")),
        ("2011-06-03", "United Kingdom", Decimal("12.00")),
    ]
    shown = _accept_chart(
        retail_chart_db, RETAIL, RETAIL_PERIOD, ("day", "country"), ("net_amount",),
        "heatmap", oracle, "retail-day-country-heatmap", chart_font, monkeypatch,
        text="날짜와 국가별 순매출을 히트맵으로 보여줘",
    )
    assert shown.summary == ("결과 7개", "순매출 합계: 32.00 GBP")


def test_retail_country_by_product_heatmap(retail_chart_db, chart_font, monkeypatch):
    oracle = retail_chart_db.execute("""
        SELECT country, product, SUM(unit_price * quantity)
        FROM retail_invoice_lines
        WHERE occurred_at >= TIMESTAMPTZ '2011-06-01 00:00+01'
          AND occurred_at < TIMESTAMPTZ '2011-06-04 00:00+01'
        GROUP BY country, product ORDER BY country, product
    """).fetchall()
    assert oracle == [
        ("France", "MUG", Decimal("4.25")), ("France", "TEA", Decimal("6.00")),
        ("Germany", "TIN", Decimal("2.50")), ("United Kingdom", "MUG", Decimal("4.25")),
        ("United Kingdom", "TEA", Decimal("15.00")),
    ]
    _accept_chart(
        retail_chart_db, RETAIL, RETAIL_PERIOD, ("country", "product"), ("net_amount",),
        "heatmap", oracle, "retail-country-product-heatmap", chart_font, monkeypatch,
    )


@pytest.mark.parametrize("chart, text", [("table", "표로"), ("line", "영국 날짜별 순매출과 주문을 보여줘")])
def test_retail_filtered_daily_mixed_units(retail_chart_db, chart_font, monkeypatch, chart, text):
    oracle = retail_chart_db.execute("""
        SELECT to_char(occurred_at AT TIME ZONE 'Europe/London', 'YYYY-MM-DD'),
               sum(unit_price * quantity), count(*) FILTER (WHERE invoice NOT LIKE 'C%%'),
               count(DISTINCT invoice) FILTER (WHERE invoice NOT LIKE 'C%%')
        FROM retail_invoice_lines
        WHERE country = %s
          AND occurred_at >= TIMESTAMPTZ '2011-06-01 00:00+01'
          AND occurred_at < TIMESTAMPTZ '2011-06-04 00:00+01'
        GROUP BY 1 ORDER BY 1
    """, ("United Kingdom",)).fetchall()
    assert oracle == [
        ("2011-06-01", Decimal("11.50"), 2, 1),
        ("2011-06-02", Decimal("-4.25"), 0, 0),
        ("2011-06-03", Decimal("12.00"), 1, 1),
    ]
    shown = _accept_chart(
        retail_chart_db, RETAIL, RETAIL_PERIOD, ("day",), ("net_amount", "sale_line_count", "order_count"),
        chart, oracle, f"retail-filtered-{chart}", chart_font, monkeypatch,
        text=text, filters={"country": "United Kingdom"},
    )
    assert shown.interpretation == (
        "지표: 순매출, 판매 행 수, 주문 수 · 기간: 2011-06-01 ~ 2011-06-03 · 기준: 일자 · 필터: 국가 = United Kingdom"
    )
    assert shown.summary == ("결과 3개", "순매출 합계: 19.25 GBP · 판매 행 수 합계: 3 건", "주문 수 범위: 0 ~ 1 건")


def test_chart_confirmation_card_exact_public_snapshot():
    context = SlackQueryContext("fixture-user", "fixture-channel", "fixture-thread")
    read_rows, send = Mock(), Mock()
    query = RegisteredChartQuery(
        lookup=lambda metric: RETAIL_PUBLISHED if metric == RETAIL.metric else None,
        read_committed=lambda metric: RETAIL_RELEASE if metric == RETAIL.metric else None,
        can_read=lambda actor, plan: actor == context and plan.metric == RETAIL.metric,
        read_rows=read_rows, send=send, font_path=Path("unused-before-confirmation.ttf"),
    )
    card = query.prepare(context, {
        "metric": RETAIL.metric, "start": "2011-06-01", "end": "2011-06-03",
        "dimensions": ["day"], "measures": ["net_amount"], "filters": {"country": "United Kingdom"},
    }, user_text="영국 일별 순매출을 보여줘")
    assert isinstance(card, ChartQueryCard)
    assert isinstance(card.token, str) and card.token
    assert asdict(card) == {
        "token": card.token, "metrics": ("순매출",), "dimensions": ("일자",),
        "period": ("2011-06-01", "2011-06-03"), "filters": (("국가", "United Kingdom"),),
        "chart": "line", "data_as_of": DATA_AS_OF,
    }
    public_fields = asdict(card)
    del public_fields["token"]
    outside = json.dumps(public_fields, default=str, ensure_ascii=False).casefold()
    for forbidden in (
        "sql", "select ", "traceback", "password", "checksum", "fingerprint", "version", "release",
        "snapshot_id", "source_id", "relation", "gold_schema", "draft_digest", "model_notice",
        "receipt", "replay", "sha-256", "재연", "미검증", "해시",
        RETAIL_RELEASE.ref, RETAIL_RELEASE.checksum, "retail_invoice_lines", "retail.sample_sales",
    ):
        assert forbidden not in outside
    read_rows.assert_not_called()
    send.assert_not_called()

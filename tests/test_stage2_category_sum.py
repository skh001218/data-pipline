import json
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal, localcontext

import pytest

from generalization.source_v2.stage2_category_sum import prepare_stage2_category_sum
from generalization.source_v2.stage2_daily_aggregate import DailyAggregateClarification, Stage2Measure
from generalization.source_v2.validator import validate
from nl_mart.planning import ApprovalCardInput
from nl_mart.stage2_design import Stage2Design
from test_stage2_design import mart, pipeline, registration, scripted_response


COLUMNS = {"day": "date", "region": "varchar(30)", "units": "numeric", "kind": "text"}
BINDINGS = {"date_column": "day", "category_column": "region", "measure_column": "units"}


def test_category_sum_preserves_exact_text_and_decimal_scale():
    rows = (
        {"day": "2025-02-03", "region": "North", "units": Decimal("0.0001"), "kind": "included"},
        {"day": date(2025, 2, 3), "region": "North", "units": 12345678901234567890, "kind": "included"},
        {"day": "2025-02-03", "region": " north ", "units": -2, "kind": "included"},
        {"day": "2025-02-03", "region": "", "units": 0, "kind": "included"},
        {"day": "2025-02-04", "region": None, "units": 8, "kind": "included"},
        {"day": "2025-02-05", "region": "No total", "units": None, "kind": "included"},
        {"day": "2025-02-06", "region": "North", "units": 3, "kind": None},
        {"day": "2025-02-07", "region": "North", "units": 3, "kind": "Included"},
        {"day": None, "region": "North", "units": 7, "kind": "included"},
    )
    with localcontext(prec=2):
        totals, watermark = prepare_stage2_category_sum(
            COLUMNS, iter(rows), **BINDINGS, filter_column="kind", filter_value="included",
        )
    assert totals == (
        ("2025-02-03", "", Decimal(0)),
        ("2025-02-03", " north ", Decimal(-2)),
        ("2025-02-03", "North", Decimal("12345678901234567890.0001")),
    )
    assert all(type(total) is Decimal for _, _, total in totals)
    assert watermark == datetime(2025, 2, 7, tzinfo=UTC)


def test_timestamp_watermark_compares_instants_and_keeps_the_source_offset():
    latest = "2025-02-03T16:00:00.123456-05:00"
    rows = (
        {"day": latest, "region": None, "units": 1},
        {"day": "2025-02-04T00:30:00+09:00", "region": "East", "units": 3},
        {"day": datetime.fromisoformat("2025-02-03T15:30:00+00:00"), "region": "East", "units": 4},
        {"day": "2025-02-03T14:59:00Z", "region": "East", "units": 1},
    )
    result, watermark = prepare_stage2_category_sum(
        {**COLUMNS, "day": "timestamp(6) with time zone", "units": "bigint"},
        rows, **BINDINGS, timezone="Asia/Seoul",
    )
    assert result == (("2025-02-03", "East", Decimal(1)), ("2025-02-04", "East", Decimal(7)))
    assert watermark.isoformat() == latest


def test_empty_totals_can_still_have_a_source_watermark():
    rows = ({"day": "2025-02-03", "region": "East", "units": None},)
    assert prepare_stage2_category_sum(COLUMNS, rows, **BINDINGS) == ((), datetime(2025, 2, 3, tzinfo=UTC))


@pytest.mark.parametrize("rows", [(), ({"day": None, "region": "East", "units": 1},)])
def test_missing_watermark_raises(rows):
    with pytest.raises(ValueError, match="^source_date_watermark_required$"):
        prepare_stage2_category_sum(COLUMNS, rows, **BINDINGS)


@pytest.mark.parametrize(("overrides", "error"), [
    ({"category_column": "Region"}, "registered_postgres_text_category_required"),
    ({"category_column": "units"}, "registered_postgres_text_category_required"),
    ({"measure_column": "region"}, "registered_exact_sum_measure_required"),
    ({"timezone": "UTC"}, "timezone_not_allowed_for_date"),
    ({"filter_column": "kind"}, "filter_column_and_value_required"),
    ({"filter_column": "units", "filter_value": "1"}, "registered_postgres_text_filter_required"),
])
def test_invalid_bindings_fail_before_reading_rows(overrides, error):
    def rows():
        pytest.fail("bindings must be validated before reading rows")
        yield

    with pytest.raises(DailyAggregateClarification, match=f"^{error}$"):
        prepare_stage2_category_sum(COLUMNS, rows(), **{**BINDINGS, **overrides})


@pytest.mark.parametrize(("kind", "row", "error"), [
    ("date", {"day": "2025-02-30"}, "invalid_iso_date"),
    ("timestamp with time zone", {"day": "2025-02-03T10:00:00"}, "invalid_offset_timestamp"),
    ("date", {"region": "East\x00"}, "invalid_text_category_value"),
    ("date", {"region": 3}, "invalid_text_category_value"),
    ("date", {"region": None, "units": Decimal("NaN")}, "invalid_exact_sum_value"),
    ("date", {"units": True}, "invalid_exact_sum_value"),
    ("date", {"units": 1.5}, "invalid_exact_sum_value"),
    ("date", {"kind": 3}, "invalid_text_filter_value"),
])
def test_validation_includes_rows_that_would_be_omitted(kind, row, error):
    rows = ({"day": "2025-02-03", "region": "East", "units": 1, "kind": "excluded", **row},)
    timezone = None if kind == "date" else "UTC"
    with pytest.raises(ValueError, match=f"^row 1: {error}$"):
        prepare_stage2_category_sum(
            {**COLUMNS, "day": kind}, rows, **BINDINGS, timezone=timezone,
            filter_column="kind", filter_value="included",
        )


def test_missing_column_is_invalid_even_when_filter_excludes_the_row():
    rows = ({"day": "2025-02-03", "units": 1, "kind": "excluded"},)
    with pytest.raises(ValueError, match="selected_column_missing"):
        prepare_stage2_category_sum(COLUMNS, rows, **BINDINGS, filter_column="kind", filter_value="included")


def test_category_can_share_the_filter_column():
    rows = (
        {"day": "2025-02-03", "region": "East", "units": 1},
        {"day": "2025-02-04", "region": "west", "units": 2},
    )
    totals, watermark = prepare_stage2_category_sum(
        COLUMNS, rows, **BINDINGS, filter_column="region", filter_value="East",
    )
    assert totals == (("2025-02-03", "East", Decimal(1)),)
    assert watermark == datetime(2025, 2, 4, tzinfo=UTC)


def test_category_design_reviews_b3_dimension_and_binds_registered_type():
    source, connected, context = registration("lab", "events", "event_day", "units", "numeric(2,5)")
    options = dict(date_column="event_day", measure_column="units", category_column="region", mart_name="daily_events")
    design = Stage2Design(source, **options)
    assert design.load_scope(replace(connected, tables=((source.provenance.relation, ("event_day", "units")),))) is None

    selected = mart("daily_events", "units", by=["events.region"])
    request = "Daily units by region"
    flow, adapter = pipeline(design, connected, context, scripted_response(selected, request))
    review = flow.start(request, context=context)
    assert review.model_output() == {"status": "review_required"}
    assert review.detail.examples == (
        "합성 예시 · event_day=2000-01-01, region=A, sum_units=0.00005",
        "합성 예시 · event_day=2000-01-01, region=B, sum_units=0.00002",
        "합성 예시 · event_day=2000-01-02, region=A, sum_units=0.00007",
    )
    schema = json.loads(adapter.requests[0].prompt)["schema"]
    assert schema["dimensions"] == ["events.region"]
    assert schema["tables"]["events"]["columns"] == {
        "event_day": "date", "units": "numeric(2,5)", "region": "character varying(30)",
    }

    draft = flow.follow_up(review.continuation, {"example_calculation": "confirm"}, context=context).detail
    assert isinstance(draft, ApprovalCardInput)
    settings = json.loads(draft.settings_json)
    assert validate(settings) == []
    assert settings["marts"] == [selected]
    plan = design.approved_plan(draft)
    assert plan.category_column == "region"

    tables = deepcopy(source.metadata.tables)
    tables["events"]["columns"]["region"]["type_name"] = "text"
    changed_source = replace(source, metadata=replace(source.metadata, tables=tables))
    assert Stage2Design(changed_source, **options).approved_plan(draft).draft_digest != plan.draft_digest

    settings["marts"][0]["by"] = ["events.private_notes"]
    with pytest.raises(ValueError, match="^invalid_stage2_draft$"):
        design.approved_plan(replace(draft, settings_json=json.dumps(settings)))


def test_design_uses_synthetic_category_when_filter_fixes_the_category():
    source, connected, _ = registration("lab", "events", "event_day", "units", "bigint")
    design = Stage2Design(
        source, date_column="collected_at", timezone="UTC", measure_column="units", mart_name="daily_events",
        category_column="region", filter_column="region", filter_value="observed region",
    )
    (example,) = design.load_scope(connected).examples
    assert example.rows == (
        "합성 예시 (DATE) · collected_at=2000-01-01, region=A, sum_units=5",
        "합성 예시 (DATE) · collected_at=2000-01-02, region=A, sum_units=7",
    )


@pytest.mark.parametrize("category", ["Region", "units", "prediction", "lower(region)"])
def test_design_requires_an_exact_registered_text_category(category):
    source, _, _ = registration("lab", "events", "event_day", "units", "bigint")
    with pytest.raises(ValueError, match="^registered_postgres_text_category_required$"):
        Stage2Design(source, date_column="event_day", measure_column="units", category_column=category,
                     mart_name="daily_events")


def test_design_requires_a_sum_for_category():
    source, _, _ = registration("lab", "events", "event_day", "units", "bigint")
    with pytest.raises(ValueError, match="^category_requires_sum_measure$"):
        Stage2Design(source, date_column="event_day", category_column="region", mart_name="daily_events",
                     measures=(Stage2Measure("event_count", "count"),))

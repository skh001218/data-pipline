import json
from copy import deepcopy
from dataclasses import replace

import pytest

from generalization.source_v2.validator import validate
from nl_mart.draft_validation import Measure
from nl_mart.offline_adapter import DraftError, Failure
from nl_mart.planning import ApprovalCardInput, ReviewEnded
from nl_mart.stage2_design import Stage2Design, Stage2Measure
from test_stage2_design import mart, pipeline, registration, scripted_response


ROW_COUNT = Stage2Measure("event_count", "count")
DISTINCT = Stage2Measure("unique_regions", "count_distinct", "region")


@pytest.fixture
def inputs():
    return registration("lab", "events", "event_day", "units", "bigint")


def design_for(source, measures=(ROW_COUNT, DISTINCT), **options):
    return Stage2Design(
        source, measures=measures, mart_name="daily_events", **{"date_column": "event_day", **options},
    )


def mart_for(measures):
    return {"name": "daily_events", "op": "aggregate", "grains": ["day"], "measures": measures}


def start_review(design, connected, context, mart):
    request = "Daily activity"
    response = scripted_response(mart, request)
    flow, adapter = pipeline(design, connected, context, response, response, response)
    return flow, adapter, flow.start(request, context=context)


def confirm(flow, review, context):
    draft = flow.follow_up(review.continuation, {"example_calculation": "confirm"}, context=context).detail
    assert isinstance(draft, ApprovalCardInput)
    return draft


@pytest.mark.parametrize("measures, anchors, examples, columns", [
    ((ROW_COUNT,), {"event_count": "event_day"}, ("event_count=3", "event_count=1"),
     {"event_day": "date"}),
    ((DISTINCT,), {"unique_regions": "region"}, ("unique_regions=1", "unique_regions=0"),
     {"event_day": "date", "region": "character varying(30)"}),
    ((DISTINCT, ROW_COUNT), {"unique_regions": "region", "event_count": "event_day"},
     ("unique_regions=1, event_count=3", "unique_regions=0, event_count=1"),
     {"event_day": "date", "region": "character varying(30)"}),
])
def test_count_design_reviews_synthetic_examples_and_approves_exact_measures(
    inputs, measures, anchors, examples, columns,
):
    source, connected, context = inputs
    design = design_for(source, measures)
    scope = design.load_scope(connected)
    names = [measure.name for measure in measures]
    assert scope.catalog.measures == {
        measure.name: Measure(measure.operation, "events", anchors[measure.name]) for measure in measures
    }
    mart = mart_for(names)
    flow, adapter, review = start_review(design, connected, context, mart)
    assert review.model_output() == {"status": "review_required"}
    expected_examples = tuple(
        f"합성 예시 · event_day=2000-01-0{day}, {example}" for day, example in enumerate(examples, 1)
    )
    assert review.detail.examples == expected_examples
    draft = confirm(flow, review, context)
    assert draft.example_rows == expected_examples
    settings = json.loads(draft.settings_json)
    assert validate(settings) == []
    assert settings["tables"]["events"]["measures_from"] == anchors
    assert settings["marts"] == [mart]

    assert len(adapter.requests) == 1
    prompt = json.loads(adapter.requests[0].prompt)
    assert prompt["schema"] == {
        "tables": {"events": {"role": "event_stream", "columns": columns}},
        "measures": names, "events": [], "dimensions": [],
    }
    assert prompt["profile_summaries"] == []
    assert "2000-01-01" not in adapter.requests[0].prompt
    assert source.provenance.object_id not in adapter.requests[0].prompt

    plan = design.approved_plan(draft)
    assert plan.provenance == source.provenance
    assert (plan.mart_name, plan.date_column, plan.measure_column) == ("daily_events", "event_day", None)
    assert plan.measures == measures


@pytest.mark.parametrize("measures, error", [
    ((Stage2Measure("events", "count", "units"),), "count_column_not_allowed"),
    ((Stage2Measure("events", "count_distinct"),), "registered_scalar_distinct_column_required"),
    ((Stage2Measure("events", "count_distinct", "Region"),), "registered_scalar_distinct_column_required"),
    ((Stage2Measure("events", "count_distinct", "prediction"),), "registered_scalar_distinct_column_required"),
    ((Stage2Measure("events", "sum", "units"),), "unsupported_count_operation"),
    ((ROW_COUNT, replace(DISTINCT, name=ROW_COUNT.name)), "duplicate_count_measure_name"),
])
def test_count_bindings_use_aggregator_validation(inputs, measures, error):
    source, _, _ = inputs
    with pytest.raises(ValueError, match=f"^{error}$"):
        design_for(source, measures)


def test_count_and_legacy_sum_are_exclusive(inputs):
    source, connected, context = inputs
    with pytest.raises(ValueError, match="configure_sum_or_count_measures"):
        design_for(source, measure_column="units")
    with pytest.raises(ValueError, match="registered_exact_sum_measure_required"):
        design_for(source, ())

    legacy = design_for(source, (), measure_column="units")
    flow, _, review = start_review(legacy, connected, context, mart("daily_events", "units"))
    plan = legacy.approved_plan(confirm(flow, review, context))
    assert (plan.measure_column, plan.measures) == ("units", ())


def test_count_star_only_needs_the_day_and_cannot_be_rebound_to_distinct_day(inputs):
    source, connected, context = inputs
    connected = replace(connected, tables=((source.provenance.relation, ("event_day",)),))
    count = design_for(source, (ROW_COUNT,))
    distinct_day = design_for(source, (Stage2Measure(ROW_COUNT.name, "count_distinct", "event_day"),))
    assert count.load_scope(connected).catalog.source_config == distinct_day.load_scope(connected).catalog.source_config
    flow, _, review = start_review(count, connected, context, mart_for([ROW_COUNT.name]))
    draft = confirm(flow, review, context)
    with pytest.raises(ValueError, match="^invalid_stage2_draft$"):
        distinct_day.approved_plan(draft)


@pytest.mark.parametrize("names, failure", [
    (["event_count", "unregistered"], Failure(DraftError.DATA_UNAVAILABLE)),
    (["unique_regions", "event_count"], None),
    (["event_count"], None),
])
def test_model_proposal_must_match_the_reviewed_measure_set_and_order(inputs, names, failure):
    source, connected, context = inputs
    _, _, review = start_review(design_for(source), connected, context, mart_for(names))
    assert review.continuation is None
    if failure is None:
        assert isinstance(review.detail, ReviewEnded)
        assert review.detail.reason == "example_unavailable"
    else:
        assert review.detail == failure


def test_count_approval_rejects_tampered_order_anchor_and_examples(inputs):
    source, connected, context = inputs
    design = design_for(source)
    flow, _, review = start_review(design, connected, context, mart_for(["event_count", "unique_regions"]))
    draft = confirm(flow, review, context)

    reordered = json.loads(draft.settings_json)
    reordered["marts"][0]["measures"].reverse()
    rebound = json.loads(draft.settings_json)
    rebound["tables"]["events"]["measures_from"]["event_count"] = "units"
    for changed in (
        replace(draft, settings_json=json.dumps(reordered)),
        replace(draft, settings_json=json.dumps(rebound)),
        replace(draft, example_rows=draft.example_rows[::-1]),
    ):
        with pytest.raises(ValueError, match="^invalid_stage2_draft$"):
            design.approved_plan(changed)


def test_count_approval_binds_timezone_filter_and_selected_types(inputs):
    source, connected, context = inputs
    options = {
        "date_column": "collected_at", "timezone": "Asia/Seoul",
        "filter_column": "private_notes", "filter_value": "actual private choice",
    }
    design = design_for(source, **options)
    relation, registered = connected.tables[0]
    for required in ("collected_at", "region", "private_notes"):
        selected = tuple(column for column in registered if column != required)
        assert design.load_scope(replace(connected, tables=((relation, selected),))) is None

    flow, adapter, review = start_review(design, connected, context, mart_for(["event_count", "unique_regions"]))
    draft = confirm(flow, review, context)
    plan = design.approved_plan(draft)
    assert (plan.timezone, plan.filter_column, plan.filter_value) == (
        "Asia/Seoul", "private_notes", "actual private choice",
    )
    for output in (adapter.requests[0].prompt, draft.settings_json, *draft.example_rows):
        assert all(value not in output for value in ("actual private choice", "Asia/Seoul", "private_notes"))
    for change in ({"timezone": "UTC"}, {"filter_value": ""}):
        assert design_for(source, **{**options, **change}).approved_plan(draft).draft_digest != plan.draft_digest
    tables = deepcopy(source.metadata.tables)
    tables["events"]["columns"]["region"]["type_name"] = "text"
    changed_source = replace(source, metadata=replace(source.metadata, tables=tables))
    assert design_for(changed_source, **options).approved_plan(draft).draft_digest != plan.draft_digest

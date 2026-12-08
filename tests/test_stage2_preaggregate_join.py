from dataclasses import FrozenInstanceError, replace
from datetime import datetime
from decimal import Decimal, Inexact, localcontext
from zoneinfo import ZoneInfo

import pytest

from generalization.source_v2 import stage2_preaggregate_join as join
from generalization.source_v2.stage2_preaggregate_join import (
    JoinBranch,
    JoinMeasure,
    JoinPlan,
    index_unique_summaries,
    prepare_preaggregate_join,
    validate_join_plan,
)


COLUMNS = {
    "lab.accounts": {"account": "bigint", "segment": "text", "unprojected": "jsonb"},
    "lab.visits": {
        "visit": "text", "owner": "integer", "start_at": "timestamp with time zone",
        "end_at": "timestamp(6) with time zone", "units": "bigint",
    },
    "lab.receipts": {
        "receipt": "bigint", "owner": "bigint", "amount": "numeric(60,8)",
        "state": "character varying(20)", "unprojected": "jsonb",
    },
}
PRIMARY_KEYS = {"lab.accounts": "account", "lab.visits": "visit", "lab.receipts": "receipt"}
EDGES = frozenset({
    ("lab.visits", "owner", "lab.accounts", "account"),
    ("lab.receipts", "owner", "lab.accounts", "account"),
})
VISITS = JoinBranch("lab.visits", "owner", ("owner",), (
    JoinMeasure("visits", "count"),
    JoinMeasure("units_total", "sum", "units"),
    JoinMeasure("last_visit", "max_timestamp", "end_at"),
    JoinMeasure("elapsed_seconds", "sum_elapsed_seconds", "start_at", "end_at"),
))
RECEIPTS = JoinBranch("lab.receipts", "owner", ("owner",), (
    JoinMeasure("receipt_count", "count"),
    JoinMeasure("receipt_total", "sum", "amount"),
), "state", "settled")
PLAN = JoinPlan("lab.accounts", "account", ("segment",), (VISITS, RECEIPTS))


def _inputs():
    return {
        "lab.accounts": [
            {"account": 9, "segment": None},
            {"account": 4, "segment": "alpha", "unprojected": {}},
        ],
        "lab.visits": [
            {"visit": "a", "owner": 4, "units": -2,
             "start_at": "2026-01-01T08:00:00+08:00", "end_at": "2026-01-01T00:00:00.000001Z"},
            {"visit": "b", "owner": 4, "units": 7,
             "start_at": "2026-01-01T00:00:00Z", "end_at": "2025-12-31T18:59:59.999997-05:00"},
            {"visit": "c", "owner": 4, "units": None,
             "start_at": None, "end_at": "2025-12-31T23:59:59-01:00"},
        ],
        "lab.receipts": [
            {"receipt": 10, "owner": 4, "state": "settled",
             "amount": Decimal("123456789012345678901234567890.00000001"), "unprojected": {}},
            {"receipt": 11, "owner": 4, "state": "settled",
             "amount": Decimal("-0.00000002")},
            {"receipt": 12, "owner": 4, "state": "refunded", "amount": Decimal("500")},
            {"receipt": 13, "owner": 9, "state": None, "amount": Decimal("50")},
        ],
    }


def _prepare(rows, plan=PLAN):
    return prepare_preaggregate_join(COLUMNS, PRIMARY_KEYS, EDGES, plan, rows)


def test_three_by_two_children_are_independently_summarized_before_left_merge():
    rows = _inputs()
    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = True
        output = _prepare({relation: iter(items) for relation, items in rows.items()})

    assert output == (
        {"account": 9, "segment": None, "visits": 0, "units_total": 0,
         "last_visit": None, "elapsed_seconds": 0, "receipt_count": 0, "receipt_total": 0},
        {"account": 4, "segment": "alpha", "visits": 3, "units_total": 5,
         "last_visit": "2026-01-01T00:59:59+00:00", "elapsed_seconds": Decimal("-0.000002"),
         "receipt_count": 2, "receipt_total": Decimal("123456789012345678901234567889.99999999")},
    )
    assert type(output[1]["units_total"]) is int
    assert output[1]["elapsed_seconds"].as_tuple().exponent == -6
    assert rows == _inputs()


def test_projection_is_minimal_and_api_is_frozen():
    assert validate_join_plan(COLUMNS, PRIMARY_KEYS, EDGES, PLAN) == {
        "lab.accounts": ("account", "segment"),
        "lab.visits": ("visit", "owner", "units", "end_at", "start_at"),
        "lab.receipts": ("receipt", "owner", "state", "amount"),
    }
    for instance in (PLAN, VISITS, VISITS.measures[0]):
        with pytest.raises(FrozenInstanceError):
            instance.extra = True


@pytest.mark.parametrize("relation", ["lab.visits", "lab.receipts"])
def test_duplicate_summary_grain_is_rejected_before_left_merge(monkeypatch, relation):
    rows = _inputs()
    # Model faulty child summaries that keep the three visit rows or two paid receipts.
    branch = VISITS if relation == "lab.visits" else RECEIPTS
    raw = rows[relation][:3 if branch is VISITS else 2]
    duplicate_summaries = [(row["owner"], {branch.measures[0].name: 1}) for row in raw]
    with pytest.raises(ValueError, match="duplicate_summary_key"):
        index_unique_summaries(duplicate_summaries)

    summarize = join._summarize_branch

    def faulty_summary(columns, primary_key, candidate, child_rows, anchors):
        if candidate == branch:
            return iter(duplicate_summaries)
        return summarize(columns, primary_key, candidate, child_rows, anchors)

    monkeypatch.setattr(join, "_summarize_branch", faulty_summary)
    with pytest.raises(ValueError, match="duplicate_summary_key"):
        _prepare(rows)


@pytest.mark.parametrize("group_key", [(), ("visit",), ("owner", "visit"), ["owner"]])
def test_branch_grain_must_be_exactly_the_foreign_key(group_key):
    plan = replace(PLAN, branches=(replace(VISITS, group_key=group_key), RECEIPTS))
    with pytest.raises(ValueError, match="branch_group_key_must_equal_foreign_key"):
        validate_join_plan(COLUMNS, PRIMARY_KEYS, EDGES, plan)


@pytest.mark.parametrize(("plan", "error"), [
    (replace(PLAN, attributes=("account",)), "duplicate_output_alias"),
    (replace(PLAN, attributes=("segment", "segment")), "duplicate_output_alias"),
    (replace(PLAN, anchor_key="segment"), "anchor_primary_key_required"),
    (replace(PLAN, branches=(VISITS, VISITS)), "duplicate_branch_relation"),
    (replace(PLAN, branches=(VISITS, replace(RECEIPTS, measures=(JoinMeasure("visits", "count"),)))),
     "duplicate_output_alias"),
    (replace(PLAN, branches=(replace(RECEIPTS, filter_value=None),)), "filter_column_and_value_required"),
    (replace(PLAN, branches=(replace(RECEIPTS, filter_column="amount"),)), "text_filter_required"),
    (replace(PLAN, branches=(replace(RECEIPTS, measures=()),)), "branch_measures_required"),
])
def test_invalid_output_and_branch_bindings_fail_before_reading_rows(plan, error):
    def unreadable():
        pytest.fail("invalid plans must fail before reading any rows")
        yield

    with pytest.raises(ValueError, match=error):
        _prepare({relation: unreadable() for relation in _inputs()}, plan)


@pytest.mark.parametrize(("measure", "error"), [
    (JoinMeasure("alias;drop", "count"), "invalid_measure_alias"),
    (JoinMeasure("segment", "count"), "duplicate_output_alias"),
    (JoinMeasure("metric", "raw"), "unsupported_join_operation"),
    (JoinMeasure("metric", "count", "owner"), "count_column_not_allowed"),
    (JoinMeasure("metric", "sum", "visit"), "exact_sum_column_required"),
    (JoinMeasure("metric", "sum", "missing"), "unregistered_column"),
    (JoinMeasure("metric", "max_timestamp", "units"), "timestamp_with_time_zone_required"),
    (JoinMeasure("metric", "sum_elapsed_seconds", "start_at"), "invalid_column_identifier"),
    (JoinMeasure("metric", "sum_elapsed_seconds", "start_at", "units"), "timestamp_with_time_zone_required"),
    (JoinMeasure("metric", "max_timestamp", "start_at", "end_at"), "unexpected_end_column"),
])
def test_measure_requires_registered_typed_operands_and_a_safe_unique_alias(measure, error):
    plan = replace(PLAN, branches=(replace(VISITS, measures=(measure,)), RECEIPTS))
    with pytest.raises(ValueError, match=error):
        validate_join_plan(COLUMNS, PRIMARY_KEYS, EDGES, plan)


def test_registered_sql_like_identifiers_are_rejected_and_filter_literals_are_opaque():
    bad_column = "segment AS renamed"
    bad_relation = "lab.accounts; DROP TABLE lab.visits"
    columns = {**COLUMNS, bad_relation: COLUMNS["lab.accounts"],
               "lab.accounts": {**COLUMNS["lab.accounts"], bad_column: "text"}}
    with pytest.raises(ValueError, match="invalid_column_identifier"):
        validate_join_plan(columns, PRIMARY_KEYS, EDGES, replace(PLAN, attributes=(bad_column,)))
    with pytest.raises(ValueError, match="invalid_relation_identifier"):
        validate_join_plan(columns, {bad_relation: "account"}, EDGES, replace(PLAN, anchor_relation=bad_relation))

    literal = "x' OR '1' = '1"
    rows = _inputs()
    rows["lab.receipts"][0]["state"] = literal
    output = _prepare(rows, replace(PLAN, branches=(VISITS, replace(RECEIPTS, filter_value=literal))))
    assert output[1]["receipt_count"] == 1
    assert output[1]["receipt_total"] == rows["lab.receipts"][0]["amount"]


def test_registration_requires_declared_branch_pk_compatible_types_and_directional_edge():
    reversed_edges = frozenset((parent, pk, child, fk) for child, fk, parent, pk in EDGES)
    with pytest.raises(ValueError, match="unregistered_foreign_key_edge"):
        validate_join_plan(COLUMNS, PRIMARY_KEYS, reversed_edges, PLAN)
    with pytest.raises(ValueError, match="branch_primary_key_required"):
        validate_join_plan(COLUMNS, {"lab.accounts": "account", "lab.visits": "visit"}, EDGES, PLAN)
    for column, column_type, error in [
        ("owner", "text", "incompatible_foreign_key_type"),
        ("visit", "jsonb", "unsupported_key_type"),
    ]:
        columns = {**COLUMNS, "lab.visits": {**COLUMNS["lab.visits"], column: column_type}}
        with pytest.raises(ValueError, match=error):
            validate_join_plan(columns, PRIMARY_KEYS, EDGES, PLAN)


@pytest.mark.parametrize(("relation", "row_number", "changes", "error"), [
    ("lab.accounts", 1, {"account": 9}, "duplicate_primary_key"),
    ("lab.accounts", 0, {"account": None}, "null_key"),
    ("lab.accounts", 0, {"account": True}, "invalid_key_value"),
    ("lab.visits", 0, {"owner": "4"}, "invalid_key_value"),
    ("lab.receipts", 2, {"receipt": 10}, "duplicate_primary_key"),
    ("lab.receipts", 3, {"receipt": 12}, "duplicate_primary_key"),
    ("lab.receipts", 2, {"receipt": None}, "null_key"),
    ("lab.receipts", 2, {"owner": None}, "null_key"),
    ("lab.receipts", 2, {"owner": 100}, "orphan_foreign_key"),
    ("lab.receipts", 3, {"state": False}, "invalid_text_filter_value"),
    ("lab.receipts", 0, {"amount": 2.5}, "invalid_exact_sum_value"),
    ("lab.receipts", 0, {"amount": Decimal("NaN")}, "invalid_exact_sum_value"),
    ("lab.visits", 0, {"units": True}, "invalid_exact_sum_value"),
    ("lab.visits", 0, {"end_at": datetime(2026, 1, 1)}, "invalid_offset_timestamp"),
    ("lab.visits", 0, {"end_at": "2026-01-01T00:00:00.0000001Z"}, "invalid_offset_timestamp"),
])
def test_bad_raw_rows_fail_closed_even_when_excluded_by_filter(relation, row_number, changes, error):
    rows = _inputs()
    rows[relation][row_number].update(changes)
    with pytest.raises(ValueError, match=error):
        _prepare(rows)


def test_missing_projection_values_and_missing_relations_fail_closed():
    rows = _inputs()
    del rows["lab.receipts"][2]["owner"]
    with pytest.raises(ValueError, match="selected_column_missing"):
        _prepare(rows)
    del rows["lab.receipts"]
    with pytest.raises(ValueError, match="projected_relation_rows_required"):
        _prepare(rows)


def test_null_measure_inputs_and_empty_branch_keep_anchor_defaults():
    rows = _inputs()
    rows["lab.visits"] = []
    rows["lab.receipts"] = [{"receipt": 1, "owner": 4, "state": "settled", "amount": None}]
    result = _prepare(rows)
    assert result[1] == {
        "account": 4, "segment": "alpha", "visits": 0, "units_total": 0,
        "last_visit": None, "elapsed_seconds": 0, "receipt_count": 1, "receipt_total": 0,
    }
    assert _prepare({relation: [] for relation in rows}) == ()


def test_equal_amounts_with_distinct_primary_keys_each_contribute():
    rows = _inputs()
    rows["lab.receipts"][1]["amount"] = rows["lab.receipts"][0]["amount"]
    result = _prepare(rows)
    assert result[1]["receipt_total"] == Decimal("246913578024691357802469135780.00000002")


def test_elapsed_uses_utc_instants_across_dst_and_preserves_microseconds():
    zone = ZoneInfo("America/New_York")
    rows = _inputs()
    rows["lab.visits"] = [{
        "visit": "dst", "owner": 9, "units": None,
        "start_at": datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=0),
        "end_at": datetime(2026, 11, 1, 1, 30, 0, 1, tzinfo=zone, fold=1),
    }]
    result = _prepare(rows)
    assert result[0]["elapsed_seconds"] == Decimal("3600.000001")
    assert result[0]["last_visit"] == "2026-11-01T06:30:00.000001+00:00"


def test_text_keys_and_one_to_one_branch_allow_the_same_pk_and_fk_column():
    columns = {"root": {"code": "text"}, "detail": {"owner": "varchar(5)"}}
    keys = {"root": "code", "detail": "owner"}
    edges = frozenset({("detail", "owner", "root", "code")})
    branch = JoinBranch("detail", "owner", ("owner",), (JoinMeasure("owner", "count"),))
    plan = JoinPlan("root", "code", (), (branch,))
    assert validate_join_plan(columns, keys, edges, plan) == {"root": ("code",), "detail": ("owner",)}
    assert prepare_preaggregate_join(columns, keys, edges, plan, {
        "root": [{"code": "a"}, {"code": "b"}], "detail": [{"owner": "b"}],
    }) == ({"code": "a", "owner": 0}, {"code": "b", "owner": 1})


def test_numeric_key_equality_ignores_decimal_scale():
    columns = {"root": {"code": "numeric(5,2)"}, "detail": {"id": "integer", "owner": "numeric(5,3)"}}
    keys = {"root": "code", "detail": "id"}
    edges = frozenset({("detail", "owner", "root", "code")})
    branch = JoinBranch("detail", "owner", ("owner",), (JoinMeasure("children", "count"),))
    plan = JoinPlan("root", "code", (), (branch,))
    rows = {"root": [{"code": Decimal("1.00")}], "detail": [{"id": 1, "owner": Decimal("1.000")}]}
    result, = prepare_preaggregate_join(columns, keys, edges, plan, rows)
    assert result == {"code": Decimal("1.00"), "children": 1}
    rows["root"].append({"code": 1})
    with pytest.raises(ValueError, match="duplicate_primary_key"):
        prepare_preaggregate_join(columns, keys, edges, plan, rows)

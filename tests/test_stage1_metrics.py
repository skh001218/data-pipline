"""합성 관계로 지표의 그레인·경계·동률·미정 정책 구분을 검증한다."""
from datetime import date, datetime
from decimal import Decimal

import pytest


def session(key, user, when="2020-01-01 00:00:00", state="final"):
    """명시 상태와 시작 시각을 가진 합성 세션 행을 만든다."""
    return key, user, state, datetime.fromisoformat(when)


def event(key, kind, when, product="p", category="a", price=None, *, quarantined=False):
    """정확한 소수 가격을 사용하는 합성 이벤트 행을 만든다."""
    return (key, datetime.fromisoformat(when), kind, product, category,
            None if price is None else Decimal(price), quarantined)


def run(sessions, events, *, end=date(2020, 3, 1), **options):
    """소유한 합성 관계와 명시 관측 경계만 후보 계산기에 전달한다."""
    from ingest.stage1_metrics import calculate_fixture_metrics

    return calculate_fixture_metrics(
        sessions, events, observation_start=date(2020, 1, 1), observation_end=end, **options,
    )


def test_session_grain_statuses_and_strict_funnel():
    sessions = [
        session("chain", "fixture-private-u"), session("viewless", "fixture-private-v"),
        session("tie", "fixture-private-v"), session("isolated", "fixture-private-u"),
        session("open", "fixture-private-u", state="open"),
        session("edge", "fixture-private-v", state="incomplete_at_boundary"),
    ]
    events = [
        event("chain", "cart", "2020-01-01 00:00:00"),
        event("chain", "view", "2020-01-01 00:00:01", price="10"),
        event("chain", "cart", "2020-01-01 00:00:02"),
        event("chain", "purchase", "2020-01-01 00:00:03", price="12"),
        event("chain", "purchase", "2020-01-02 00:00:00", "q", "b", "8"),
        event("viewless", "purchase", "2020-01-01 00:00:00", "q", "b"),
        event("viewless", "purchase", "2020-01-01 00:00:01", "q", "b"),
        event("viewless", "view", "2020-01-01 00:00:01", "q", "b", quarantined=True),
        event("tie", "view", "2020-01-01 00:00:00", price="10"),
        event("tie", "view", "2020-01-01 00:00:00", price="11"),
        event("tie", "cart", "2020-01-01 00:00:00"),
        event("tie", "purchase", "2020-01-01 00:00:01"),
        event("isolated", "purchase", "2020-01-01 00:00:00", quarantined=True),
        event("open", "purchase", "2020-01-01 00:00:00"),
        event("edge", "view", "2020-01-01 00:00:00", price="10"),
    ]
    result = run(sessions, events)
    final = result["final"]
    summary = final["sessions"]
    assert summary["valid_sessions"] == 3
    assert summary["purchase_session_rate"]["numerator"] == 3
    assert summary["view_session_purchase_rate"]["numerator"] == 2
    assert summary["viewless_purchase_session_rate"] == {
        "numerator": 1, "denominator": 3, "value": 1 / 3, "status": "CALCULATED",
    }
    assert (summary["view_session_purchase_rate"]["numerator"]
            + summary["viewless_purchase_session_rate"]["numerator"]
            == summary["purchase_session_rate"]["numerator"])
    assert final["sessions_by_start_day"][0]["session_start_date"] == date(2020, 1, 1)
    assert final["sessions_by_utc_start_time"][0]["utc_weekday"] == 3
    assert final["sessions_by_utc_start_time"][0]["utc_hour"] == 0
    assert result["sensitivity"]["sessions"]["valid_sessions"] == 5
    reach = {row["category_id"]: row for row in final["category_reach"]}
    assert reach["a"]["view_pairs"] == reach["a"]["cart_pairs"] == reach["a"]["purchase_pairs"] == 2
    assert reach["b"]["view_pairs"] == 0 and reach["b"]["purchase_pairs"] == 2
    assert reach["b"]["view_session_purchase_rate"] == {
        "numerator": 0, "denominator": 0, "status": "PENDING_ZERO_DENOMINATOR",
    }
    assert final["ordered_product_funnel"] == {"view_pairs": 2, "cart_pairs": 1, "purchase_pairs": 1}
    assert final["first_view_prices"] == [
        {"price_state": "CONFLICT", "price_at_event": None, "pairs": 1},
        {"price_state": "OBSERVED", "price_at_event": Decimal("10"), "pairs": 1},
    ]
    assert "fixture-private-" not in repr(result)


def test_only_draft_defined_empty_ratio_is_null():
    summary = run([], [])["final"]["sessions"]
    assert summary["viewless_purchase_session_rate"] == {
        "numerator": 0, "denominator": 0, "value": None, "status": "DEFINED_NULL",
    }
    for name in ("purchase_session_rate", "view_session_purchase_rate"):
        assert summary[name] == {"numerator": 0, "denominator": 0, "status": "PENDING_ZERO_DENOMINATOR"}


def test_cart_window_boundaries_outcome_priority_and_incomplete_stats():
    sessions = [
        session("carts", "fixture-private-cart-user"),
        session("later", "fixture-private-cart-user"),
        session("at-end", "fixture-private-cart-user", "2020-02-01 00:00:00"),
        session("open", "fixture-private-cart-user", state="open"),
        session("other-user", "fixture-private-other"),
    ]
    events = [
        event("carts", "cart", "2020-01-10 00:00:00", "same"),
        event("later", "purchase", "2020-01-11 00:00:00", "same"),
        event("carts", "purchase", "2020-01-17 00:00:00", "same"),
        event("carts", "cart", "2020-01-10 00:00:00", "follow"),
        event("later", "purchase", "2020-01-17 00:00:00", "follow"),
        event("carts", "cart", "2020-01-10 00:00:00", "unbought"),
        event("carts", "purchase", "2020-01-10 00:00:00", "unbought"),
        event("carts", "cart", "2020-01-11 00:00:00", "unbought"),
        event("carts", "purchase", "2020-01-17 00:00:01", "unbought"),
        event("other-user", "purchase", "2020-01-16 00:00:00", "unbought"),
        event("open", "purchase", "2020-01-16 00:00:00", "unbought"),
        event("carts", "cart", "2020-01-24 23:59:59", "last-complete"),
        event("later", "purchase", "2020-01-31 23:59:59", "last-complete"),
        event("carts", "cart", "2020-01-25 00:00:00", "cutoff-observed"),
        event("carts", "purchase", "2020-01-26 00:00:00", "cutoff-observed"),
        event("carts", "cart", "2020-01-25 00:00:00", "cutoff-unseen"),
        event("at-end", "purchase", "2020-02-01 00:00:00", "cutoff-unseen"),
        event("carts", "cart", "2020-01-25 00:00:01", "cutoff-follow"),
        event("later", "purchase", "2020-01-26 00:00:00", "cutoff-follow"),
    ]
    result = run(sessions, events, end=date(2020, 2, 1))
    cart = result["final"]["cart_7day"]
    assert cart == {
        "complete_cart_pairs": 4, "same_session_purchase": 1, "followup_purchase": 2,
        "no_purchase": 1,
        "purchase_rate": {"numerator": 3, "denominator": 4, "value": 0.75, "status": "CALCULATED"},
        "incomplete_cart_pairs": 3, "incomplete_same_session_observed": 1,
        "incomplete_followup_observed": 1, "incomplete_no_purchase_observed": 1,
        "late_same_session_purchase_pairs": 1,
    }
    assert result["sensitivity"]["cart_7day"]["followup_purchase"] == 3
    assert run([], [])["final"]["cart_7day"]["purchase_rate"]["status"] == "PENDING_ZERO_DENOMINATOR"


def test_product_funnel_rejects_purchase_at_selected_cart_time():
    events = [
        event("one", "view", "2020-01-02 00:00:00", price="7"),
        event("one", "view", "2020-01-03 00:00:00", price="99"),
        event("one", "cart", "2020-01-03 00:00:00"),
        event("one", "purchase", "2020-01-03 00:00:00"),
    ]
    result = run([session("one", "user")], events)["final"]
    assert result["ordered_product_funnel"] == {"view_pairs": 1, "cart_pairs": 1, "purchase_pairs": 0}
    assert result["first_view_prices"][0]["price_at_event"] == Decimal("7")


def test_orders_cohort_calendar_and_explicit_tracking_days():
    orders = [
        ("a-first", "fixture-private-alice", "2020-01-01 00:00:00", "b", "10"),
        ("z-tied", "fixture-private-alice", "2020-01-01 00:00:00", "c", "100"),
        ("a-feb", "fixture-private-alice", "2020-02-10 00:00:00", "a", "2"),
        ("b-first", "fixture-private-bob", "2020-01-02 00:00:00", "b", "3"),
        ("b-exact-d", "fixture-private-bob", "2020-03-02 00:00:00", "b", "4"),
        ("b-april", "fixture-private-bob", "2020-04-02 00:00:00", "b", "5"),
        ("c-equals-end", "fixture-private-carol", "2020-02-15 00:00:00", "a", "6"),
        ("d-no-repeat", "fixture-private-dave", "2020-01-03 00:00:00", "d", "7"),
        ("e-ambiguous", "fixture-private-e", "2020-04-13 00:00:00", None, "8"),
        ("at-end", "fixture-private-outside", "2020-04-15 00:00:00", "x", "9"),
        ("before-start", "fixture-private-outside", "2019-12-31 23:59:59", "x", "9"),
    ]
    sessions = [session(key, user, when) for key, user, when, _, _ in orders]
    events = [
        event(key, "purchase", when, category=category, price=price)
        for key, _, when, category, price in orders
    ] + [
        event("a-first", "view", "2020-01-01 00:00:00"),
        event("a-first", "purchase", "2020-01-01 00:00:01", category="a", price="10"),
    ]
    final = run(sessions, events, end=date(2020, 4, 15), tracking_days=60)["final"]
    assert final["orders"] == {
        "order_count": 9, "purchase_event_rows": 10, "known_price_rows": 10,
        "known_price_sum": Decimal("155"), "observed_new_buyers": 5,
    }
    assert final["first_purchase_category"] == [
        {"category_id": "a", "category_key": "a", "category_id_missing": False, "buyers": 2},
        {"category_id": "b", "category_key": "b", "category_id_missing": False, "buyers": 1},
        {"category_id": "d", "category_key": "d", "category_id_missing": False, "buyers": 1},
        {"category_id": None, "category_key": "__missing_category_id__",
         "category_id_missing": True, "buyers": 1},
    ]
    diagnostics = final["first_purchase_category_diagnostics"]
    assert diagnostics["pending_buyers"] == 0
    assert diagnostics["compared_buyers"] == 5
    assert [(r["cohort_month"], r["elapsed_month"], r["retention_rate"]["numerator"],
             r["retention_rate"]["denominator"]) for r in final["cohort_retention"]] == [
        (date(2020, 1, 1), 1, 1, 3),
        (date(2020, 1, 1), 2, 1, 3),
        (date(2020, 2, 1), 1, 0, 1),
    ]
    tracking = final["fixed_tracking"]
    assert tracking["tracking_days"] == 60
    assert tracking["repurchase_rate"] == {
        "numerator": 2, "denominator": 3, "value": 2 / 3, "status": "CALCULATED",
    }
    assert tracking["outside_complete_window_buyers"] == 2
    shorter = run(sessions, events, end=date(2020, 4, 15), tracking_days=1)["final"]["fixed_tracking"]
    assert shorter["repurchase_rate"]["numerator"] == 1
    assert run([], [])["final"]["fixed_tracking"] == {"status": "NOT_REQUESTED"}
    with pytest.raises(ValueError, match="tracking_days"):
        run([], [], tracking_days=0)


def test_order_cohort_uses_first_purchase_time_and_month_end_equality():
    sessions = [
        session("cross-month", "u", "2020-01-31 23:59:59"),
        session("march", "u", "2020-03-03 00:00:00"),
    ]
    events = [
        event("cross-month", "view", "2020-01-31 23:59:59"),
        event("cross-month", "purchase", "2020-02-01 00:00:00", price="1"),
        event("march", "purchase", "2020-03-03 00:00:00", price="2"),
    ]
    final = run(sessions, events, end=date(2020, 4, 1), tracking_days=60)["final"]
    assert final["cohort_retention"] == [{
        "cohort_month": date(2020, 2, 1), "activity_month": date(2020, 3, 1),
        "elapsed_month": 1,
        "retention_rate": {"numerator": 1, "denominator": 1, "value": 1.0, "status": "CALCULATED"},
    }]
    assert final["fixed_tracking"]["repurchase_rate"] == {
        "numerator": 0, "denominator": 0, "status": "PENDING_ZERO_DENOMINATOR",
    }


def test_rfm_ties_rank_direction_missing_prices_and_nonbuyers():
    fixture = [
        ("a-early", "a", "2020-02-01 00:00:00", "purchase", None, "final"),
        ("a-last", "a", "2020-02-29 23:59:59", "purchase", "5", "final"),
        ("b-last", "b", "2020-02-29 23:59:59", "purchase", "5", "final"),
        ("c-last", "c", "2020-02-28 23:59:59", "purchase", "1", "final"),
        ("d-last", "d", "2020-02-27 00:00:00", "purchase", None, "final"),
        ("e-last", "e", "2020-02-27 00:00:00", "purchase", "9", "final"),
        ("nonbuyer", "n", "2020-01-01 00:00:00", "view", None, "final"),
        ("open", "n", "2020-01-01 00:00:00", "purchase", "500", "open"),
    ]
    sessions = [session(key, user, when, state) for key, user, when, _, _, state in fixture]
    events = [event(key, kind, when, price=price) for key, _, when, kind, price, _ in fixture]
    result = run(sessions, events)
    final = result["final"]
    assert final["rfm_population"] == {"buyers": 5, "nonbuyers": 1, "buyers_without_known_price": 1}
    distributions = {"R": [], "F": [], "M": []}
    for row in final["rfm_scores"]:
        distributions[row["metric"]].append((row["metric_value"], row["score"], row["buyers"]))
    assert distributions == {
        "R": [(0, 4, 2), (1, 3, 1), (3, 1, 2)],
        "F": [(1, 1, 4), (2, 5, 1)],
        "M": [(1, 1, 1), (5, 2, 2), (9, 5, 1), (None, None, 1)],
    }
    assert final["rfm_policy"] == {
        "score_rule_version": "metrics-definition-v1-draft",
        "f_boundaries": "UNKNOWN",
        "segment_boundaries": "UNKNOWN",
    }
    assert "rfm_scores" not in result["sensitivity"]
    assert run([], [])["final"]["rfm_population"] == {
        "buyers": 0, "nonbuyers": 0, "buyers_without_known_price": 0,
    }


def test_fixture_requires_full_final_session_evidence_for_viewless_ratio():
    sessions = [session("clipped", "u", "2019-12-31 23:59:59")]
    events = [
        event("clipped", "view", "2019-12-31 23:59:59"),
        event("clipped", "purchase", "2020-01-01 00:00:00"),
    ]
    with pytest.raises(ValueError, match="final"):
        run(sessions, events)

    sessions = [session("complete", "u", "2020-01-01 23:59:59")]
    events = [
        event("complete", "purchase", "2020-01-01 23:59:59"),
        event("complete", "view", "2020-01-02 00:00:00"),
        event("complete", "purchase", "2020-01-02 00:00:01"),
    ]
    final = run(sessions, events)["final"]
    assert final["orders"]["purchase_event_rows"] == 2
    assert final["sessions"]["viewless_purchase_session_rate"]["numerator"] == 0
    assert final["sessions_by_start_day"][0]["session_start_date"] == date(2020, 1, 1)


def test_a1_first_category_uses_priced_rows_and_lexical_known_id_tie():
    when = "2020-01-01 00:00:00"
    final = run([session("first", "u")], [
        event("first", "purchase", when, category="a", price="3"),
        event("first", "purchase", when, category="a", price="2"),
        event("first", "purchase", when, category="a"),
        event("first", "purchase", when, category="b", price="5"),
        event("first", "purchase", when, category=None),
    ])["final"]
    assert final["first_purchase_category"] == [
        {"category_id": "a", "category_key": "a", "category_id_missing": False, "buyers": 1},
    ]
    assert final["first_purchase_category_diagnostics"]["pending_buyers"] == 0


def test_a1_negative_category_total_beats_unpriced_group():
    when = "2020-01-01 00:00:00"
    final = run([session("first", "u")], [
        event("first", "purchase", when, category="a"),
        event("first", "purchase", when, category="b", price="-4"),
        event("first", "purchase", when, category="b"),
        event("first", "purchase", when, category="c", price="-5"),
    ])["final"]
    assert final["first_purchase_category"] == [
        {"category_id": "b", "category_key": "b", "category_id_missing": False, "buyers": 1},
    ]
    assert final["first_purchase_category_diagnostics"]["compared_buyers"] == 1


def test_a1_all_prices_missing_preserves_first_order_and_rfm_population():
    january = "2020-01-01 00:00:00"
    february = "2020-02-01 00:00:00"
    final = run([
        session("first", "repeat", january), session("later", "repeat", february),
        session("missing", "unpriced", january), session("zero", "zero", january),
    ], [
        event("first", "purchase", january, category="first"),
        event("first", "purchase", january, category=None),
        event("later", "purchase", february, category="later", price="8"),
        event("missing", "purchase", january, category="missing"),
        event("zero", "purchase", january, category="zero", price="0"),
    ])["final"]
    assert final["orders"]["order_count"] == 4
    assert final["orders"]["observed_new_buyers"] == 3
    assert final["cohort_retention"] == [{
        "cohort_month": date(2020, 1, 1), "activity_month": date(2020, 2, 1),
        "elapsed_month": 1,
        "retention_rate": {
            "numerator": 1, "denominator": 3, "value": 1 / 3, "status": "CALCULATED",
        },
    }]
    assert final["first_purchase_category"] == [
        {"category_id": "zero", "category_key": "zero", "category_id_missing": False, "buyers": 1},
    ]
    assert final["rfm_population"] == {"buyers": 3, "nonbuyers": 0, "buyers_without_known_price": 1}
    assert [
        (row["metric"], row["metric_value"], row["score"], row["buyers"])
        for row in final["rfm_scores"]
    ] == [
        ("F", 1, 1, 2), ("F", 2, 5, 1),
        ("M", 0, 1, 1), ("M", 8, 5, 1), ("M", None, None, 1),
        ("R", 29, 5, 1), ("R", 60, 1, 2),
    ]
    diagnostics = final["first_purchase_category_diagnostics"]
    assert diagnostics["pending_buyers"] == diagnostics["all_prices_missing_buyers"] == 2
    assert diagnostics["missing_category_id_purchase_rows"] == 1
    assert diagnostics["missing_category_id_known_price_rows"] == 0
    assert diagnostics["missing_category_id_known_price_sum"] is None
    assert diagnostics["compared_buyers"] == 1


def test_a1_r2_missing_group_respects_final_and_sensitivity_scopes():
    when = "2020-01-01 00:00:00"
    result = run([
        session("missing", "missing"), session("provided", "provided"),
        session("open", "open", state="open"),
    ], [
        event("missing", "purchase", when, category="known", price="10"),
        event("missing", "purchase", when, category=None, price="1"),
        event("provided", "purchase", when, category="known", price="2"),
        event("open", "purchase", when, category=None, price="1"),
    ])
    known = {"category_id": "known", "category_key": "known",
             "category_id_missing": False, "buyers": 2}
    missing = {"category_id": None, "category_key": "__missing_category_id__",
               "category_id_missing": True, "buyers": 1}
    for scope, expected, missing_rows in (
        ("final", [known], 1),
        ("sensitivity", [known, missing], 2),
    ):
        report = result[scope]
        assert report["first_purchase_category"] == expected
        diagnostics = report["first_purchase_category_diagnostics"]
        assert diagnostics["pending_buyers"] == diagnostics["all_prices_missing_buyers"] == 0
        assert diagnostics["missing_category_id_purchase_rows"] == missing_rows
        assert diagnostics["missing_category_id_known_price_rows"] == missing_rows
        assert diagnostics["missing_category_id_known_price_sum"] == Decimal(missing_rows)
        assert diagnostics["compared_buyers"] == report["orders"]["observed_new_buyers"]


def test_a1_empty_first_category_audit_has_no_observed_price_total():
    result = run([], [])
    for scope in ("final", "sensitivity"):
        assert result[scope]["first_purchase_category_diagnostics"] == {
            "compared_buyers": 0,
            "pending_buyers": 0,
            "all_prices_missing_buyers": 0,
            "missing_category_id_purchase_rows": 0,
            "missing_category_id_known_price_rows": 0,
            "missing_category_id_known_price_sum": None,
            "rule_version": result["rule_version"],
        }


def test_a1_r2_code_observations_keep_id_groups_and_preserve_conflicts():
    when = "2020-01-01 00:00:00"
    first = run([session("a", "u"), session("b", "v")], [
        event("a", "purchase", when, category="id-a", price="1") + (None,),
        event("a", "purchase", when, category="id-a", price="1") + ("observed-x",),
        event("a", "purchase", when, category="id-a", price="1") + ("observed-y",),
        event("a", "purchase", when, category="id-b", price="4") + (None,),
        event("b", "purchase", when, category="id-a", price="1"),
        event("b", "view", when, category="id-a") + ("view-only",),
    ])["final"]
    assert first["first_purchase_category_code_observations"] == [
        {"category_key": "id-a", "category_id_missing": False, "category_code": "observed-x",
         "category_code_display": "observed-x", "purchase_rows": 1},
        {"category_key": "id-a", "category_id_missing": False, "category_code": "observed-y",
         "category_code_display": "observed-y", "purchase_rows": 1},
        {"category_key": "id-a", "category_id_missing": False, "category_code": None,
         "category_code_display": "unknown", "purchase_rows": 2},
        {"category_key": "id-b", "category_id_missing": False, "category_code": None,
         "category_code_display": "unknown", "purchase_rows": 1},
    ]
    assert first["first_purchase_category"] == [
        {"category_id": "id-a", "category_key": "id-a", "category_id_missing": False, "buyers": 1},
        {"category_id": "id-b", "category_key": "id-b", "category_id_missing": False, "buyers": 1},
    ]


def test_a1_r2_equal_amount_prefers_known_id_then_lexical():
    when = "2020-01-01 00:00:00"
    first = run([session("first", "u")], [
        event("first", "purchase", when, category="z", price="5"),
        event("first", "purchase", when, category=None, price="5"),
        event("first", "purchase", when, category="a", price="5"),
    ])["final"]
    assert [row["category_id"] for row in first["first_purchase_category"]] == ["a"]
    assert first["first_purchase_category"] == [
        {"category_id": "a", "category_key": "a", "category_id_missing": False, "buyers": 1},
    ]


def test_a1_r2_larger_missing_id_total_wins_and_reports_only_first_purchases():
    january = "2020-01-01 00:00:00"
    february = "2020-02-01 00:00:00"
    first = run([session("first", "u"), session("repeat", "u", february)], [
        event("first", "purchase", january, category="ordinary", price="5"),
        event("first", "purchase", january, category=None, price="3"),
        event("first", "purchase", january, category=None, price="4"),
        event("first", "purchase", january, category=None),
        event("first", "view", january, category=None, price="500"),
        event("first", "purchase", january, category=None, price="90", quarantined=True),
        event("repeat", "purchase", february, category=None, price="100"),
    ])["final"]
    assert first["first_purchase_category"] == [
        {"category_id": None, "category_key": "__missing_category_id__",
         "category_id_missing": True, "buyers": 1},
    ]
    diagnostics = first["first_purchase_category_diagnostics"]
    assert diagnostics["missing_category_id_purchase_rows"] == 3
    assert diagnostics["missing_category_id_known_price_rows"] == 2
    assert diagnostics["missing_category_id_known_price_sum"] == Decimal("7")
    assert diagnostics["compared_buyers"] == 1
    assert diagnostics["pending_buyers"] == 0
    assert first["category_reach"] == [{
        "category_id": "ordinary", "view_pairs": 0, "cart_pairs": 0, "purchase_pairs": 1,
        "view_session_purchase_rate": {
            "numerator": 0, "denominator": 0, "status": "PENDING_ZERO_DENOMINATOR",
        },
    }]


def test_a1_r2_all_null_first_order_cannot_promote_later_priced_order():
    january = "2020-01-01 00:00:00"
    february = "2020-02-01 00:00:00"
    first = run([session("first", "u"), session("repeat", "u", february)], [
        event("first", "purchase", january, category=None),
        event("first", "purchase", january, category="a"),
        event("repeat", "purchase", february, category="later", price="100"),
    ])["final"]
    assert first["first_purchase_category"] == []
    assert first["orders"]["order_count"] == 2
    assert first["orders"]["observed_new_buyers"] == 1
    assert first["cohort_retention"][0]["cohort_month"] == date(2020, 1, 1)
    diagnostics = first["first_purchase_category_diagnostics"]
    assert diagnostics["all_prices_missing_buyers"] == diagnostics["pending_buyers"] == 1
    assert diagnostics["compared_buyers"] == 0
    assert diagnostics["missing_category_id_purchase_rows"] == 1
    assert diagnostics["missing_category_id_known_price_rows"] == 0
    assert diagnostics["missing_category_id_known_price_sum"] is None


def test_a1_r2_rejects_reserved_literal_as_supplied_id():
    from duckdb import ConstraintException

    when = "2020-01-01 00:00:00"
    with pytest.raises(ConstraintException, match="first_purchase_missing_category_key"):
        run([session("first", "u")], [
            event("first", "purchase", when, category=None, price="1"),
            event("first", "purchase", when, category="__missing_category_id__", price="2"),
        ])


def test_a1_r2_version_is_bound_to_reviewed_decision():
    result = run([], [])
    assert result["rule_version"] == "metrics-definition-v1-draft-a1-r2-b0d0b4c7-candidate"
    assert result["rule_audit"] == {
        "design_status": "DESIGN_PASS",
        "decision_document": "ALF-S1-METRICS-A1 r2",
        "decision_sha256": "b0d0b4c7410504532fcaa08c408a45cece8a5adc611b03547caed1d4abb85f8f",
        "verdict_sha256": "848efdb66006ec4668c22e98b8c80f6980ef8d0222b28e60d57282c986ad1886",
        "first_purchase_category_key_scope": "FIRST_ORDER_PURCHASE_FIXTURE",
        "rfm_all_prices_missing_group": "M 미정",
    }
    for scope in ("final", "sensitivity"):
        assert result[scope]["first_purchase_category_diagnostics"]["rule_version"] == result["rule_version"]

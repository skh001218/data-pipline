from datetime import UTC, date, datetime, timedelta, timezone

import pytest

from serving.realtime_query import METRICS, MenuSelection, query_menu

START = datetime(2024, 1, 1, tzinfo=UTC)
END = START + timedelta(minutes=5)
START_MS = 1704067200000
EVENTS = "rt.events_1m"
REVENUE = "rt.revenue_1m"
ACTIVE = "rt.active_users_5m"
TOP = "rt.top_products_5m"


def row(**changes):
    return {
        "window_start": str(START_MS),
        "window_end": str(START_MS + 60_000),
        "dimension": "purchase",
        "revision": "7",
        "result": '{"count":2}',
        "status": "provisional",
        "updated_at": str(START_MS + 1250),
        "job_version": "r3-v1",
        **changes,
    }


@pytest.mark.parametrize(("metric", "window", "dimension", "result"), [
    (EVENTS, 1, "event_type", '{"count":2}'),
    (REVENUE, 1, "category_top", '{"purchase_count":2,"revenue":"12.30"}'),
    (ACTIVE, 5, None, '{"count":2}'),
    (TOP, 5, None, '{"products":[{"product_id":21,"purchase_count":2}]}'),
])
def test_menu_uses_fixed_query_and_returns_provisional_metadata(metric, window, dimension, result):
    def fetch(sql, params, timeout):
        assert f"FROM {metric}\n" in sql
        assert "{start_ms:UInt64}" in sql
        assert "window_start < {end_ms:UInt64}" in sql
        assert "status = 'provisional'" in sql
        assert "ORDER BY window_start, dimension" in sql
        assert "LIMIT 1000" in sql
        assert "max_result_rows = 1000" in sql
        assert "max_execution_time = 10" in sql
        assert "timeout_before_checking_execution_speed = 0" in sql
        assert params == {"start_ms": START_MS, "end_ms": START_MS + 300_000}
        assert timeout == 10
        return [
            row(window_end=START_MS + window * 60_000, dimension="fixture", result=result),
            row(window_end=START_MS + window * 60_000, dimension="second", result=result,
                updated_at=START_MS + 500),
        ]

    response = query_menu(MenuSelection(metric, START, END, window), fetch=fetch)
    assert set(METRICS) == {EVENTS, REVENUE, ACTIVE, TOP}
    assert response["metric"] == metric
    assert response["definition"] == METRICS[metric].definition
    assert response["unit"] == METRICS[metric].unit
    assert response["source"] == "ClickHouse 실시간 마트"
    assert response["status"] == "provisional"
    assert response["status_label"] == "잠정"
    assert response["data_as_of"] == "2024-01-01T00:00:01.250Z"
    assert response["window_minutes"] == window
    assert response["dimension"] == dimension
    assert response["row_limit_reached"] is False
    first = response["rows"][0]
    assert first["window_start"] == "2024-01-01T00:00:00.000Z"
    assert first["window_end"] == f"2024-01-01T00:0{window}:00.000Z"
    assert first["dimension_value"] == ("fixture" if dimension else None)
    assert first["revision"] == 7
    assert first["job_version"] == "r3-v1"
    if metric == REVENUE:
        assert first["result"] == {"purchase_count": 2, "revenue": "12.30"}
    elif metric == TOP:
        assert first["result"] == {"products": [{"product_id": 21, "purchase_count": 2}]}
    else:
        assert first["result"] == {"count": 2}


@pytest.mark.parametrize(("metric", "dimension", "value"), [
    (EVENTS, "event_type", "remove_from_cart"),
    (REVENUE, "category_top", ""),
    (REVENUE, "category_top", "x' OR 1=1 --\\한글"),
])
def test_dimension_values_are_bound_as_strings(metric, dimension, value):
    def fetch(sql, params, timeout):
        assert "AND dimension = {dimension_value:String}" in sql
        assert params["dimension_value"] == value
        if value:
            assert value not in sql
        return []

    response = query_menu(MenuSelection(metric, START, END, 1, dimension, value), fetch=fetch)
    assert response["rows"] == []
    assert response["data_as_of"] is None
    assert response["status_label"] == "잠정"


def test_utc_date_midnight_and_offset_timestamp_form_half_open_range():
    local_zone = timezone(timedelta(hours=9))

    def fetch(sql, params, timeout):
        assert params == {"start_ms": START_MS, "end_ms": START_MS + 86_400_000}
        return []

    selection = MenuSelection(EVENTS, date(2024, 1, 1), datetime(2024, 1, 2, 9, tzinfo=local_zone), 1)
    response = query_menu(selection, fetch=fetch)
    assert response["start"] == "2024-01-01T00:00:00.000Z"
    assert response["end"] == "2024-01-02T00:00:00.000Z"


@pytest.mark.parametrize("changes", [
    {"metric": "rt.window_revisions"},
    {"metric": "rt.events_1m; SELECT 1"},
    {"metric": "events_1m"},
    {"metric": []},
    {"window_minutes": True},
    {"window_minutes": 5},
    {"dimension": "category_top", "dimension_value": "purchase"},
    {"dimension": "event_type", "dimension_value": "purchase'"},
    {"dimension": "event_type"},
    {"dimension_value": "purchase"},
    {"metric": ACTIVE, "window_minutes": 5, "dimension": "event_type", "dimension_value": "view"},
    {"metric": TOP, "window_minutes": 5, "dimension": "product_id", "dimension_value": "21"},
    {"metric": REVENUE, "dimension": "category_top", "dimension_value": "a" * 129},
    {"metric": REVENUE, "dimension": "category_top", "dimension_value": "a\x00"},
    {"metric": REVENUE, "dimension": "category_top", "dimension_value": "\ud800"},
    {"start": "2024-01-01"},
    {"start": START.replace(tzinfo=None)},
    {"start": START + timedelta(microseconds=1)},
    {"start": date(1969, 12, 31)},
    {"end": START},
    {"end": START - timedelta(minutes=1)},
    {"end": START + timedelta(days=1, minutes=1)},
    {"metric": ACTIVE, "window_minutes": 5, "end": START + timedelta(minutes=1)},
])
def test_invalid_selection_fails_before_fetch(changes):
    def fetch(*args):
        pytest.fail("invalid menu selection reached the fetch boundary")

    options = dict(metric=EVENTS, start=START, end=END, window_minutes=1)
    with pytest.raises(ValueError):
        query_menu(MenuSelection(**(options | changes)), fetch=fetch)


def test_row_cap_is_exposed_and_excess_fetch_fails():
    selection = MenuSelection(EVENTS, START, END, 1)
    rows = [row()] * 1000
    response = query_menu(selection, fetch=lambda *_: iter(rows))
    assert len(response["rows"]) == 1000
    assert response["row_limit_reached"] is True
    with pytest.raises(ValueError, match="row cap"):
        query_menu(selection, fetch=lambda *_: iter([*rows, row()]))


def test_non_provisional_fetch_result_fails_closed():
    with pytest.raises(ValueError, match="non-provisional"):
        query_menu(MenuSelection(EVENTS, START, END, 1), fetch=lambda *_: [row(status="final")])


def test_default_response_row_shape_remains_compatible_with_provisional_verifier():
    response = query_menu(MenuSelection(EVENTS, START, END, 1), fetch=lambda *_: [row()])
    assert set(response["rows"][0]) == {
        "window_start", "window_end", "dimension_value", "revision", "result", "updated_at", "job_version",
    }


def test_opt_in_queries_the_latest_view_and_reports_both_stored_statuses():
    current = [
        row(status="final", revision=10, result='{"count":9}', updated_at=START_MS + 60_000),
        row(window_start=START_MS + 60_000, window_end=START_MS + 120_000,
            status="provisional", revision=8, updated_at=START_MS + 61_000),
    ]

    def fetch(sql, params, timeout):
        assert "FROM rt.events_1m\n" in sql
        assert "status =" not in sql
        assert "AND dimension = {dimension_value:String}" in sql
        assert "ORDER BY window_start, dimension" in sql
        assert "LIMIT 1000" in sql and "max_execution_time = 10" in sql
        assert timeout == 10
        assert params == {"start_ms": START_MS, "end_ms": START_MS + 300_000, "dimension_value": "purchase"}
        return current

    selection = MenuSelection(EVENTS, START, END, 1, "event_type", "purchase")
    response = query_menu(selection, fetch=fetch, include_final=True)
    assert [item["status"] for item in response["rows"]] == ["final", "provisional"]
    assert [item["status_label"] for item in response["rows"]] == ["확정", "잠정"]
    assert [item["revision"] for item in response["rows"]] == [10, 8]
    assert [item["result"]["count"] for item in response["rows"]] == [9, 2]
    assert response["rows"][0]["updated_at"] == "2024-01-01T00:01:00.000Z"
    assert response["status"] == "mixed"
    assert response["status_label"] == "잠정·확정"
    assert response["data_as_of"] == "2024-01-01T00:01:01.000Z"


@pytest.mark.parametrize(("rows", "status", "label"), [
    ([], None, None),
    ([row()], "provisional", "잠정"),
    ([row(status="final")], "final", "확정"),
])
def test_opt_in_summarizes_only_statuses_found_in_data(rows, status, label):
    response = query_menu(MenuSelection(EVENTS, START, END, 1), fetch=lambda *_: rows, include_final=True)
    assert response["status"] == status
    assert response["status_label"] == label
    if not rows:
        assert response["data_as_of"] is None


def test_opt_in_rejects_unknown_status():
    with pytest.raises(ValueError, match="unknown realtime status"):
        query_menu(
            MenuSelection(EVENTS, START, END, 1), fetch=lambda *_: [row(status="pending")],
            include_final=True,
        )

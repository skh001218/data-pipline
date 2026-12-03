"""Pinned batch mart data, structure, and receipt coverage."""

from datetime import date
import json
from unittest.mock import MagicMock

import psycopg
import pytest

from db_explorer.mart_catalog import B5_SERVING_RELATION, BatchMartCatalog
from db_explorer.pg_catalog import CatalogRequestError
from test_db_explorer_mart_catalog import _MART, _canonical, _sha, pg_fixture


def test_overview_metadata_matches_pinned_model(pg_fixture):
    admin, catalog, _, model, *_ = pg_fixture
    definition = json.loads(model)["marts"][0]
    result = catalog.overview("b5", _MART)
    assert result["mart"]["model_config_sha256"] == _sha(model)
    assert [result["grain"]] == definition["grains"]
    assert result["measures"] == definition["measures"]
    assert result["dimensions"] == []
    assert result["description"] is None
    assert result["missing_fields"] == ("description",)
    for field in ("grain", "measures", "dimensions", "description"):
        assert catalog.overview("custom", "custom-mart")[field] is None

    admin.execute("UPDATE ctl.source_registry SET model_config_sha256 = 'changed' WHERE binding_id = 'b5'")
    try:
        result = catalog.overview("b5", _MART)
        assert result["grain"] is None
        assert result["row_count"]["reason"] == "serving_relation_unregistered"
        assert catalog.structure("b5", _MART, masked_columns=())["reason"] == "serving_relation_unregistered"
    finally:
        admin.execute("UPDATE ctl.source_registry SET model_config_sha256 = %s WHERE binding_id = 'b5'",
                      (_sha(model),))


def test_structure_and_data_match_direct_serving_reads(pg_fixture):
    admin, catalog, *_ = pg_fixture
    masked = ("amount_minor_sum",)
    structure = catalog.structure("b5", _MART, masked_columns=masked)
    assert structure["status"] == "ok"
    assert structure["relation"] == dict(zip(("schema", "name"), B5_SERVING_RELATION))
    want = admin.execute("""
        SELECT column_name, data_type, is_nullable = 'YES'
        FROM information_schema.columns WHERE table_schema = 'b5_fixture' AND table_name = 'gold'
        ORDER BY ordinal_position
    """).fetchall()
    assert [(col["name"], col["type"], col["nullable"]) for col in structure["columns"]] == want
    assert [col["role"] for col in structure["columns"]] == ["time", "measure", "measure"]
    assert [col["masked"] for col in structure["columns"]] == [False, False, True]
    assert structure["columns"][-1]["description"] is None

    want = admin.execute("SELECT event_day, event_count FROM b5_fixture.gold "
                         "WHERE event_count = 42 ORDER BY event_day DESC").fetchall()
    result = catalog.preview("b5", _MART, masked_columns=masked, sort_by="event_day",
                             descending=True, filters={"event_count": "42"})
    assert result == {"status": "ok", "columns": ["event_day", "event_count", "amount_minor_sum"],
                      "masked_columns": ["amount_minor_sum"], "limit": 20,
                      "has_more": False, "limit_reached": False,
                      "rows": [{"event_day": day, "event_count": count, "amount_minor_sum": None}
                               for day, count in want]}
    empty = catalog.preview("b5", _MART, masked_columns=(), filters={"event_count": "1' OR '1'='1"})
    assert empty["status"] == "ok"
    assert empty["rows"] == []


def test_preview_caps_and_unavailable_publications(pg_fixture):
    admin, catalog, *_ = pg_fixture
    admin.execute("""
        INSERT INTO b5_fixture.gold
        SELECT date '2026-01-01' + n, 7, 9 FROM generate_series(0, 200) AS g(n)
    """)
    try:
        for requested, expected in ((20, 20), (200, 200), (1000, 200)):
            page = catalog.preview("b5", _MART, masked_columns=(), limit=requested,
                                   sort_by="event_day", descending=True)
            assert (page["limit"], len(page["rows"]), page["has_more"], page["limit_reached"]) == (
                expected, expected, True, True
            )
            assert page["rows"][0]["event_day"] == date(2026, 12, 2)
    finally:
        admin.execute("DELETE FROM b5_fixture.gold WHERE event_day < date '2026-12-01'")

    ordered = catalog.preview("b5", _MART, masked_columns=(), sort_by="event_day")
    assert [row["event_day"] for row in ordered["rows"]] == [date(2026, 12, 1), date(2026, 12, 2)]
    clamped = catalog.preview("b5", _MART, masked_columns=(), limit=201)
    assert clamped["limit_reached"] and not clamped["has_more"]
    for read in (catalog.preview, catalog.structure):
        assert read("missing", _MART, masked_columns=()) == {"status": "missing"}
        assert read("custom", "custom-mart", masked_columns=()) == {"status": "missing", "reason": "unpublished"}
    admin.execute("ALTER TABLE b5_fixture.gold ADD COLUMN unexpected text")
    try:
        assert catalog.preview("b5", _MART, masked_columns=()) == {
            "status": "unavailable", "reason": "serving_structure_mismatch"
        }
    finally:
        admin.execute("ALTER TABLE b5_fixture.gold DROP COLUMN unexpected")
    admin.execute("UPDATE b5_fixture.refresh_head SET version = 'different'")
    try:
        for read in (catalog.preview, catalog.structure):
            assert read("b5", _MART, masked_columns=()) == {
                "status": "unavailable", "reason": "publication_head_mismatch"
            }
    finally:
        admin.execute("UPDATE b5_fixture.refresh_head SET version = "
                      "(SELECT published_version FROM ctl.mart_registry WHERE binding_id = 'b5')")


@pytest.mark.parametrize(("options", "reason"), [
    ({"limit": True}, "invalid_limit"),
    ({"limit": 0}, "invalid_limit"),
    ({"sort_by": "event_count"}, "invalid_sort"),
    ({"sort_by": "event_day DESC"}, "invalid_sort"),
    ({"filters": {"event_count": "42"}}, "invalid_filter"),
    ({"filters": {"event_day": "a\x00b"}}, "invalid_filter"),
    ({"filters": {"event_day) OR true": "x"}}, "invalid_filter"),
    ({"masked_columns": {"unknown"}}, "invalid_mask"),
])
def test_preview_rejects_invalid_and_masked_operations_before_sql(options, reason):
    connection = MagicMock(spec=psycopg.Connection)
    catalog = BatchMartCatalog(connection)
    args = {"masked_columns": {"event_count"}, **options}
    with pytest.raises(CatalogRequestError, match=f"^{reason}$"):
        catalog.preview("b5", _MART, **args)
    connection.cursor.assert_not_called()


def test_history_uses_recorded_scope_and_verdict_without_inventing_checks(pg_fixture):
    admin, catalog, *_ = pg_fixture
    runs = catalog.refresh_history("b5", _MART)["runs"]
    want = admin.execute("""
        SELECT affected_days, pending_keys, quality_passed, publish_ref IS NOT NULL
        FROM ctl.refresh_run r JOIN ctl.capture_run c USING (binding_id, generation)
        WHERE binding_id = 'b5' ORDER BY committed_at DESC
    """).fetchall()
    assert [(run["affected_days"], run["pending_keys"], run["quality_passed"], run["published"])
            for run in runs] == want
    for run in runs:
        assert all(run[field] is None for field in ("started_at", "ended_at", "processed_rows", "lag"))
        assert run["data_interval"] == {"status": "missing", "reason": "data_interval_not_recorded"}
    quality = catalog.quality("b5", _MART)["runs"]
    assert [item["passed"] for item in quality] == [False, True]
    assert quality[0]["recorded_reason"] == "projected_gold_mismatch"
    assert all(item["individual_checks"] is None for item in quality)


def test_refresh_uses_verified_silver_context_for_interval_only():
    context = {"dag_id": "batch_refresh", "run_id": "run", "input_version": "pinned",
               "start": "2026-12-01T00:00:00+00:00", "end": "2026-12-02T00:00:00+00:00"}
    body = _canonical({"context": context, "stage": "refresh_silver", "parent": "bronze",
                       "payload": {"silver_run": "run", "events": [["internal source row"]]}})
    ref = _sha(body)
    row = {"exclusive_history": True, "generation": _sha(_canonical(context)), "bronze_ref": "bronze",
           "silver_run": "run", "silver_ref": ref, "quality_ref": None, "quality_passed": None,
           "publish_ref": None}
    connection = MagicMock(spec=psycopg.Connection)
    cursor = connection.cursor.return_value.__enter__.return_value
    catalog = BatchMartCatalog(connection)

    cursor.fetchall.side_effect = [[dict(row)], [{"ref": ref, "body": body.decode()}]]
    recorded = catalog.refresh_history("b5", _MART)["runs"][0]
    assert recorded["data_interval"] == {"status": "ok", "start": context["start"], "end": context["end"]}
    assert recorded["started_at"] is recorded["ended_at"] is None
    assert "internal source row" not in str(recorded)

    cursor.fetchall.side_effect = [[dict(row)], [{"ref": ref, "body": body.decode() + " "}]]
    assert catalog.refresh_history("b5", _MART)["runs"][0]["data_interval"] == {
        "status": "unavailable", "reason": "silver_receipt_integrity"
    }

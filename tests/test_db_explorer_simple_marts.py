"""Simple and expert mart reads against disposable PostgreSQL and ClickHouse."""
from contextlib import closing
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from db_explorer import clickhouse
from db_explorer.admission import Rejected
from db_explorer.catalog_read import build_reader
from db_explorer.targets import TargetRegistry
from test_db_explorer_mart_catalog import _MART, _ROOT, _container, _docker, _wait_for, pg_fixture


def _reader(engine, port, table, masked):
    schema, name = table.split(".")
    registry = TargetRegistry([dict(
        id="mart", name="Fixture", tab="mart", engine=engine, host="127.0.0.1",
        port=port, database="rt" if engine == "clickhouse" else "postgres", tls="disable",
    )])
    mask = [dict(connection="mart", schema=schema, table=name, columns=masked)]
    return registry.resolve("mart"), build_reader(registry, mask)


@pytest.fixture
def batch_page(pg_fixture):
    admin, catalog, *_ = pg_fixture
    target, read = _reader("postgresql", admin.info.port, "b5_fixture.gold", ["amount_minor_sum"])
    handle = SimpleNamespace(connection=catalog._connection)

    def page(op="batch.simple_preview", **options):
        args = {"binding_id": "b5", "mart_id": _MART, "offset": 0, "search": "", **options}
        return read(target, handle, op, args)

    return admin, page


def test_batch_publication_status_matches_the_ctl_published_run(batch_page):
    admin, page = batch_page
    published = admin.execute("""
        SELECT r.generation, r.published_at, r.quality_passed, r.quality_ref
        FROM ctl.mart_registry m JOIN ctl.refresh_run r
          ON (m.binding_id, m.published_generation, m.published_version) =
             (r.binding_id, r.generation, r.candidate_ref)
        WHERE m.binding_id = 'b5' AND m.mart_id = %s
    """, (_MART,)).fetchone()
    assert admin.execute("""
        SELECT r.quality_passed FROM ctl.refresh_run r JOIN ctl.capture_run c
          USING (binding_id, generation) WHERE r.binding_id = 'b5'
          ORDER BY c.committed_at DESC LIMIT 1
    """).fetchone() == (False,)
    assert page()["publication"] == dict(zip(
        ("generation", "published_at", "quality_passed", "quality_ref"), published,
    ))
    assert page(binding_id="custom", mart_id="custom-mart")["publication"] == dict.fromkeys(
        ("generation", "published_at", "quality_passed", "quality_ref"),
    )
    assert page(binding_id="missing") == {"status": "missing"}


def test_batch_pages_sort_and_search_the_whole_publication(batch_page):
    admin, page = batch_page
    admin.execute("""
        INSERT INTO b5_fixture.gold
        SELECT date '2026-01-01' + n, 7, 97531 FROM generate_series(0, 44) AS g(n)
    """)
    try:
        admin.execute("ANALYZE b5_fixture.gold")
        first = page(sort_by="event_count")
        assert first["estimated_rows"] == 47
        second = page(offset=20, sort_by="event_count")
        assert len(first["rows"]) == len(second["rows"]) == 20
        assert first["has_more"] and second["has_more"]
        expected = admin.execute("""
            SELECT event_day, event_count FROM b5_fixture.gold ORDER BY event_count, event_day
        """).fetchall()
        assert [(row["event_day"], row["event_count"]) for row in first["rows"] + second["rows"]] == expected[:40]
        found = page(offset=20, search="2026-01", sort_by="event_day", descending=True)
        assert found["estimated_rows"] is None
        assert [row["event_day"].day for row in found["rows"]] == list(range(11, 0, -1))
        assert not found["has_more"]
        assert all(row["amount_minor_sum"] is None for row in first["rows"] + found["rows"])
        for literal in ("97531", "%", "_", "'"):
            assert page(search=literal)["rows"] == []
        expert = page("batch.preview", offset=2, limit=3, search="7", filters={"event_count": "7"})
        assert len(expert["rows"]) == 3 and expert["has_more"]
    finally:
        admin.execute("DELETE FROM b5_fixture.gold WHERE event_day < date '2026-12-01'")
        admin.execute("ANALYZE b5_fixture.gold")


@pytest.mark.parametrize(("options", "reason"), [
    ({"offset": -1}, "invalid_request"), ({"offset": True}, "invalid_request"),
    ({"search": "a" * 257}, "invalid_request"), ({"search": None}, "invalid_request"),
    ({"sort_by": "amount_minor_sum"}, "invalid_sort"), ({"descending": 1}, "invalid_sort"),
    ({"limit": 200}, "invalid_request"), ({"filters": {}}, "invalid_request"),
    ({"masked_columns": []}, "invalid_request"), ({"sql": ""}, "invalid_request"),
])
def test_simple_batch_rejects_invalid_arguments(batch_page, options, reason):
    _, page = batch_page
    with pytest.raises(Rejected, match=f"^{reason}$"):
        page(**options)


def test_realtime_preview_and_status_match_the_winning_view_rows():
    password, reader = uuid4().hex, uuid4().hex
    with _container(
        "clickhouse/clickhouse-server:25.3", 8123, "-e", "CLICKHOUSE_USER=fixture_admin",
        "-e", f"CLICKHOUSE_PASSWORD={password}", "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
    ) as (name, port):
        def admin(query, *, check=True):
            return _docker("exec", name, "clickhouse-client", "--user", "fixture_admin",
                           "--password", password, "--multiquery", "--query", query, check=check)

        _wait_for(lambda: admin("SELECT 1", check=False))
        admin((_ROOT / "realtime/clickhouse.sql").read_text() + f"""
            CREATE USER fixture_reader IDENTIFIED WITH sha256_password BY '{reader}' SETTINGS readonly=2;
            GRANT SELECT ON rt.* TO fixture_reader;
            INSERT INTO rt.window_revisions
            SELECT 'events_1m', (number + 1) * 60000, (number + 2) * 60000, 'Tap_%',
                   1, 'masked', 'provisional', (number + 2) * 60000, 'fixture'
            FROM numbers(24);
            INSERT INTO rt.window_revisions VALUES
            ('events_1m', 1440000, 1500000, 'Tap_%', 2, 'masked', 'final', 1500001, 'fixture');
        """)
        mart = "rt.events_1m"
        target, read = _reader("clickhouse", port, mart, ["result"])
        with closing(clickhouse.connect(target, "fixture_reader", reader)) as handle:
            args = {"name": mart, "sort_by": "window_start", "descending": True}
            first = read(target, handle, "rt.preview", {**args, "search": "tAP_%"})
            last = read(target, handle, "rt.preview", {**args, "offset": 20})
            expected = [json.loads(line) for line in admin(
                "SELECT window_start, status FROM rt.events_1m ORDER BY window_start DESC FORMAT JSONEachRow"
            ).stdout.splitlines()]
            assert first["has_more"] and not last["has_more"]
            assert len(first["rows"]) == 20 and len(last["rows"]) == 4
            for row, direct in zip(first["rows"] + last["rows"], expected, strict=True):
                assert {key: row[key] for key in direct} == direct
                assert row["result"] is None
            assert read(target, handle, "rt.preview", {**args, "search": "masked"})["rows"] == []
            final = read(target, handle, "rt.preview", {**args, "filters": {"status": "final"}})
            assert [row["status"] for row in final["rows"]] == ["final"]
            status = read(target, handle, "rt.latest", {"name": mart})
            assert status["latest_window_start"] == int(expected[0]["window_start"])
            assert [row["status"] for row in status["latest"]] == ["final"]
            assert read(target, handle, "rt.preview", {"name": "rt.window_revisions"})["status"] == "missing"
            for options in ({"sort_by": "result"}, {"filters": {"result": "masked"}}):
                with pytest.raises(Rejected):
                    read(target, handle, "rt.preview", {"name": mart, **options})

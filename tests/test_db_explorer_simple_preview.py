"""Exercise the simple-preview operation on the socket-only PostgreSQL fixture."""

from types import SimpleNamespace

import pytest

from db_explorer.admission import Rejected
from db_explorer.catalog_read import build_reader
from db_explorer.targets import TargetRegistry
from test_db_explorer_pg_catalog import _id, reader, server


@pytest.fixture
def read_page(reader):
    registry = TargetRegistry([
        dict(id="ops", tab="operational", name="OPS", engine="postgresql",
             database="postgres", host="fixture", port=5432, tls="disable"),
    ])
    read = build_reader(registry, [
        dict(connection="ops", schema="Other", table='Line"Item', columns=["Secret Value"]),
        dict(connection="ops", schema="Other", table="domain_rows", columns=["field"]),
    ])
    target = registry.resolve("ops")
    handle = SimpleNamespace(connection=reader)
    line = _id(reader, "Other", "tables", 'Line"Item')

    def page(**options):
        args = {"object_id": line, "offset": 0, "search": "", **options}
        return read(target, handle, "pg.simple_preview", args)

    return page


@pytest.mark.parametrize("sort_options", [{}, {"sort_by": "Parent Ref"}, {"sort_by": "id"}])
def test_pages_are_bounded_and_deterministic(read_page, sort_options):
    first = read_page(**sort_options)
    second = read_page(offset=20, **sort_options)
    assert read_page(**sort_options) == first
    assert read_page(offset=20, **sort_options) == second
    assert len(first["rows"]) == len(second["rows"]) == first["limit"] == second["limit"] == 20
    first_ids = {row["id"] for row in first["rows"]}
    assert first_ids.isdisjoint(row["id"] for row in second["rows"])
    assert first["offset"] == 0 and second["offset"] == 20
    assert all(page["has_more"] and page["limit_reached"] for page in (first, second))


def test_sort_and_last_page(read_page):
    page = read_page(offset=240, sort_by="id", descending=True)
    assert page == {
        "columns": ["id", "Parent Ref", "Secret Value", "select"],
        "masked_columns": ["Secret Value"],
        "rows": [
            {"id": i, "Parent Ref": 1, "Secret Value": None, "select": "value" if i > 1 else "quoted ' value"}
            for i in range(10, 0, -1)
        ],
        "limit": 20, "has_more": False, "limit_reached": False, "offset": 240,
    }
    assert read_page(offset=250)["rows"] == []


def test_search_is_literal_and_applied_before_paging(read_page):
    match = read_page(search="QuOtEd '", sort_by="select")
    assert [row["id"] for row in match["rows"]] == [1]
    assert not match["has_more"]
    assert [row["id"] for row in read_page(search="VALUE", offset=20, sort_by="id")["rows"]] == list(range(21, 41))
    for search in ("%", "_", "' OR true --", "private-1"):
        result = read_page(search=search)
        assert result["rows"] == [] and not result["has_more"]


def test_all_masked_rows_cannot_match_search(reader, read_page):
    domain = _id(reader, "Other", "tables", "domain_rows")
    assert read_page(object_id=domain)["rows"] == [{"field": None}]
    assert read_page(object_id=domain, search="private-domain")["rows"] == []


@pytest.mark.parametrize(("options", "reason"), [
    ({"offset": -1}, "invalid_request"),
    ({"offset": True}, "invalid_request"),
    ({"offset": 1.0}, "invalid_request"),
    ({"offset": 2**63}, "invalid_request"),
    ({"search": None}, "invalid_request"),
    ({"search": "a" * 257}, "invalid_request"),
    ({"search": "\x00"}, "invalid_request"),
    ({"limit": 100}, "invalid_request"),
    ({"filters": {}}, "invalid_request"),
    ({"sql": "SELECT 1"}, "invalid_request"),
    ({"masked_columns": []}, "invalid_request"),
    ({"sort_by": "Secret Value"}, "invalid_sort"),
    ({"sort_by": "id DESC"}, "invalid_sort"),
    ({"descending": "true"}, "invalid_sort"),
    ({"object_id": "table:0"}, "invalid_object_id"),
])
def test_invalid_args_are_rejected(read_page, options, reason):
    with pytest.raises(Rejected, match=f"^{reason}$"):
        read_page(**options)


@pytest.mark.parametrize(("group", "name", "reason"), [
    ("views", "Plain View", "preview_unavailable"),
    ("views", "Unsafe View", "preview_unavailable"),
    ("views", "snapshot", "preview_unavailable"),
    ("functions", "fail_if_run", "preview_unavailable"),
    ("procedures", "p", "preview_unavailable"),
    (None, None, "preview_unavailable"),
    ("tables", "parted", "preview_unavailable"),
    ("tables", "policy_rows", "preview_unavailable"),
    ("tables", "restricted", "permission_denied"),
])
def test_ineligible_objects_are_rejected(reader, read_page, group, name, reason):
    object_id = _id(reader, "Other", group, name)
    with pytest.raises(Rejected, match=f"^{reason}$"):
        read_page(object_id=object_id)
    if group == "views":
        with pytest.raises(Rejected, match="^object_not_found$"):
            read_page(object_id=object_id.replace("view:", "table:", 1))

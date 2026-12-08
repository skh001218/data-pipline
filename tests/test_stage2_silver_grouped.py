import hashlib
import json
from decimal import Decimal

import pytest

from db_explorer import stage2_silver
from db_explorer.source_first_load import _write_silver
from db_explorer.stage2_source import FirstLoadArtifacts


@pytest.fixture
def grouped_silver(tmp_path):
    def build(*payloads):
        rows = [(number, "private-key", payload) for number, payload in enumerate(payloads, 1)]
        _write_silver(tmp_path, [rows], lambda *_: None)
        database = tmp_path / "silver.sqlite"
        artifacts = FirstLoadArtifacts(
            bronze_catalog_name="source_first_load",
            bronze_catalog=tmp_path / "catalog.sqlite",
            bronze_warehouse=tmp_path / "warehouse",
            bronze_identifier=("bronze", "relation_1"),
            silver_database=database,
            silver_table="relation_1",
        )
        receipt = {
            "expected_sha256": hashlib.sha256(database.read_bytes()).hexdigest(),
            "expected_source_count": len(rows),
            "expected_bronze_count": len(rows),
            "expected_silver_count": len(rows),
        }

        def read(columns, **overrides):
            return stage2_silver.read_stage2_silver_grouped(artifacts, columns=columns, **(receipt | overrides))

        return read

    return build


def test_grouped_projects_exact_selected_scalars_in_order(grouped_silver):
    amount = "12345678901234567890.0123456789012345678900"
    wide_integer = "9" * 5000
    read = grouped_silver(
        f'{{"amount":{amount},"Group name":" 0001 ","day":"2026-12-08","private":{{"id":1}}}}',
        f'{{"amount":{wide_integer},"Group name":null,"day":"2026-12-07","private":true}}',
        '{"amount":1,"Group name":"Cafe\u0301","day":"2026-12-08"}',
        '{"amount":null,"Group name":"","day":null}',
    )
    columns = ("day", "Group name", "amount")

    rows = read(columns)

    assert rows == (
        {"day": "2026-12-08", "Group name": " 0001 ", "amount": Decimal(amount)},
        {"day": "2026-12-07", "Group name": None, "amount": Decimal(wide_integer)},
        {"day": "2026-12-08", "Group name": "Cafe\u0301", "amount": 1},
        {"day": None, "Group name": "", "amount": None},
    )
    assert all(tuple(row) == columns for row in rows)
    assert rows[0]["amount"].as_tuple() == Decimal(amount).as_tuple()
    assert type(rows[2]["amount"]) is int


@pytest.mark.parametrize("payload", [
    '{"private":null}',
    '{"value":true}',
    '{"value":false}',
    '{"value":[]}',
    '{"value":{}}',
    '{"value":NaN}',
    '{"value":1,"value":2}',
])
def test_grouped_rejects_invalid_payloads(grouped_silver, payload):
    read = grouped_silver('{"value":null}', payload)

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read(("value",))


@pytest.mark.parametrize("columns", [(), ("value", "value"), "value", ["value"], ("",), ("a\x00b",), (False,)])
def test_grouped_rejects_invalid_projections_even_on_an_empty_table(grouped_silver, columns):
    read = grouped_silver()

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_projection_invalid$"):
        read(columns)


def test_grouped_enforces_projection_width(grouped_silver):
    columns = tuple(f"field_{index}" for index in range(stage2_silver._MAX_GROUPED_COLUMNS))
    row = dict.fromkeys(columns, None)
    read = grouped_silver(json.dumps(row))

    assert read(columns) == (row,)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_projection_invalid$"):
        read((*columns, "overflow"))


def test_grouped_accepts_an_attested_empty_table(grouped_silver):
    assert grouped_silver()(("value",)) == ()


@pytest.mark.parametrize(("override", "code"), [
    ({"expected_sha256": "0" * 64}, "silver_sha256_mismatch"),
    ({"expected_bronze_count": 2}, "silver_expected_counts_invalid"),
    (dict.fromkeys(("expected_source_count", "expected_bronze_count", "expected_silver_count"), 0),
     "silver_count_mismatch"),
    (dict.fromkeys(("expected_source_count", "expected_bronze_count", "expected_silver_count"),
                   stage2_silver._MAX_ROWS + 1), "silver_expected_counts_invalid"),
])
def test_grouped_enforces_receipt_and_row_count(grouped_silver, override, code):
    read = grouped_silver('{"value":1}')

    with pytest.raises(stage2_silver.Stage2SilverError, match=f"^{code}$"):
        read(("value",), **override)


def test_grouped_enforces_payload_byte_limit(grouped_silver, monkeypatch):
    payload = '{"value":1,"private":"ignored"}'
    read = grouped_silver(payload)
    monkeypatch.setattr(stage2_silver, "_MAX_ROW_BYTES", len(payload) - 1)

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read(("value",))

import hashlib
import sqlite3
from decimal import Decimal

import pytest

from db_explorer import stage2_silver
from db_explorer.source_first_load import _write_silver
from db_explorer.stage2_source import FirstLoadArtifacts


@pytest.fixture
def read_counts(tmp_path):
    def build(*payloads, row_numbers=None):
        numbers = range(1, len(payloads) + 1) if row_numbers is None else row_numbers
        rows = [(number, "private-key", payload) for number, payload in zip(numbers, payloads, strict=True)]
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
        digest = hashlib.sha256(database.read_bytes()).hexdigest()

        def read(*, count=len(rows), **overrides):
            options = {
                "expected_sha256": digest,
                "expected_source_count": count,
                "expected_bronze_count": count,
                "expected_silver_count": count,
                "day_column": "day",
                "distinct_columns": (),
            }
            return stage2_silver.read_stage2_silver_counts(artifacts, **(options | overrides))

        return read, database

    return build


def test_counts_project_exact_distinct_scalars_in_first_load_order(read_counts):
    amount = "12345678901234567890.0123456789012345678900"
    wide_integer = "9" * 5000
    read, _ = read_counts(
        f'{{"day":"2026-12-08","id":{amount},"label":" 0001 ","amount":42}}',
        f'{{"day":"2026-12-07","id":{wide_integer},"label":null,"amount":false}}',
        '{"day":"2026-12-08","id":1,"label":"Cafe\u0301"}',
    )

    rows = read(distinct_columns=("id", "label"))

    assert rows == (
        {"day": "2026-12-08", "id": Decimal(amount), "label": " 0001 "},
        {"day": "2026-12-07", "id": Decimal(wide_integer), "label": None},
        {"day": "2026-12-08", "id": 1, "label": "Cafe\u0301"},
    )
    assert rows[0]["id"].as_tuple() == Decimal(amount).as_tuple()
    assert type(rows[2]["id"]) is int


def test_count_star_needs_no_measure_or_distinct_fields(read_counts):
    read, _ = read_counts('{"day":"2026-12-08","filter":null,"private":{"id":1}}')

    assert read() == ({"day": "2026-12-08"},)
    assert read(filter_column="filter") == ({"day": "2026-12-08", "filter": None},)


def test_counts_allow_distinct_day_and_filter_with_their_original_values(read_counts):
    timestamp = "2026-12-08T00:05:00.123456+09:00"
    read, _ = read_counts(f'{{"day":"{timestamp}","filter":" 0001 ","id":null}}')

    assert read(
        distinct_columns=("filter", "day", "id"), filter_column="filter", date_is_timestamptz=True,
    ) == ({"day": timestamp, "filter": " 0001 ", "id": None},)


@pytest.mark.parametrize("payload", [
    '{"day":"2026-12-08"}',
    '{"day":"2026-12-08","id":true}',
    '{"day":"2026-12-08","id":["private"]}',
    '{"day":"2026-12-08","id":{"private":1}}',
    '{"day":"2026-12-08","id":NaN}',
    '{"day":"2026-12-08","id":1,"id":2}',
])
def test_counts_reject_invalid_or_missing_distinct_scalars(read_counts, payload):
    read, _ = read_counts(payload)

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read(distinct_columns=("id",))


@pytest.mark.parametrize("payload", [
    '{"day":"2026-02-30","filter":"0001"}',
    '{"day":"2026-12-08","filter":1}',
    '{"day":"2026-12-08"}',
])
def test_counts_validate_day_and_filter_even_when_distinct(read_counts, payload):
    read, _ = read_counts(payload)

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read(distinct_columns=("day", "filter"), filter_column="filter")


@pytest.mark.parametrize("columns", ["id", ["id"], ("id", "id"), ("",), ("bad\x00name",), (False,)])
def test_counts_reject_invalid_distinct_projection(read_counts, columns):
    read, _ = read_counts()

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_projection_invalid$"):
        read(distinct_columns=columns)


def test_counts_accept_attested_empty_table(read_counts):
    read, _ = read_counts()

    assert read(distinct_columns=("id",)) == ()


@pytest.mark.parametrize(("numbers", "count", "code"), [
    ((1, 2), 1, "silver_count_mismatch"),
    ((1,), 2, "silver_count_mismatch"),
    ((1, 3), 2, "silver_row_number_mismatch"),
    ((), stage2_silver._MAX_ROWS + 1, "silver_expected_counts_invalid"),
])
def test_counts_enforce_attested_row_bounds_and_order(read_counts, numbers, count, code):
    read, _ = read_counts(*['{"day":"2026-12-08"}'] * len(numbers), row_numbers=numbers)

    with pytest.raises(stage2_silver.Stage2SilverError, match=f"^{code}$"):
        read(count=count)


def test_counts_enforce_payload_byte_bound_for_count_star(read_counts, monkeypatch):
    read, _ = read_counts('{"day":"2026-12-08","private":"ignored"}')
    monkeypatch.setattr(stage2_silver, "_MAX_ROW_BYTES", 30)

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read()


def test_counts_read_only_the_hashed_sqlite_bytes(read_counts, monkeypatch):
    read, database = read_counts('{"day":"2026-12-08","id":"0001"}')
    replacement = database.with_name("replacement.sqlite")
    replacement.write_bytes(database.read_bytes().replace(b'"0001"', b'"0002"'))
    connect = sqlite3.connect

    def replace_after_hashing(path):
        assert path == ":memory:"
        replacement.replace(database)
        return connect(path)

    monkeypatch.setattr(sqlite3, "connect", replace_after_hashing)

    assert read(distinct_columns=("id",)) == ({"day": "2026-12-08", "id": "0001"},)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_sha256_mismatch$"):
        read(distinct_columns=("id",))

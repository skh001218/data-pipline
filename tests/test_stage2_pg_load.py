"""합성 silver 행의 staging COPY 전송 계약을 검증한다."""

from contextlib import contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from psycopg.errors import DuplicateTable

from ingest.pg_load import load_silver_rows


@pytest.fixture
def silver_row():
    return {
        "event_time": "2019-10-01 00:01:02 UTC",
        "event_type": "view",
        "product_id": "0012",
        "category_id": "42",
        "category_code": "",
        "brand": " Original ",
        "price_raw": " 001.23456789012345678900 ",
        "price": Decimal("001.23456789012345678900"),
        "user_id": "0021",
        "user_session": "session-a",
        "source_file_id": "a" * 64,
        "source_record_no": 7,
        "source_event_id": "b" * 64,
        "event_date": date(2019, 10, 1),
        "event_ts_utc": datetime(2019, 10, 1, 0, 1, 2, tzinfo=UTC),
        "session_key": "0021|session-a",
        "data_origin": "real",
        "quality_flags": ["content_duplicate_suspect"],
        "normalized_brand": "original",
    }


class Transport:
    """psycopg가 받는 SQL과 행을 연결 없이 기록한다."""

    autocommit = False

    def __init__(self, *, create_error=None, copy_error=None):
        self.create_error = create_error
        self.copy_error = copy_error
        self.statements = []
        self.rows = []

    @contextmanager
    def cursor(self):
        yield self

    def execute(self, statement):
        self.statements.append(statement.as_string())
        if self.create_error:
            raise self.create_error

    @contextmanager
    def copy(self, statement):
        self.statements.append(statement.as_string())
        yield self

    def write_row(self, row):
        if self.copy_error:
            raise self.copy_error
        self.rows.append(row)


def test_copies_explicit_columns_and_original_values(silver_row):
    transport = Transport()
    count = load_silver_rows(
        transport,
        [
            silver_row,
            {
                **silver_row,
                "price_raw": "",
                "price": None,
                "quality_flags": ["price_missing"],
            },
            {
                **silver_row,
                "price_raw": " NaN ",
                "price": None,
                "quality_flags": ["price_unparseable"],
            },
        ],
        schema='t2_"staging', table="events Run 1",
    )

    create, copy = transport.statements
    assert create.startswith('CREATE TABLE "t2_""staging"."events Run 1" (')
    assert '"price_raw" TEXT, "price" NUMERIC,' in create
    assert '"event_ts_utc" TIMESTAMPTZ' in create
    assert '"quality_flags" TEXT[]' in create
    assert copy == (
        'COPY "t2_""staging"."events Run 1" ('
        '"event_time", "event_type", "product_id", "category_id", '
        '"category_code", "brand", "price_raw", "price", "user_id", "user_session", '
        '"source_file_id", "source_record_no", "source_event_id", "event_date", '
        '"event_ts_utc", "session_key", "data_origin", "quality_flags") FROM STDIN'
    )
    assert transport.rows == [
        (
            "2019-10-01 00:01:02 UTC", "view", "0012", "42", "", " Original ",
            " 001.23456789012345678900 ", Decimal("001.23456789012345678900"),
            "0021", "session-a", "a" * 64, 7, "b" * 64,
            date(2019, 10, 1), datetime(2019, 10, 1, 0, 1, 2, tzinfo=UTC),
            "0021|session-a", "real", ["content_duplicate_suspect"],
        ),
        (*transport.rows[0][:6], "", None, *transport.rows[0][8:-1], ["price_missing"]),
        (
            *transport.rows[0][:6], " NaN ", None, *transport.rows[0][8:-1],
            ["price_unparseable"],
        ),
    ]
    assert transport.rows[0][7] is silver_row["price"]
    assert count == 3


def test_existing_relation_conflict_stops_before_copy(silver_row):
    conflict = DuplicateTable("relation already exists")
    transport = Transport(create_error=conflict)

    with pytest.raises(DuplicateTable) as caught:
        load_silver_rows(transport, [silver_row], schema="t2_a7f309", table="run_1")

    assert caught.value is conflict
    assert len(transport.statements) == 1
    assert transport.statements[0].startswith("CREATE TABLE ")
    assert "IF NOT EXISTS" not in transport.statements[0]
    assert transport.rows == []


def test_copy_error_propagates_without_retry(silver_row):
    failure = OSError("COPY interrupted")
    transport = Transport(copy_error=failure)

    with pytest.raises(OSError) as caught:
        load_silver_rows(transport, [silver_row], schema="t2_a7f309", table="run_1")

    assert caught.value is failure
    assert len(transport.statements) == 2
    assert transport.rows == []


def test_non_real_row_is_rejected_before_write(silver_row):
    transport = Transport()

    with pytest.raises(ValueError, match="data_origin"):
        load_silver_rows(
            transport, [{**silver_row, "data_origin": "fault_test"}],
            schema="t2_a7f309", table="run_1",
        )

    assert transport.rows == []


@pytest.mark.parametrize(
    ("schema", "table", "autocommit"),
    [
        ("", "run_1", False),
        ("t2_a7f309", "", False),
        ("t2_a7f309", "가" * 22, False),
        ("core", "run_1", False),
        ("marts", "run_1", False),
        ("ops", "run_1", False),
        ("lab", "run_1", False),
        ("s2_stg", "run_1", False),
        ("cand_fixture-01", "run_1", False),
        ("t2_", "run_1", False),
        ("t2_a7f309", "run_1", True),
    ],
)
def test_invalid_destination_or_autocommit_stops_before_sql(
    silver_row, schema, table, autocommit,
):
    transport = Transport()
    transport.autocommit = autocommit

    with pytest.raises(ValueError):
        load_silver_rows(transport, [silver_row], schema=schema, table=table)

    assert transport.statements == []

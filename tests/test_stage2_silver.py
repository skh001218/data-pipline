"""합성 bronze 입력으로 최소 silver 동작을 검증한다."""

import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from db_explorer import stage2_silver
from db_explorer.source_first_load import _write_silver
from db_explorer.stage2_source import FirstLoadArtifacts

DAY = date(2019, 10, 1)
SOURCE = "a" * 64


def bronze_row(number=1, **changes):
    """원본 문자열 및 합성 식별자가 포함된 날짜 파티션 행이다."""
    return {
        "event_time": "2019-10-01 01:02:03 UTC",
        "event_type": "view",
        "product_id": "0001",
        "category_id": "002",
        "category_code": "goods",
        "brand": " Brand ",
        "price": "0012.30",
        "user_id": "003",
        "user_session": "session",
        "source_file_id": SOURCE,
        "source_record_no": number,
        "source_event_id": f"{number:064x}",
        "event_date": DAY,
        "data_origin": "real",
        **changes,
    }


def test_prepare_preserves_original_fields_and_identity():
    from ingest.silver import prepare_silver_rows

    row = bronze_row()
    result = prepare_silver_rows([row], day=DAY, allowed_event_types={"view"})

    assert (result.input_count, result.silver_count, result.quarantine_count,
            result.retransmission_count) == (1, 1, 0, 0)
    assert result.quarantine_rows == []
    assert result.silver_rows == [{
        **row,
        "price": Decimal("0012.30"),
        "price_raw": row["price"],
        "event_ts_utc": datetime(2019, 10, 1, 1, 2, 3, tzinfo=UTC),
        "session_key": "003|session",
        "data_origin": "real",
        "quality_flags": [],
        "brand_normalized": " Brand ",
        "category_code_normalized": "goods",
    }]


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        *[({field: ""}, "missing_required_value") for field in (
            "event_time", "event_type", "product_id", "user_id", "user_session"
        )],
        pytest.param({"user_id": " \t"}, "missing_required_value", id="whitespace-required"),
        ({"event_time": "2019-10-01 25:00:00 UTC"}, "event_time_unparseable"),
        ({"event_time": "2019-10-02 00:00:00 UTC"}, "outside_day"),
        ({"event_date": date(2019, 9, 30)}, "outside_day"),
        ({"event_type": "purchase"}, "event_type_not_allowed"),
    ],
)
def test_prepare_quarantines_with_reason_and_original_row(changes, reason):
    from ingest.silver import prepare_silver_rows

    row = bronze_row(**changes)
    result = prepare_silver_rows([row], day=DAY, allowed_event_types={"view"})

    assert (result.input_count, result.silver_count, result.quarantine_count,
            result.retransmission_count) == (1, 0, 1, 0)
    assert result.silver_rows == []
    assert result.quarantine_rows == [{**row, "reason_code": reason}]
    assert result.quarantine_reason_counts == {reason: 1}


def test_prepare_marks_whitespace_optional_as_unknown_without_trimming_originals():
    from ingest.silver import prepare_silver_rows

    row = bronze_row(brand=" \t", category_code="\n ", user_id=" 003 ", user_session=" session ")
    result = prepare_silver_rows([row], day=DAY, allowed_event_types={"view"})
    silver = result.silver_rows[0]

    assert {name: silver[name] for name in row if name != "price"} == {
        name: value for name, value in row.items() if name != "price"
    }
    assert silver["price_raw"] == row["price"]
    assert silver["brand_normalized"] == silver["category_code_normalized"] == "unknown"
    assert silver["session_key"] == " 003 | session "


def test_prepare_preserves_distinct_ids_and_flags_prices_without_removing_rows():
    from ingest.silver import prepare_silver_rows

    rows = [
        bronze_row(1, price="0.00", brand="", category_code=""),
        bronze_row(2, price="0.00", brand="", category_code=""),
        bronze_row(3, price="100.01"),
        bronze_row(4, price="-0.01"),
        bronze_row(5, price="100"),
        bronze_row(6, price="malformed"),
        bronze_row(7, price=""),
        bronze_row(8, price="NaN"),
        bronze_row(9, price="Infinity"),
        bronze_row(10, price="-Infinity"),
        bronze_row(11, price="100.0"),
    ]
    result = prepare_silver_rows(
        rows, day=DAY, allowed_event_types={"view"}, price_extreme_threshold="100"
    )

    assert (result.input_count, result.silver_count, result.quarantine_count,
            result.retransmission_count) == (11, 11, 0, 0)
    assert [row["source_event_id"] for row in result.silver_rows] == [
        row["source_event_id"] for row in rows
    ]
    assert [row["price_raw"] for row in result.silver_rows] == [row["price"] for row in rows]
    assert [row["price"] for row in result.silver_rows] == [
        Decimal("0.00"), Decimal("0.00"), Decimal("100.01"), Decimal("-0.01"),
        Decimal("100"), None, None, None, None, None, Decimal("100.0"),
    ]
    assert [set(row["quality_flags"]) for row in result.silver_rows] == [
        {"price_nonpositive", "content_duplicate_suspect"},
        {"price_nonpositive", "content_duplicate_suspect"},
        {"price_extreme"},
        {"price_nonpositive"},
        set(),
        {"price_unparseable"},
        {"price_missing"},
        {"price_unparseable"},
        {"price_unparseable"},
        {"price_unparseable"},
        set(),
    ]
    for row in result.silver_rows[:2]:
        assert row["brand"] == row["category_code"] == ""
        assert row["brand_normalized"] == row["category_code_normalized"] == "unknown"
    assert prepare_silver_rows(
        [rows[2]], day=DAY, allowed_event_types={"view"}
    ).silver_rows[0]["quality_flags"] == []


def test_prepare_counts_retransmissions_separately_for_silver_and_quarantine():
    from ingest.silver import prepare_silver_rows

    valid = bronze_row()
    invalid = bronze_row(2, event_type="purchase")
    result = prepare_silver_rows(
        [valid, valid.copy(), invalid, invalid.copy()], day=DAY, allowed_event_types={"view"}
    )

    assert (result.input_count, result.silver_count, result.quarantine_count,
            result.retransmission_count) == (4, 1, 1, 2)
    assert result.silver_rows[0]["quality_flags"] == []
    assert result.quarantine_reason_counts == {"event_type_not_allowed": 1}


def test_prepare_rejects_conflicting_rows_with_same_id():
    from ingest.silver import prepare_silver_rows

    with pytest.raises(ValueError, match="source_event_id"):
        prepare_silver_rows(
            [bronze_row(), bronze_row(price="999")], day=DAY, allowed_event_types={"view"}
        )


@pytest.mark.parametrize(("origin", "duplicate"), [("fault_test", False), ("replay", True), (None, False)])
def test_prepare_rejects_untrusted_origin_before_deduplication(origin, duplicate):
    from ingest.silver import prepare_silver_rows

    row = bronze_row(data_origin=origin)
    if origin is None:
        del row["data_origin"]
    rows = [bronze_row(), row] if duplicate else [row]

    with pytest.raises(ValueError, match="data_origin"):
        prepare_silver_rows(rows, day=DAY, allowed_event_types={"view"})


@pytest.fixture
def bronze_backend(tmp_path):
    """게시 호출 없이 임시 저장소에 두 날짜의 합성 스냅샷을 배치한다."""
    import hashlib
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq

    from lake_io import DatasetPolicy, LocalBackend

    def build(damage=None, *, include_quarantine=False):
        backend = LocalBackend(tmp_path / "synthetic", policy=DatasetPolicy("real"))
        run_id = "synthetic-bronze"
        outputs = []
        for delta in (0, 1):
            row_day = date(2019, 10, 1 + delta)
            row = bronze_row(
                delta + 1, event_date=row_day, event_time=f"{row_day} 01:02:03 UTC"
            )
            partition = f"event_date={row_day}"
            path = backend.data / "bronze_real" / partition / f"v={run_id}" / "part.parquet"
            path.parent.mkdir(parents=True)
            if delta == 0 and damage == "row-source":
                row["source_file_id"] = "b" * 64
            if delta == 0 and damage == "row-date":
                row["event_date"] = date(2019, 9, 30)
            if delta == 0 and damage == "missing-column":
                del row["category_code"]
            rows = [row]
            if delta == 0 and include_quarantine:
                rows.append(bronze_row(3, event_type="purchase"))
            # 기존 bronze 스키마는 provenance 컬럼 없이 저장된다.
            for stored_row in rows:
                del stored_row["data_origin"]
            if delta == 0 and damage == "non-real-origin":
                row["data_origin"] = "replay"
            buffer = pa.BufferOutputStream()
            pq.write_table(pa.Table.from_pylist(rows), buffer)
            payload = buffer.getvalue().to_pybytes()
            path.write_bytes(payload)
            count = len(rows) + int(delta == 0 and damage == "row-count")
            outputs.append({
                "dataset": "bronze_real",
                "partition": partition,
                "version": run_id,
                "files": [{
                    "path": path.name, "bytes": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }],
                "rows": count,
            })
            if (delta, damage) in ((0, "sha"), (1, "other-day-sha")):
                # 파일 크기를 유지하면서 해당 날짜의 SHA 불일치를 만든다.
                path.write_bytes(b"!" + payload[1:])
            elif (delta, damage) in ((0, "size"), (1, "other-day-size")):
                path.write_bytes(payload + b"!")
        total = sum(item["rows"] for item in outputs)
        manifests = backend.data / "_manifests"
        history = manifests / "_bronze_runs"
        active = manifests / "_bronze_active"
        history.mkdir(parents=True)
        active.mkdir()
        (history / f"{run_id}.json").write_text(json.dumps({
            "run_id": run_id, "source_file_id": SOURCE, "outputs": outputs,
            "bronze_rows": total, "quarantine_rows": 0, "row_total_verified": True,
            "checks": {
                "source_records": total, "crc_ok": True, "csv_structure_ok": True,
                "header_ok": True, "event_ids_unique": True,
            },
        }))
        (active / f"{SOURCE}.json").write_text(json.dumps({
            "run_id": run_id, "source_file_id": SOURCE,
        }))
        return backend

    return build


def test_read_only_requested_day_and_preserve_pinned_identity(bronze_backend, monkeypatch):
    import pyarrow.parquet as pq

    from ingest.silver import prepare_silver_rows, read_bronze_day, write_silver_candidates

    backend = bronze_backend(include_quarantine=True)
    parquet_file = pq.ParquetFile
    decoded_partitions = []

    def record_parquet_open(path):
        decoded_partitions.append(path.parent.parent.name)
        return parquet_file(path)

    with monkeypatch.context() as patch:
        patch.setattr(pq, "ParquetFile", record_parquet_open)
        snapshot = read_bronze_day(
            backend, reader_id="v1-a", source_file_id=SOURCE,
            expected_run_id="synthetic-bronze", day=DAY,
        )

    assert decoded_partitions == [f"event_date={DAY}"]
    assert (snapshot.run_id, snapshot.version, snapshot.source_file_id, snapshot.day) == (
        "synthetic-bronze", "synthetic-bronze", SOURCE, DAY
    )
    assert snapshot.rows == [bronze_row(), bronze_row(3, event_type="purchase")]
    result = prepare_silver_rows(snapshot.rows, day=DAY, allowed_event_types={"view"})
    candidates = write_silver_candidates(backend, run_id="v1-a", day=DAY, result=result)
    assert snapshot.input_count == result.input_count == result.silver_count + result.quarantine_count == 2
    assert result.retransmission_count == 0
    for dataset, expected in (
        ("silver_events", result.silver_rows),
        ("quarantine_silver", result.quarantine_rows),
    ):
        with pq.ParquetFile(candidates[dataset]) as parquet:
            assert parquet.read().to_pylist() == expected


@pytest.mark.parametrize(
    ("damage", "day", "run_id", "message"),
    [
        ("sha", DAY, "synthetic-bronze", "해시 불일치"),
        ("size", DAY, "synthetic-bronze", "해시 불일치"),
        ("other-day-sha", DAY, "synthetic-bronze", "해시 불일치.*event_date=2019-10-02"),
        ("other-day-size", DAY, "synthetic-bronze", "해시 불일치.*event_date=2019-10-02"),
        ("row-count", DAY, "synthetic-bronze", "행 수"),
        ("row-source", DAY, "synthetic-bronze", "source_file_id"),
        ("non-real-origin", DAY, "synthetic-bronze", "data_origin"),
        ("row-date", DAY, "synthetic-bronze", "event_date"),
        ("missing-column", DAY, "synthetic-bronze", "category_code"),
        (None, DAY, "unexpected-bronze", "run ID"),
        (None, date(2019, 10, 3), "synthetic-bronze", "파티션"),
    ],
)
def test_read_rejects_wrong_input_or_corrupt_day(bronze_backend, damage, day, run_id, message):
    from ingest.silver import read_bronze_day
    from lake_io import ManifestError

    with pytest.raises(ManifestError, match=message):
        read_bronze_day(
            bronze_backend(damage), reader_id="v1-a", source_file_id=SOURCE,
            expected_run_id=run_id, day=day,
        )


@pytest.mark.parametrize(
    "prices",
    [[], [""], ["0012.30", "1.23456789012345678901234567890123456789", "2E+5", ""]],
    ids=["empty-silver", "null-only-price", "exact-decimal-and-null"],
)
def test_write_only_candidate_files_and_verify_counts(tmp_path, prices):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from ingest.silver import prepare_silver_rows, write_silver_candidates
    from lake_io import DatasetPolicy, LocalBackend

    backend = LocalBackend(tmp_path / "candidate", policy=DatasetPolicy("real"))
    valid = [bronze_row(number, price=price) for number, price in enumerate(prices, start=1)]
    rejected = bronze_row(len(valid) + 1, event_type="purchase")
    rows = [*valid, rejected]
    result = prepare_silver_rows(rows, day=DAY, allowed_event_types={"view"})
    paths = write_silver_candidates(backend, run_id="v1-a", day=DAY, result=result)

    for dataset, expected in (
        ("silver_events", result.silver_rows),
        ("quarantine_silver", result.quarantine_rows),
    ):
        with pq.ParquetFile(paths[dataset]) as parquet:
            assert parquet.metadata.num_rows == len(expected)
            assert parquet.read().to_pylist() == expected
            if dataset == "silver_events":
                assert pa.types.is_decimal(parquet.schema_arrow.field("price").type)
                assert parquet.schema_arrow.field("price_raw").type == pa.string()
            else:
                assert parquet.schema_arrow.field("price").type == pa.string()
        assert backend.manifest(dataset, f"event_date={DAY}") is None
    with pytest.raises(FileExistsError):
        write_silver_candidates(backend, run_id="v1-a", day=DAY, result=result)


def test_write_rejects_unbalanced_counts_before_staging(tmp_path):
    from ingest.silver import prepare_silver_rows, write_silver_candidates
    from lake_io import DatasetPolicy, LocalBackend

    backend = LocalBackend(tmp_path / "candidate", policy=DatasetPolicy("real"))
    result = prepare_silver_rows([bronze_row()], day=DAY, allowed_event_types={"view"})
    result.silver_rows.clear()

    with pytest.raises(ValueError, match="행 수"):
        write_silver_candidates(backend, run_id="v1-a", day=DAY, result=result)
    assert not backend.data.exists()


SILVER_PAYLOAD = '{"Booked day":"2026-12-08","order-total":1,"private":"private-marker"}'


@pytest.fixture
def first_load_silver(tmp_path):
    def build(rows=((1, "private-key", SILVER_PAYLOAD),), *, schema=None):
        directory = tmp_path / "attempt"
        directory.mkdir()
        database = directory / "silver.sqlite"
        if schema is None:
            _write_silver(directory, [list(rows)], lambda *_: None)
        else:
            with closing(sqlite3.connect(database)) as connection, connection:
                connection.executescript(schema)
        artifacts = FirstLoadArtifacts(
            bronze_catalog_name="source_first_load",
            bronze_catalog=directory / "catalog.sqlite",
            bronze_warehouse=directory / "warehouse",
            bronze_identifier=("bronze", "relation_1"),
            silver_database=database,
            silver_table="relation_1",
        )
        return artifacts, hashlib.sha256(database.read_bytes()).hexdigest()

    return build


def read_approved(artifacts, digest, *, count=1, **overrides):
    options = {
        "expected_sha256": digest,
        "expected_source_count": count,
        "expected_bronze_count": count,
        "expected_silver_count": count,
        "day_column": "Booked day",
        "amount_column": "order-total",
    }
    return stage2_silver.read_stage2_silver(artifacts, **(options | overrides))


def read_choices(artifacts, digest, *, count=1, **overrides):
    options = {
        "expected_sha256": digest,
        "expected_source_count": count,
        "expected_bronze_count": count,
        "expected_silver_count": count,
        "filter_column": "Customer ID",
    }
    return stage2_silver.read_stage2_filter_choices(artifacts, **(options | overrides))


def filter_payload(value):
    return json.dumps({**json.loads(SILVER_PAYLOAD), "Customer ID": value})


def test_silver_filter_projects_only_exact_text_and_null(first_load_silver):
    values = ["0001", " 0001 ", None, "Cafe\u0301", "Café", "0001"]
    artifacts, digest = first_load_silver(
        (number, "private-key", filter_payload(value)) for number, value in enumerate(values, 1)
    )

    assert read_approved(artifacts, digest, count=len(values), filter_column="Customer ID") == tuple(
        {"Booked day": "2026-12-08", "order-total": 1, "Customer ID": value} for value in values
    )
    assert read_choices(artifacts, digest, count=len(values)) == (" 0001 ", "0001", "Cafe\u0301", "Café")


@pytest.mark.parametrize("value", [7, True, ["0001"], {"id": "0001"}])
def test_filter_readers_reject_nontext_payload_values(first_load_silver, value):
    artifacts, digest = first_load_silver([(1, None, filter_payload(value))])
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read_approved(artifacts, digest, filter_column="Customer ID")
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read_choices(artifacts, digest)


def test_filter_readers_require_the_exact_column_name(first_load_silver):
    artifacts, digest = first_load_silver([(1, None, filter_payload("0001"))])
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read_approved(artifacts, digest, filter_column="customer id")
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read_choices(artifacts, digest, filter_column="customer id")
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_projection_invalid$"):
        read_approved(artifacts, digest, filter_column="Booked day")


def test_filter_choices_reads_one_column_and_ignores_nulls(first_load_silver):
    artifacts, digest = first_load_silver([
        (1, "private-key", '{"Customer ID":"0001","order-total":"invalid for publishing"}'),
        (2, "another-key", '{"Customer ID":null}'),
    ])
    assert read_choices(artifacts, digest, count=2) == ("0001",)


def test_filter_choices_accepts_an_attested_empty_relation(first_load_silver):
    artifacts, digest = first_load_silver([])
    assert read_choices(artifacts, digest, count=0) == ()


@pytest.mark.parametrize("value", ["", "x\nprivate", "\x00", "\u202e", "\ud800", "x" * 257])
def test_filter_choices_rejects_unsafe_or_oversized_values(first_load_silver, value):
    artifacts, digest = first_load_silver([(1, None, filter_payload(value))])
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_filter_value_invalid$") as error:
        read_choices(artifacts, digest)
    assert error.value.__context__ is None


@pytest.mark.parametrize("distinct", [100, 101])
def test_filter_choices_bounds_distinct_values(first_load_silver, distinct):
    values = [f"{number:0256d}" for number in range(distinct)]
    artifacts, digest = first_load_silver(
        (number, None, filter_payload(value)) for number, value in enumerate([values[0], *values], 1)
    )
    if distinct == 100:
        assert read_choices(artifacts, digest, count=distinct + 1) == tuple(values)
    else:
        with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_filter_choices_limit$"):
            read_choices(artifacts, digest, count=distinct + 1)


def test_approved_silver_preserves_precision_and_projects_only_requested_fields(first_load_silver):
    amount = "12345678901234567890.0123456789012345678900"
    wide_integer = "9" * 5000
    artifacts, digest = first_load_silver([
        (1, None, SILVER_PAYLOAD.replace(":1,", f":{amount},")),
        (2, None, SILVER_PAYLOAD.replace(":1,", f":{wide_integer},")),
        (3, None, SILVER_PAYLOAD),
    ])

    rows = read_approved(artifacts, digest, count=3)

    assert rows == (
        {"Booked day": "2026-12-08", "order-total": Decimal(amount)},
        {"Booked day": "2026-12-08", "order-total": Decimal(wide_integer)},
        {"Booked day": "2026-12-08", "order-total": 1},
    )
    assert rows[0]["order-total"].as_tuple() == Decimal(amount).as_tuple()
    assert type(rows[2]["order-total"]) is int


def test_approved_silver_projects_exact_aware_timestamps_when_requested(first_load_silver):
    timestamps = (
        "2026-12-08T00:00:00.123456+00:00",
        "2026-12-08 00:00:00+00",
        "2026-12-08T09:00:00+09:00",
        "2026-12-08T00:00:00Z",
    )
    artifacts, digest = first_load_silver(
        (ordinal, "private-key", filter_payload("0001").replace("2026-12-08", timestamp))
        for ordinal, timestamp in enumerate(timestamps, 1)
    )
    assert read_approved(
        artifacts, digest, count=len(timestamps), filter_column="Customer ID", date_is_timestamptz=True,
    ) == tuple(
        {"Booked day": timestamp, "order-total": 1, "Customer ID": "0001"} for timestamp in timestamps
    )
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read_approved(artifacts, digest, count=len(timestamps))


@pytest.mark.parametrize("value", [
    None, 1777593600, "2026-12-08", "infinity", "2026-12-08T00:00:00",
    "2026-12-08T00:00Z", "2026-12-08T00:00:00Z ", "2026-12-08T00:00:00.1234567Z",
    "2026-12-08T00:00:00+01:60", "2026-02-29T00:00:00Z",
])
def test_approved_silver_rejects_invalid_or_naive_timestamps(first_load_silver, value):
    payload = json.dumps({**json.loads(SILVER_PAYLOAD), "Booked day": value})
    artifacts, digest = first_load_silver([(1, None, payload)])
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$") as error:
        read_approved(artifacts, digest, date_is_timestamptz=True)
    assert error.value.__context__ is None


def test_approved_silver_accepts_attested_empty_relation(first_load_silver):
    artifacts, digest = first_load_silver([])
    assert read_approved(artifacts, digest, count=0) == ()


def test_approved_silver_rejects_same_size_tamper_before_sqlite(first_load_silver, monkeypatch):
    artifacts, digest = first_load_silver()
    path = artifacts.silver_database
    original = path.read_bytes()
    tampered = original.replace(b"private-marker", b"tampered-value")
    assert tampered != original and len(tampered) == len(original)
    path.write_bytes(tampered)
    monkeypatch.setattr(sqlite3, "connect", lambda *_: pytest.fail("opened unverified bytes"))
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_sha256_mismatch$"):
        read_approved(artifacts, digest)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_sha256_mismatch$"):
        read_choices(artifacts, digest)


@pytest.mark.parametrize("choices_only", [False, True])
def test_approved_silver_reads_detached_verified_bytes_with_query_only(
    first_load_silver, monkeypatch, choices_only,
):
    artifacts, digest = first_load_silver([(1, None, filter_payload("0001"))])
    path = artifacts.silver_database
    original = path.read_bytes()
    replacement = path.with_name("replacement.sqlite")
    tampered = original.replace(b'"0001"', b'"0009"')
    replacement.write_bytes(tampered)
    assert replacement.read_bytes() != original
    path.chmod(0o400)
    connect = sqlite3.connect
    reads = []

    class CheckedConnection(sqlite3.Connection):
        def execute(self, sql, parameters=(), /):
            if sql.startswith("SELECT row_number,"):
                assert super().execute("PRAGMA query_only").fetchone() == (1,)
                with pytest.raises(sqlite3.OperationalError, match="readonly"):
                    super().execute("DELETE FROM relation_1")
                reads.append(sql)
            return super().execute(sql, parameters)

    def replace_after_digest(database):
        assert database == ":memory:"
        replacement.replace(path)
        return connect(database, factory=CheckedConnection)

    monkeypatch.setattr(sqlite3, "connect", replace_after_digest)
    if choices_only:
        assert read_choices(artifacts, digest) == ("0001",)
    else:
        assert read_approved(artifacts, digest, filter_column="Customer ID") == (
            {"Booked day": "2026-12-08", "order-total": 1, "Customer ID": "0001"},
        )
    assert len(reads) == 1
    assert path.read_bytes() == tampered
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("schema", [
    "CREATE VIEW relation_1 AS SELECT 1 AS row_number, NULL AS source_key, '{}' AS payload;",
    "CREATE TABLE RELATION_1 (row_number INTEGER PRIMARY KEY, source_key TEXT, payload TEXT NOT NULL);",
    "CREATE TABLE relation_2 (row_number INTEGER PRIMARY KEY, source_key TEXT, payload TEXT NOT NULL);",
    "CREATE TABLE relation_1 (row_number INTEGER, source_key TEXT, payload TEXT NOT NULL);",
])
def test_approved_silver_rejects_wrong_sqlite_object(first_load_silver, schema):
    artifacts, digest = first_load_silver(schema=schema)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_table_mismatch$"):
        read_approved(artifacts, digest)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_table_mismatch$"):
        read_choices(artifacts, digest)


@pytest.mark.parametrize("table", ["relation_01", "relation_101", "Relation_1", "relation_1; SELECT 1", "relation_2"])
def test_approved_silver_rejects_unbound_table_identifier(first_load_silver, table):
    artifacts, digest = first_load_silver()
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_table_mismatch$"):
        read_approved(replace(artifacts, silver_table=table), digest)


@pytest.mark.parametrize(("row_numbers", "expected", "code"), [
    ((1, 2), 1, "silver_count_mismatch"),
    ((1,), 2, "silver_count_mismatch"),
    ((1,), 0, "silver_count_mismatch"),
    ((1, 3), 2, "silver_row_number_mismatch"),
    ((0, 1), 2, "silver_row_number_mismatch"),
])
def test_approved_silver_rejects_count_or_sequence_mismatch(first_load_silver, row_numbers, expected, code):
    artifacts, digest = first_load_silver((number, None, filter_payload("0001")) for number in row_numbers)
    with pytest.raises(stage2_silver.Stage2SilverError, match=f"^{code}$"):
        read_approved(artifacts, digest, count=expected)
    with pytest.raises(stage2_silver.Stage2SilverError, match=f"^{code}$"):
        read_choices(artifacts, digest, count=expected)


@pytest.mark.parametrize("counts", [
    {"expected_bronze_count": 2},
    {"expected_silver_count": True},
    {"count": -1},
    {"count": 10_001},
])
def test_approved_silver_rejects_inconsistent_or_out_of_bounds_receipt_counts(first_load_silver, counts):
    artifacts, digest = first_load_silver()
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_expected_counts_invalid$"):
        read_approved(artifacts, digest, **counts)


@pytest.mark.parametrize("payload", [
    '{"private":"private-marker"',
    '["private-marker"]',
    SILVER_PAYLOAD.replace('"order-total":1', '"order-total":1,"order-total":2'),
    SILVER_PAYLOAD.replace(":1,", ":NaN,"),
    SILVER_PAYLOAD.replace(":1,", ':true,'),
    SILVER_PAYLOAD.replace(":1,", ':"1.50",'),
    SILVER_PAYLOAD.replace(":1,", ":null,"),
    SILVER_PAYLOAD.replace('"order-total"', '"different-column"'),
    SILVER_PAYLOAD.replace("2026-12-08", "2026-02-30"),
    SILVER_PAYLOAD.replace("2026-12-08", "2026-12-08T00:00:00"),
    SILVER_PAYLOAD.replace("private-marker", "x" * (1024 * 1024)),
    b"\xffprivate-marker",
], ids=[
    "broken-json", "array", "duplicate", "nonfinite", "boolean", "string", "null",
    "missing", "invalid-day", "timestamp", "oversized", "blob",
])
def test_approved_silver_rejects_malformed_payload_without_row_content(first_load_silver, payload):
    artifacts, digest = first_load_silver([(1, None, SILVER_PAYLOAD), (2, None, payload)])
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$") as error:
        read_approved(artifacts, digest, count=2)
    assert error.value.__context__ is None


def test_approved_silver_sanitizes_sqlite_text_decoding_errors(first_load_silver):
    artifacts, digest = first_load_silver(schema="""
        CREATE TABLE relation_1 (row_number INTEGER PRIMARY KEY, source_key TEXT, payload TEXT NOT NULL);
        INSERT INTO relation_1 VALUES (1, NULL, CAST(x'707269766174652d6d61726b6572ff' AS TEXT));
    """)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_sqlite_read_failed$") as error:
        read_approved(artifacts, digest)
    assert error.value.__context__ is None


def test_approved_silver_rejects_another_attempts_path(first_load_silver):
    artifacts, digest = first_load_silver()
    other = artifacts.silver_database.parent.with_name("other")
    other.mkdir()
    copied = other / "silver.sqlite"
    copied.write_bytes(artifacts.silver_database.read_bytes())
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_provenance_mismatch$"):
        read_approved(replace(artifacts, silver_database=copied), digest)


@pytest.mark.parametrize("component", ["file", "directory"])
def test_approved_silver_rejects_symlinks(first_load_silver, component):
    artifacts, digest = first_load_silver()
    path = artifacts.silver_database
    target = path if component == "file" else path.parent
    moved = target.with_name(target.name + "-original")
    target.rename(moved)
    target.symlink_to(moved, target_is_directory=component == "directory")
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_file_unavailable$"):
        read_approved(artifacts, digest)


def test_approved_silver_rejects_an_oversized_database(first_load_silver):
    artifacts, digest = first_load_silver()
    with artifacts.silver_database.open("r+b") as handle:
        handle.truncate(stage2_silver._MAX_DATABASE_BYTES + 1)
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_size_invalid$"):
        read_approved(artifacts, digest)


def test_approved_silver_rejects_a_nonregular_file(first_load_silver):
    artifacts, digest = first_load_silver()
    path = artifacts.silver_database
    path.unlink()
    path.mkdir()
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_file_invalid$"):
        read_approved(artifacts, digest)


def test_approved_silver_rejects_wal_header_without_a_sidecar(first_load_silver):
    artifacts, _ = first_load_silver()
    path = artifacts.silver_database
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    assert not path.with_name("silver.sqlite-wal").exists()
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_sqlite_format_invalid$"):
        read_approved(artifacts, digest)


def test_approved_silver_rejects_wal_sidecar(first_load_silver):
    artifacts, digest = first_load_silver()
    artifacts.silver_database.with_name("silver.sqlite-wal").touch()
    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_wal_present$"):
        read_approved(artifacts, digest)

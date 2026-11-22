"""합성 bronze 입력으로 최소 silver 동작을 검증한다."""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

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

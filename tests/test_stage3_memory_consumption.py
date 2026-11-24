"""고정 합성 입력으로 bronze 원본 소비와 게시 전 검증 경계를 확인한다."""

from collections import Counter
from contextlib import nullcontext
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
import sys
from types import ModuleType
from unittest.mock import Mock
from weakref import ref

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest import silver, stage2_day_lake, stage3_day_run
from test_stage2_silver import DAY, SOURCE, bronze_backend, bronze_row  # noqa: F401


BASELINE_INGEST = (
    Path(__file__).resolve().parents[2] / "stage3-key-boundary-fixed/repo/src/ingest"
)
RUN = "synthetic-bronze"
READER = "synthetic-reader"
ALLOWED = {"view", "cart", "purchase"}
DUPLICATE = "content_duplicate_suspect"


@pytest.fixture
def fixed_rows():
    """동일 ID 재전송과 별개 ID 내용 중복을 각각 포함한다."""
    first = bronze_row(1, brand=" \t")
    quarantined = bronze_row(4, user_session=" ")
    return [
        first,
        first.copy(),
        bronze_row(2, brand=" \t"),
        bronze_row(3, category_code=None, price="0"),
        quarantined,
        quarantined.copy(),
    ]


@pytest.fixture
def baseline(monkeypatch):
    """후보 모듈 대신 동결본의 ingest 소스를 별도 패키지로 로드한다."""
    name = "_stage3_memory_baseline_ingest"
    package = ModuleType(name)
    package.__path__ = [str(BASELINE_INGEST)]
    monkeypatch.setitem(sys.modules, name, package)
    return import_module(f"{name}.silver"), import_module(f"{name}.stage3_day_run")


@pytest.fixture
def writer_boundary(monkeypatch):
    """PG 잠금만 대역으로 두고, writer 진입 시 게시 전에 실패시킨다."""
    def lock(*args):
        return nullcontext(Mock(spec=["assert_held"]))

    def unexpected_write(*args, **kwargs):
        pytest.fail("거부 대상이 silver 게시 writer에 도달했다")

    writer = Mock(side_effect=unexpected_write)
    monkeypatch.setattr(stage2_day_lake, "PartitionLock", lock)
    monkeypatch.setattr(silver, "write_silver_candidates", writer)
    return writer


def _replace_fixture_day(backend, rows):
    """기존 임시 lake fixture의 D 파일과 manifest를 함께 갱신한다."""
    path = backend.data / "_manifests" / "_bronze_runs" / f"{RUN}.json"
    manifest = json.loads(path.read_text())
    output = next(item for item in manifest["outputs"] if item["partition"] == f"event_date={DAY}")
    file, = output["files"]
    parquet = backend.data / output["dataset"] / output["partition"] / f"v={RUN}" / file["path"]
    pq.write_table(pa.Table.from_pylist(rows), parquet)
    payload = parquet.read_bytes()
    file.update(bytes=len(payload), sha256=sha256(payload).hexdigest())
    manifest["bronze_rows"] += len(rows) - output["rows"]
    manifest["checks"]["source_records"] = manifest["bronze_rows"]
    output["rows"] = len(rows)
    path.write_text(json.dumps(manifest))


def _publish(backend, *, expected_count, validator=None):
    return stage2_day_lake.publish_silver_day(
        backend, reader_id=READER, source_file_id=SOURCE, expected_run_id=RUN,
        run_id="synthetic-silver", day=DAY, expected_input_count=expected_count,
        prepared_validator=validator,
    )


def _row_multiset(rows):
    return Counter(
        frozenset((name, tuple(value) if isinstance(value, list) else value)
                  for name, value in row.items())
        for row in rows
    )


def test_consumption_passes_exact_raw_missing_counts(
    bronze_backend, fixed_rows, baseline, writer_boundary,
):
    backend = bronze_backend()
    _replace_fixture_day(backend, fixed_rows)
    baseline_silver, baseline_day = baseline
    original = baseline_silver.read_bronze_day(
        backend, reader_id=READER, source_file_id=SOURCE, expected_run_id=RUN, day=DAY,
    )
    baseline_rows = [row.copy() for row in original.rows]
    expected = baseline_silver.prepare_silver_rows(
        original.rows, day=DAY, allowed_event_types=ALLOWED,
    )
    expected_report = baseline_day._numeric_quality_report(backend, READER, DAY, original, expected)

    default = silver.prepare_silver_rows(original.rows, day=DAY, allowed_event_types=ALLOWED)
    assert original.rows == baseline_rows == fixed_rows

    observed = []

    def validate(backend, reader_id, day, bronze, prepared):
        observed.append((bronze, prepared))
        return stage3_day_run._numeric_quality_report(backend, reader_id, day, bronze, prepared)

    # 고정 입력의 격리율은 실제 수치 gate를 차단하므로 게시가 발생하지 않는다.
    with pytest.raises(stage2_day_lake.SilverDayPublicationError) as raised:
        _publish(backend, expected_count=len(fixed_rows), validator=validate)

    receipt = raised.value.receipt
    assert receipt["stage"] == "quality_gate"
    assert receipt["quality_gate"] == expected_report
    assert receipt["quality_gate"]["status"] == "hold"
    writer_boundary.assert_not_called()
    bronze, consumed = observed[0]
    assert not any(isinstance(row, dict) for row in bronze.rows)
    counts = {
        "event_time": 0, "event_type": 0, "product_id": 0, "category_id": 0,
        "category_code": 1, "brand": 3, "price": 0, "user_id": 0, "user_session": 2,
    }
    assert bronze.original_field_missing_counts == counts
    assert receipt["quality_gate"]["field_missing"] == {
        field: {"count": count, "denominator": 6} for field, count in counts.items()
    }
    uncached = silver.BronzeDay(RUN, original.version, SOURCE, DAY, len(baseline_rows), baseline_rows)
    assert stage3_day_run._numeric_quality_report(backend, READER, DAY, uncached, default) == expected_report

    for result in (default, consumed):
        assert (result.input_count, result.silver_count, result.quarantine_count,
                result.retransmission_count) == (6, 3, 1, 2)
        assert _row_multiset(result.silver_rows) == _row_multiset(expected.silver_rows)
        assert _row_multiset(result.quarantine_rows) == _row_multiset(expected.quarantine_rows)
        assert result.quarantine_reason_counts == expected.quarantine_reason_counts == {
            "missing_required_value": 1,
        }
        assert [row["source_record_no"] for row in result.silver_rows] == [1, 2, 3]
        assert [row["quality_flags"] for row in result.silver_rows] == [
            [DUPLICATE], [DUPLICATE], ["price_nonpositive"],
        ]


def test_consumption_releases_originals_before_transforming_later_rows(fixed_rows, monkeypatch):
    class RawRow(dict):
        """dict와 같은 값을 담고 원본 객체의 수명을 관찰할 수 있다."""

    rows = [RawRow(row) for row in fixed_rows]
    references = [ref(row) for row in rows]
    enrich = silver._enrich
    observed = {}

    def observe(row, day, allowed):
        observed[row["source_record_no"]] = tuple(reference() is not None for reference in references)
        return enrich(row, day, allowed)

    monkeypatch.setattr(silver, "_enrich", observe)
    result = silver.prepare_silver_rows(rows, day=DAY, allowed_event_types=ALLOWED, consume_rows=True)

    assert tuple(observed) == (1, 2, 3, 4)
    assert observed[3][:3] == (False, False, False)
    assert not any(reference() is not None for reference in references)
    assert result.retransmission_count == 2


@pytest.mark.parametrize(
    ("damage", "expected_count", "stage"),
    [
        ("row-source", 1, "read_bronze"),
        ("row-date", 1, "read_bronze"),
        ("other-day-sha", 1, "read_bronze"),
        ("row-count", 1, "read_bronze"),
        (None, 2, "input_count"),
        ("conflicting-id", 2, "prepare_silver"),
    ],
    ids=["source", "date", "manifest", "manifest-count", "expected-count", "id-collision"],
)
def test_rejects_before_writer(bronze_backend, writer_boundary, damage, expected_count, stage):
    fixture = bronze_backend(damage)
    if damage == "conflicting-id":
        _replace_fixture_day(fixture, [bronze_row(), bronze_row(price="999")])
    backend = stage2_day_lake.SilverDayBackend(
        fixture.root, policy=fixture.policy, lock_connection=object(),
    )

    with pytest.raises(stage2_day_lake.SilverDayPublicationError) as raised:
        _publish(backend, expected_count=expected_count)

    receipt = raised.value.receipt
    assert receipt["stage"] == stage
    writer_boundary.assert_not_called()
    assert all(output["status"] == "not_published" for output in receipt["datasets"].values())

"""격리 lake에서 하루치 silver 두 게시의 공개 경계를 검증한다."""

from collections import Counter
import json
import traceback

import pyarrow.parquet as pq
import pytest

from ingest import silver, stage2_day_lake as day_lake
from lake_io import DatasetPolicy, ManifestError
from test_stage2_silver import DAY, SOURCE, bronze_row


PARTITION = f"event_date={DAY.isoformat()}"
DATASETS = ("silver_events", "quarantine_silver")
BRONZE_RUN = "synthetic-bronze"
RUN = "synthetic-silver"
READER = "synthetic-reader"


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """외부 bronze 입력과 PG 잠금 경계만 대역으로 둔다."""
    owner_connection = object()
    backend = day_lake.SilverDayBackend(tmp_path / "lake", policy=DatasetPolicy("real"),
                                       lock_connection=owner_connection)
    held = []
    calls = []
    rows = [
        bronze_row(1), bronze_row(1), bronze_row(2),
        bronze_row(3, event_type="cart", price="0"),
        bronze_row(4, event_type="purchase"), bronze_row(5, event_type="other"),
    ]

    def prepare_from_fixture(
        backend_arg, *, reader_id, source_file_id, expected_run_id, day,
        allowed_event_types, expected_input_count=None, batch_size=65536, stage_callback=None,
    ):
        assert backend_arg is backend
        identity = dict(reader_id=reader_id, source_file_id=source_file_id,
                        expected_run_id=expected_run_id, day=day)
        assert identity == dict(reader_id=READER, source_file_id=SOURCE,
                                expected_run_id=BRONZE_RUN, day=DAY)
        calls.append(identity)
        bronze = silver.BronzeDay(
            BRONZE_RUN, "synthetic-version", SOURCE, DAY, len(rows), [],
            {field: sum(silver._is_missing(row.get(field)) for row in rows)
             for field in silver._ORIGINAL_FIELDS},
        )
        stage_callback("input_count", bronze)
        if expected_input_count is not None and expected_input_count != len(rows):
            raise ManifestError("합성 입력 행 수 불일치")
        stage_callback("prepare_silver", None)
        # 기존 fixture처럼 보호 reader가 돌려준 원본을 대역으로 주입하고 실제 분류를 호출한다.
        result = silver.prepare_silver_rows(iter(rows), day=day, allowed_event_types=allowed_event_types)
        return {"bronze": bronze, "silver": result}

    from lake_io import lock_key

    class Lock:
        """동일 순서 획득과 공개 게시의 보유 확인을 기록한다."""

        def __init__(self, conn, dataset, partition):
            assert conn is owner_connection
            assert partition == PARTITION
            self.dataset = dataset
            self.key = lock_key(dataset, partition)

        @property
        def held(self):
            return self.dataset in held

        def __enter__(self):
            assert self.dataset == DATASETS[len(held)]
            held.append(self.dataset)
            return self

        def __exit__(self, *exc):
            assert held.pop() == self.dataset

        def assert_held(self):
            assert tuple(held) == DATASETS

    monkeypatch.setattr(silver, "prepare_silver_day_from_lake", prepare_from_fixture)
    monkeypatch.setattr(day_lake, "PartitionLock", Lock)
    return backend, rows, calls, held


def publish(backend, *, run_id=RUN, expected_input_count=6):
    return day_lake.publish_silver_day(
        backend, reader_id=READER, source_file_id=SOURCE, expected_run_id=BRONZE_RUN,
        run_id=run_id, day=DAY.isoformat(), expected_input_count=expected_input_count,
    )


def test_publishes_both_and_returns_the_prepared_rows(lake, monkeypatch):
    backend, _, calls, held = lake
    prepare = silver.prepare_silver_rows
    prepared = []

    def capture(*args, **kwargs):
        assert kwargs["allowed_event_types"] == {"view", "cart", "purchase"}
        result = prepare(*args, **kwargs)
        prepared.append(result)
        return result

    monkeypatch.setattr(silver, "prepare_silver_rows", capture)
    response = publish(backend)
    assert list(response) == ["silver", "receipt"]
    assert response["silver"] is prepared[0]
    assert len(calls) == 1 and not held
    receipt = response["receipt"]
    json.dumps(receipt, allow_nan=False)
    assert receipt["stage"] == "complete"
    assert receipt["bronze_version"] == "synthetic-version"
    assert receipt["bronze_verified"] is True
    assert (receipt["run_id"], receipt["day"], receipt["source_file_id"]) == (
        RUN, DAY.isoformat(), SOURCE,
    )
    assert receipt["counts"] == {"input": 6, "silver": 4, "quarantine": 1, "retransmission": 1}
    assert receipt["quality_summary"] == {
        "quality_flag_counts": {"content_duplicate_suspect": 2, "price_nonpositive": 1},
        "quarantine_reason_counts": {"event_type_not_allowed": 1},
    }
    for dataset, expected, rows in zip(
        DATASETS, (4, 1), (prepared[0].silver_rows, prepared[0].quarantine_rows), strict=True,
    ):
        output = receipt["datasets"][dataset]
        assert output["status"] == "published" and output["verified"] is True
        assert output["row_count"] == expected
        with backend.reading(READER, dataset, PARTITION) as (manifest, files):
            assert manifest.version == RUN
            assert output["manifest"]["files"] == manifest.files
            with pq.ParquetFile(files[0]) as parquet:
                contents = parquet.read().to_pylist()
            assert contents == rows


@pytest.mark.parametrize(("expected", "origin", "stage"), [
    (5, "real", "input_count"), (6, "synthetic", "prepare_silver"),
])
def test_rejects_input_before_any_staging(lake, monkeypatch, expected, origin, stage):
    backend, rows, _, _ = lake
    rows[-1]["data_origin"] = origin
    monkeypatch.setattr(backend, "staging_dir", lambda *args: pytest.fail("예기치 않은 staging"))
    with pytest.raises(day_lake.SilverDayPublicationError) as raised:
        publish(backend, expected_input_count=expected)
    assert raised.value.receipt["stage"] == stage
    assert all(output["status"] == "not_published" for output in raised.value.receipt["datasets"].values())


def test_staging_conflict_preserves_foreign_candidate(lake):
    backend, _, _, _ = lake
    candidate = backend.staging_dir(DATASETS[1], PARTITION, RUN) / "another.parquet"
    candidate.touch()
    with pytest.raises(day_lake.SilverDayPublicationError) as raised:
        publish(backend)
    assert raised.value.receipt["stage"] == "preflight"
    assert candidate.read_bytes() == b""
    assert backend.list_versions(DATASETS[0], PARTITION) == []


def test_same_run_stops_before_replacing_either_pointer(lake):
    backend, _, _, _ = lake
    original = publish(backend)["receipt"]["datasets"]
    with pytest.raises(day_lake.SilverDayPublicationError) as raised:
        publish(backend)
    assert raised.value.receipt["stage"] == "preflight"
    for dataset in DATASETS:
        with backend.reading(READER, dataset, PARTITION) as (manifest, _):
            assert manifest.published_at == original[dataset]["manifest"]["published_at"]


@pytest.mark.parametrize("after_replace", [False, True])
def test_second_publish_failure_reports_each_pointer(lake, monkeypatch, after_replace):
    backend, _, _, held = lake
    previous = "previous"
    publish(backend, run_id=previous)
    actual_publish = backend.publish

    def fail():
        raise OSError("synthetic-private-message")

    def injected(dataset, partition, run_id, *, lock):
        if dataset == DATASETS[0]:
            return actual_publish(dataset, partition, run_id, lock=lock)
        if after_replace:
            actual_publish(dataset, partition, run_id, lock=lock)
            fail()
        return actual_publish(dataset, partition, run_id, lock=lock,
                              _hooks={"before_pointer_replace": fail})

    monkeypatch.setattr(backend, "publish", injected)
    with pytest.raises(day_lake.SilverDayPublicationError) as raised:
        publish(backend)
    error = raised.value
    receipt = error.receipt
    assert receipt["stage"] == "publish_quarantine_silver"
    assert receipt["datasets"][DATASETS[0]]["status"] == "published"
    assert receipt["datasets"][DATASETS[0]]["verified"] is True
    assert receipt["datasets"][DATASETS[1]]["status"] == (
        "published" if after_replace else "not_published"
    )
    assert "synthetic-private-message" not in "".join(traceback.format_exception(error))
    assert "synthetic-private-message" not in json.dumps(receipt, allow_nan=False)
    assert not held
    for dataset, version in zip(DATASETS, (RUN, RUN if after_replace else previous), strict=True):
        with backend.reading(READER, dataset, PARTITION) as (manifest, _):
            assert manifest.version == version


def test_writer_failure_cleans_own_files_under_both_locks(lake, monkeypatch):
    backend, _, _, held = lake
    actual_write = pq.write_table
    attempts = Counter()

    def fail_second(table, stream, *args, **kwargs):
        assert tuple(held) == DATASETS
        attempts["write"] += 1
        if attempts["write"] == 2:
            raise OSError("synthetic-write-failure")
        return actual_write(table, stream, *args, **kwargs)

    monkeypatch.setattr(pq, "write_table", fail_second)
    with pytest.raises(day_lake.SilverDayPublicationError) as raised:
        publish(backend)
    assert raised.value.receipt["stage"] == "write_candidates"
    assert not held
    for dataset in DATASETS:
        candidate = backend.staging_dir(dataset, PARTITION, RUN) / "part-000000.parquet"
        assert not candidate.exists()
        assert backend.list_versions(dataset, PARTITION) == []


def test_validates_both_candidate_footers_before_publication(lake, monkeypatch):
    backend, _, _, _ = lake
    publish(backend, run_id="previous")
    write = silver.write_silver_candidates

    def wrong_row_count(*args, **kwargs):
        paths = write(*args, **kwargs)
        candidate = paths[DATASETS[1]]
        with pq.ParquetFile(candidate) as parquet:
            empty = parquet.read().slice(0, 0)
        pq.write_table(empty, candidate)
        return paths

    monkeypatch.setattr(silver, "write_silver_candidates", wrong_row_count)
    with pytest.raises(day_lake.SilverDayPublicationError) as raised:
        publish(backend)
    assert raised.value.receipt["stage"] == "validate_candidates"
    for dataset in DATASETS:
        assert backend.list_versions(dataset, PARTITION) == ["previous"]
        with backend.reading(READER, dataset, PARTITION) as (manifest, _):
            assert manifest.version == "previous"

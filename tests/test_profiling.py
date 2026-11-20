"""합성 writer·A 게시본을 실제 스냅샷 API와 DuckDB로 읽는다."""
from contextlib import contextmanager
import json
from pathlib import Path
from types import SimpleNamespace

import duckdb

import pytest

from ingest.bronze_output import write_bronze_staging
from ingest.identity import source_event_id
from ingest.records import CSVRecord
from lake_io import ActivationState, BronzeChecks, DatasetPolicy, LocalBackend, ManifestError, PathEscapeError
from lake_io import bronze_runs
from test_candidate_protection import local_lock_doubles


SOURCE = "a" * 64
LIMITS = {"max_output_bytes": 10**8, "min_free_bytes": 0}


@pytest.fixture
def backend(lake, local_lock_doubles):
    return LocalBackend(lake, policy=DatasetPolicy("real"))


def event(ts="2020-01-01 00:00:00 UTC", kind="view", *, product="p", category="c",
          code="c.code", brand="b", price="1", user="u", session="s"):
    return [ts, kind, product, category, code, brand, price, user, session]


def publish(backend, run, fields, *, declared=None):
    records = (
        CSVRecord(SOURCE, number, source_event_id(SOURCE, number), values)
        for number, values in enumerate(fields, 1)
    )
    written = write_bronze_staging(backend, run, SOURCE, records, batch_rows=2, **LIMITS)
    outputs = {key: stats.rows for key, stats in written.partitions.items()}
    if declared is not None:
        outputs = declared
    result = bronze_runs.publish_bronze_run(
        backend, run, SOURCE, outputs=outputs, conninfo="fake-lock-only",
        checks=BronzeChecks(sum(outputs.values()), True, True, True, True), **LIMITS,
    )
    assert result.state is ActivationState.CONFIRMED


def profile(backend, **overrides):
    from ingest.profiling import profile_bronze_snapshot

    options = {"expected_month": "2020-01", "workspace_run_id": "profile-fixture",
               "memory_limit_bytes": 64 * 1024**2, "max_spill_bytes": 64 * 1024**2}
    return profile_bronze_snapshot(backend, SOURCE, **(options | overrides))


def test_only_active_run_and_exact_outside_locations(backend, monkeypatch):
    publish(backend, "obsolete", [
        event("2019-12-31 00:00:00 UTC", "obsolete-type"), event(kind="obsolete-type"),
    ])
    publish(backend, "current", [event(), event("2020-02-01 00:00:00 UTC"), event(ts="")])
    snapshot_path = backend.data / "bronze_real" / "event_date=2020-02-01" / "v=current"
    before = tree_bytes(backend)
    original_connect = duckdb.connect
    scans = []

    @contextmanager
    def connect(database, *, config):
        with original_connect(database, config=config) as actual:
            class TracedConnection:
                def __getattr__(self, name):
                    return getattr(actual, name)

                def read_parquet(self, paths, *, hive_partitioning, filename):
                    assert hive_partitioning is False and filename is True
                    scans.append(paths)
                    return actual.read_parquet(paths, hive_partitioning=hive_partitioning, filename=filename)

            yield TracedConnection()

    def forbidden(*args, **kwargs):
        pytest.fail("프로파일이 게시 또는 디렉터리 glob을 호출했습니다")

    with monkeypatch.context() as patch:
        patch.setattr(duckdb, "connect", connect)
        patch.setattr(backend, "publish", forbidden)
        patch.setattr(backend, "_publish", forbidden)
        patch.setattr(bronze_runs, "publish_bronze_run", forbidden)
        patch.setattr(type(backend.data), "glob", forbidden)
        patch.setattr(type(backend.data), "rglob", forbidden)
        report = profile(backend)

    assert scans == [
        [str(backend.data / "bronze_real" / "event_date=2020-01-01" / "v=current" / "part-000000.parquet"),
         str(snapshot_path / "part-000000.parquet")],
        [str(backend.data / "quarantine_bronze_split" / f"source_file_id={SOURCE}"
             / "v=current" / "part-000000.parquet")],
    ]
    assert report["snapshot_run_id"] == "current"
    assert report["reconciliation"] == {"source_records": 3, "bronze_rows": 2, "quarantine_rows": 1}
    assert report["dates"] == [{"event_date": "2020-01-01", "rows": 1},
                               {"event_date": "2020-02-01", "rows": 1}]
    assert report["outside_expected_month"] == {
        "rows": 1,
        "partitions": [{
            "dataset": "bronze_real", "partition": "event_date=2020-02-01",
            "version": "current", "rows": 1,
            "files": [{"path": str(snapshot_path / "part-000000.parquet"), "rows": 1}],
        }],
    }
    assert report["quarantine_reasons"] == [{"reason_code": "event_time_missing", "rows": 1}]
    assert {row["event_type"] for row in report["event_types"]} == {"view"}
    assert json.loads(json.dumps(report, allow_nan=False)) == report
    assert tree_bytes(backend) == before
    assert not (backend.data / "_staging" / "profile-fixture").exists()


def tree_bytes(backend):
    return {path.relative_to(backend.root): path.read_bytes()
            for path in backend.root.rglob("*") if path.is_file()}


def test_event_month_missing_concentration_duplicates_and_price(backend):
    repeated = event(price="01.20", code="", brand=" \t")
    publish(backend, "counts", [
        repeated, repeated, event(kind="other", price="불가", category="", code="\u00a0"),
        event("2020-02-03 00:00:00 UTC", "purchase", price="0", brand="  "),
        event(kind="", price="Infinity", brand="", user="v"),
        event(kind=" ", price=" ", brand="", user="v"),
        event(price="-1e308", user="v"), event(price="1e308", user="v"),
    ])
    report = profile(backend)
    event_types = {(row["month"], row["event_type"]): (row["rows"], row["share"])
                   for row in report["event_types"]}
    assert event_types == {
        ("2020-01", "view"): (4, 4 / 7), ("2020-01", "other"): (1, 1 / 7),
        ("2020-01", ""): (1, 1 / 7), ("2020-01", " "): (1, 1 / 7),
        ("2020-02", "purchase"): (1, 1.0),
    }
    assert report["missing"]["brand"] == {"empty": 2, "whitespace": 3, "null": 0, "present": 3}
    assert report["missing"]["category_code"]["whitespace"] == 1
    assert {"state": "present", "value": "c", "rows": 7, "share": 7 / 8} in report["concentration"]["category_id"]
    assert {"state": "whitespace", "value": None, "rows": 3, "share": 3 / 8} in report["concentration"]["brand"]
    assert report["duplicates"] == {
        "groups": 1, "rows": 2, "excess_rows": 1, "row_share": 2 / 8, "excess_row_share": 1 / 8,
    }
    assert report["price"]["unparseable_rows"] == 2
    assert report["price"]["zero_rows"] == 1
    assert report["price"]["numeric"]["observations"] == 5
    assert report["price"]["numeric"]["minimum"] == -1e308
    assert report["price"]["numeric"]["maximum"] == 1e308
    assert report["users"]["events_per_user"]["observations"] == 2
    assert report["users"]["events_per_user"]["maximum"] == 4
    json.dumps(report, allow_nan=False)


def test_raw_session_collisions_gaps_and_purchase_structure(backend):
    publish(backend, "sessions", [
        event("2020-01-01 23:59:59 UTC", "cart", user="sensitive-user-one", session="sensitive-session"),
        event("2020-01-04 00:00:00 UTC", "view", user="sensitive-user-one", session="sensitive-session"),
        event("2020-01-04 00:00:00 UTC", "purchase", user="sensitive-user-one", session="sensitive-session"),
        event("2020-01-04 00:00:00 UTC", "purchase", user="sensitive-user-one", session="sensitive-session"),
        event("2020-01-04 00:00:01 UTC", "purchase", product="", user="sensitive-user-one", session="sensitive-session"),
        event(kind="purchase", user="sensitive-user-two", session="sensitive-session"),
        event(kind="purchase", user="", session="sensitive-session"),
        event(kind="purchase", session=" \t"),
        event(kind="purchase", user="  ", session=""),
        event(user="", session="unlinked"),
        event(session="unique"),
    ])
    report = profile(backend)
    sessions = report["sessions"]
    assert sessions["raw_id_reuse"] == {
        "raw_ids": 3, "multi_user_ids": 1, "rows_using_multi_user_ids": 7,
        "ids_with_missing_user_rows": 2, "ids_without_known_user": 1,
        "distinct_users_per_raw_id": [
            {"distinct_users": 0, "raw_ids": 1},
            {"distinct_users": 1, "raw_ids": 1},
            {"distinct_users": 2, "raw_ids": 1},
        ],
    }
    assert sessions["rows_without_raw_session_id"] == 2
    assert sessions["rows_without_user_id"] == 3
    assert sessions["rows_without_usable_pair"] == 4
    assert sessions["event_count"]["observations"] == 3
    assert sessions["event_count"]["maximum"] == 5
    assert sessions["duration_seconds"]["maximum"] == 172802
    assert sessions["max_inactive_utc_days"] == {
        "observations": 3, "minimum": 0, "q1": 0, "median": 0, "q3": 2, "maximum": 2,
    }
    purchases = sessions["purchases"]
    assert purchases["all_purchase_rows"] == 7
    assert purchases["rows_without_usable_session"] == 3
    assert purchases["same_session"] == {
        "eligible_rows": 4, "without_cart_rows": 1, "without_view_rows": 1,
        "without_cart_share": 0.25, "without_view_share": 0.25,
    }
    assert purchases["prior_same_product"] == {
        "eligible_rows": 3, "without_cart_rows": 1, "without_view_rows": 3,
        "without_cart_share": 1 / 3, "without_view_share": 1.0,
        "excluded_rows_in_usable_sessions": 1,
    }
    multi = purchases["multi_purchase_sessions"]
    assert multi["purchase_rows"]["maximum"] == 3
    assert multi["same_product_same_instant_extra_rows"]["maximum"] == 1
    assert multi["purchase_rows_without_product"]["maximum"] == 1
    assert "sensitive-" not in json.dumps(report)


def test_product_attribute_changes_and_same_instant_ambiguity(backend):
    def observed(day, brand, category, product="sensitive-product"):
        return event(f"2020-01-{day:02} 00:00:00 UTC", brand=brand, category=category, product=product)

    publish(backend, "attributes", [
        observed(1, " ", "C"), observed(2, "A", "C"), observed(3, "B", "D"),
        observed(4, "A", ""), observed(5, "A", "C"), observed(5, "B", "C"),
        observed(5, "", "E"), observed(6, "", "C"), observed(7, "A", "C"),
        observed(8, "", "C"), observed(8, "other", "other", product=" "),
    ])
    products = profile(backend)["product_attributes"]
    assert products["rows_without_product_id"] == 1
    brand = products["brand"]
    assert brand["products"] == brand["products_with_missing"] == brand["products_with_variation"] == 1
    assert brand["distinct_values"]["maximum"] == 2
    assert brand["conflicting_instants"]["maximum"] == 1
    assert brand["mixed_missing_present_instants"]["maximum"] == 1
    assert brand["observed_value_changes"]["maximum"] == 2
    assert brand["missing_to_present"]["maximum"] == 2
    assert brand["present_to_missing"]["maximum"] == 1
    category = products["category_id"]
    assert category["distinct_values"]["maximum"] == 3
    assert category["conflicting_instants"]["maximum"] == 1
    assert category["mixed_missing_present_instants"]["maximum"] == 0
    assert category["observed_value_changes"]["maximum"] == 1
    assert category["missing_to_present"]["maximum"] == 0
    assert category["present_to_missing"]["maximum"] == 1
    assert "sensitive-product" not in json.dumps(products)


@pytest.mark.parametrize("fields, quarantine_rows", [([], 0), ([event(ts="")], 1)])
def test_empty_bronze_has_zero_observations_and_null_distributions(backend, fields, quarantine_rows):
    publish(backend, "before-empty", [event()])
    publish(backend, "empty", fields)
    report = profile(backend)
    assert report["reconciliation"] == {
        "source_records": quarantine_rows, "bronze_rows": 0, "quarantine_rows": quarantine_rows,
    }
    assert report["dates"] == report["event_types"] == []
    assert report["sessions"]["event_count"]["observations"] == 0
    assert report["sessions"]["purchases"]["same_session"]["without_cart_share"] is None
    assert report["price"]["numeric"]["median"] is None
    assert report["product_attributes"]["brand"]["distinct_values"]["observations"] == 0


@pytest.mark.parametrize("wrong_dataset", ["bronze_real", "quarantine_bronze_split"])
def test_actual_row_counts_fail_closed_and_release_pins(backend, wrong_dataset):
    outputs = {
        ("bronze_real", "event_date=2020-01-01"): 1,
        ("quarantine_bronze_split", f"source_file_id={SOURCE}"): 1,
    }
    key = next(key for key in outputs if key[0] == wrong_dataset)
    outputs[key] = 2
    # 게시 API에 전달된 선언과 승인 writer의 실제 Parquet를 의도적으로 어긋나게 한다.
    publish(backend, "inconsistent", [event(), event(ts="")], declared=outputs)
    before = tree_bytes(backend)

    with pytest.raises(ManifestError, match="실제 Parquet 파티션 행 수"):
        profile(backend)
    assert tree_bytes(backend) == before
    assert not (backend.data / "_staging" / "profile-fixture").exists()


def test_budget_error_occurs_inside_pin_and_cleans_run_workspace(backend, monkeypatch):
    publish(backend, "bounded", [event(price=str(number)) for number in range(8)])
    before = tree_bytes(backend)
    original_connect = duckdb.connect
    calls = []

    def inspect_connect(database, *, config):
        spill = backend.data / "_staging" / "profile-fixture"
        actual = Path(config["temp_directory"])
        assert actual.parent == spill and actual.is_dir()
        assert actual.stat().st_dev == backend.data.stat().st_dev
        assert config["memory_limit"] == "128000B"
        assert config["max_temp_directory_size"] == "0B"
        reader = backend.data / "_manifests" / "_readers" / "profile-fixture"
        assert sum(path.is_file() for path in reader.rglob("*")) == 1
        calls.append(actual)
        return original_connect(database, config=config)

    monkeypatch.setattr(duckdb, "connect", inspect_connect)
    with pytest.raises(duckdb.OutOfMemoryException):
        profile(backend, memory_limit_bytes=128000, max_spill_bytes=0)
    assert len(calls) == 1
    assert not calls[0].parent.exists()
    assert tree_bytes(backend) == before


def test_duplicate_report_contains_row_ratios(backend):
    repeated = event()
    publish(backend, "ratios", [repeated, repeated, event(price="2")])
    duplicate = profile(backend)["duplicates"]
    assert duplicate["row_share"] == 2 / 3
    assert duplicate["excess_row_share"] == 1 / 3


def test_staging_on_a_different_device_never_opens_duckdb(backend, monkeypatch):
    publish(backend, "other-device", [event()])
    before = tree_bytes(backend)
    staging = backend.data / "_staging"
    original_stat = Path.stat

    def stat(path, *, follow_symlinks=True):
        result = original_stat(path, follow_symlinks=follow_symlinks)
        if path == staging and follow_symlinks:
            return SimpleNamespace(st_mode=result.st_mode, st_dev=result.st_dev + 1)
        return result

    def forbidden(*args, **kwargs):
        pytest.fail("별도 장치의 staging에서 DuckDB를 열었습니다")

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(duckdb, "connect", forbidden)
    with pytest.raises(PathEscapeError, match="data 파일시스템"):
        profile(backend)
    assert tree_bytes(backend) == before
    assert not (staging / "profile-fixture").exists()


def test_in_use_workspace_is_preserved(backend):
    publish(backend, "active", [event()])
    occupied = backend.staging_dir("bronze_real", "event_date=2020-01-01", "profile-fixture")
    (occupied / "other-work").write_bytes(b"keep")
    before = tree_bytes(backend)
    with pytest.raises(FileExistsError):
        profile(backend)
    assert tree_bytes(backend) == before

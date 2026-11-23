"""월 완료 확인과 명시적으로 허용한 합성 원천 분할을 검증한다."""

import os
from unittest.mock import Mock

import psycopg
import pytest

from ingest import __main__ as legacy_cli, stage3_monthly as monthly
from lake_io import BronzeChecks, BronzeRun, DatasetPolicy, LocalBackend, ManifestError, active_bronze_run
from lake_io.bronze_runs import BronzeOutput
from test_monthly_pipeline import (  # noqa: F401
    CODE_VERSION, LIMITS, csv_bytes, local_lock_doubles, store,
)


MONTH = "2019-10"
FIXTURE_MONTH = "2019-11"
FIXTURE_SOURCE = "a" * 64
FIXTURE_RUN = "stage3-monthly-fixture-001"
CONNINFO_ENV = "STAGE3_MONTHLY_TEST_CONNINFO"


def _split_args(root, source, run_id, raw_name="fixture.csv.gz"):
    options = {
        "lake_root": root, "raw_name": raw_name, "expected_sha256": source,
        "run_id": run_id, "code_version": CODE_VERSION, "conninfo_env": CONNINFO_ENV,
        **LIMITS,
    }
    return [
        token for key, value in options.items()
        for token in (f"--{key.replace('_', '-')}", str(value))
    ]


@pytest.fixture
def no_split(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("월 완료 확인 중 분할 경로에 진입했습니다.")

    legacy_main = Mock(side_effect=fail)
    monkeypatch.setattr(legacy_cli, "main", legacy_main)
    monkeypatch.setattr(psycopg, "connect", fail)
    return legacy_main


def test_completed_month_checks_public_metadata_without_writes(tmp_path, monkeypatch, no_split):
    root = tmp_path / "lake"
    active = BronzeRun(
        monthly.BRONZE_RUN, monthly.SOURCE_FILE_ID,
        (BronzeOutput("bronze_real", "event_date=2019-10-02", monthly.BRONZE_RUN, (), 1),),
        1, 0, BronzeChecks(1, True, True, True, True), True,
    )

    def lookup(backend, source):
        assert isinstance(backend, LocalBackend)
        assert backend.root == root and backend.policy == DatasetPolicy("real")
        assert source == monthly.SOURCE_FILE_ID
        return active

    read_active = Mock(side_effect=lookup)
    monkeypatch.setattr(monthly, "active_bronze_run", read_active)
    expected = {"status": "already_complete", "run_id": monthly.BRONZE_RUN, "month": MONTH}

    assert monthly.check_completed_month(root) == expected
    assert read_active.call_count == 1
    assert monthly.run_month(
        lake_root=root, month=MONTH, source_file_id=monthly.SOURCE_FILE_ID,
        expected_run_id=monthly.BRONZE_RUN,
        split_args=_split_args(root, monthly.SOURCE_FILE_ID, monthly.BRONZE_RUN),
    ) == expected
    assert read_active.call_count >= 2
    assert not root.exists()


@pytest.mark.parametrize("active_state", ["mismatch", "uncertain", "missing"])
def test_known_october_fails_without_splitting(tmp_path, monkeypatch, no_split, active_state):
    root = tmp_path / "lake"

    def lookup(backend, source):
        assert source == monthly.SOURCE_FILE_ID
        if active_state == "uncertain":
            raise ManifestError("합성 활성 메타데이터 조회 오류")
        if active_state == "mismatch":
            return BronzeRun(
                "unexpected-active", source,
                (BronzeOutput("bronze_real", "event_date=2019-10-02", "unexpected-active", (), 1),),
                1, 0, BronzeChecks(1, True, True, True, True), True,
            )
        return None

    read_active = Mock(side_effect=lookup)
    monkeypatch.setattr(monthly, "active_bronze_run", read_active)

    with pytest.raises((RuntimeError, ValueError)):
        monthly.check_completed_month(root)
    read_active.assert_called_once()
    read_active.reset_mock()

    with pytest.raises((RuntimeError, ValueError)):
        monthly.run_month(
            lake_root=root, month=MONTH, source_file_id=monthly.SOURCE_FILE_ID,
            expected_run_id=monthly.BRONZE_RUN,
            split_args=_split_args(root, monthly.SOURCE_FILE_ID, monthly.BRONZE_RUN),
        )
    read_active.assert_called()
    assert not root.exists()


def test_uncertain_new_source_lookup_does_not_trigger_split(tmp_path, monkeypatch, no_split):
    root = tmp_path / "lake"
    lookup = Mock(side_effect=ManifestError("합성 활성 메타데이터 조회 오류"))
    monkeypatch.setattr(monthly, "active_bronze_run", lookup)

    with pytest.raises((RuntimeError, ValueError)):
        monthly.run_month(
            lake_root=root, month=FIXTURE_MONTH, source_file_id=FIXTURE_SOURCE,
            expected_run_id=FIXTURE_RUN, split_args=_split_args(root, FIXTURE_SOURCE, FIXTURE_RUN),
        )
    lookup.assert_called_once()
    assert not root.exists()


@pytest.mark.parametrize("option", ["--lake-root", "--expected-sha256", "--run-id"])
def test_new_month_rejects_split_args_with_different_identity(tmp_path, no_split, option):
    root = tmp_path / "lake"
    argv = _split_args(root, FIXTURE_SOURCE, FIXTURE_RUN)
    other = {"--lake-root": str(tmp_path / "other"), "--expected-sha256": "b" * 64,
             "--run-id": "other-run"}
    argv[argv.index(option) + 1] = other[option]

    with pytest.raises((RuntimeError, ValueError)):
        monthly.run_month(
            lake_root=root, month=FIXTURE_MONTH, source_file_id=FIXTURE_SOURCE,
            expected_run_id=FIXTURE_RUN, split_args=argv,
        )
    assert not root.exists()
    assert not (tmp_path / "other").exists()


@pytest.mark.parametrize("timestamps", [
    pytest.param(("2019-11-01 00:00:00 UTC", "2019-12-01 00:00:00 UTC"), id="month-mismatch"),
    pytest.param(("invalid-timestamp",), id="month-unconfirmed"),
])
def test_new_source_month_rejected_before_legacy_cli_or_write(tmp_path, no_split, timestamps):
    root = tmp_path / "lake"
    backend = LocalBackend(root, policy=DatasetPolicy("real"))
    rows = [
        [timestamp, "view", "7", "42", "", "fixture", "12.34", "10", "s1"]
        for timestamp in timestamps
    ]
    raw, source = store(backend, tmp_path, "gzip", csv_bytes(rows))
    assert active_bronze_run(backend, source) is None
    assert not backend.data.exists()

    def lake_state():
        # 읽기로 바뀔 수 있는 접근 시각을 제외하고 임시 lake의 경로와 수정 시각을 비교한다.
        return {
            path: (info.st_ino, info.st_mtime_ns, info.st_ctime_ns)
            for path in (root, *root.rglob("*"))
            for info in (path.stat(),)
        }

    before = lake_state()
    with pytest.raises((RuntimeError, ValueError)):
        monthly.run_month(
            lake_root=root, month=FIXTURE_MONTH, source_file_id=source,
            expected_run_id=FIXTURE_RUN, split_args=_split_args(root, source, FIXTURE_RUN, raw.name),
        )

    no_split.assert_not_called()
    assert lake_state() == before
    assert not backend.data.exists()
    assert active_bronze_run(backend, source) is None


@pytest.mark.skipif(
    os.environ.get("RUN_S3_MONTHLY_SPLIT_FIXTURE") != "1",
    reason="부모 실행 전용 합성 원천 분할 시험",
)
def test_new_source_splits_once_through_legacy_cli(tmp_path, monkeypatch, local_lock_doubles):
    # 고정 CSV 세 레코드와 gzip 한 개로 임시 lake 안의 실제 분할 및 게시를 검증한다.
    rows = [
        ["2019-11-01 00:00:00 UTC", "view", "7", "42", "", "fixture", "12.34", "10", "s1"],
        ["2019-11-02 00:00:00 UTC", "cart", "8", "42", "", "fixture", "23.45", "10", "s1"],
        ["", "열 수 오류"],
    ]
    root = tmp_path / "lake"
    backend = LocalBackend(root, policy=DatasetPolicy("real"))
    raw, source = store(backend, tmp_path, "gzip", csv_bytes(rows), stem="stage3-fixture")
    monkeypatch.setenv(CONNINFO_ENV, "fixture-only")

    def forbid_pg(*args, **kwargs):
        pytest.fail("합성 월분할 시험이 실제 PostgreSQL 접속을 시도했습니다.")

    monkeypatch.setattr(psycopg, "connect", forbid_pg)
    assert active_bronze_run(backend, source) is None
    legacy_main = Mock(wraps=legacy_cli.main)
    monkeypatch.setattr(legacy_cli, "main", legacy_main)
    argv = _split_args(root, source, FIXTURE_RUN, raw.name)

    receipt = monthly.run_month(
        lake_root=root, month=FIXTURE_MONTH, source_file_id=source,
        expected_run_id=FIXTURE_RUN, split_args=argv,
    )

    legacy_main.assert_called_once_with(argv)
    assert receipt == {"status": "split_complete", "run_id": FIXTURE_RUN, "month": FIXTURE_MONTH}
    active = active_bronze_run(backend, source)
    assert active is not None and active.run_id == FIXTURE_RUN
    assert (active.bronze_rows, active.quarantine_rows) == (2, 1)
    assert active.checks.csv_structure_ok and active.row_total_verified
    assert {
        output.partition for output in active.outputs if output.dataset == "bronze_real"
    } == {"event_date=2019-11-01", "event_date=2019-11-02"}
    assert local_lock_doubles == []

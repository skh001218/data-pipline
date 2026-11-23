"""월 완료 뒤 활성 silver 메타데이터를 확인하는 Stage 3 연결 시험."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ingest import stage3_day_run as runner
from lake_io import DatasetPolicy, LocalBackend, ManifestError, lock_key


DAY = date(2019, 10, 2)
PARTITION = f"event_date={DAY}"
PRIOR = "fixture-prior"
NEW = "fixture-new"


@pytest.fixture
def preflight(tmp_path, monkeypatch):
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))
    calls = Mock()
    calls.month.return_value = {"status": "already_complete"}
    monkeypatch.setattr(runner, "_validate_lake_root", lambda path: path)
    monkeypatch.setattr(runner, "check_completed_month", calls.month)
    monkeypatch.setattr(runner, "_publish_silver", calls.silver)
    monkeypatch.setattr(runner, "connect", calls.pg)
    return backend, calls


def seed_manifest(backend, dataset, version):
    if version is None:
        return
    staging = backend.staging_dir(dataset, PARTITION, version)
    # preflight는 메타데이터만 조회하므로 데이터 파일은 합성 바이트를 사용한다.
    (staging / "fixture.bin").write_bytes(b"fixture")
    lock = SimpleNamespace(held=True, key=lock_key(dataset, PARTITION), assert_held=Mock())
    backend.publish(dataset, PARTITION, version, lock=lock)


@pytest.mark.parametrize(("silver_version", "quarantine_version", "prior"), [
    pytest.param(PRIOR, PRIOR, None, id="missing-prior"),
    pytest.param(PRIOR, None, None, id="missing-prior-with-one-active"),
    pytest.param(PRIOR, None, PRIOR, id="missing-active-quarantine"),
    pytest.param(PRIOR, "fixture-other", PRIOR, id="split-active-versions"),
    pytest.param("fixture-other", "fixture-other", PRIOR, id="wrong-prior"),
    pytest.param(None, None, PRIOR, id="prior-with-no-active-versions"),
])
def test_inconsistent_active_manifests_hold_before_settings(
    tmp_path, preflight, silver_version, quarantine_version, prior,
):
    backend, calls = preflight
    seed_manifest(backend, "silver_events", silver_version)
    seed_manifest(backend, "quarantine_silver", quarantine_version)

    receipt = runner.run_day(
        lake_root=backend.root, output_dir=tmp_path / "output", run_id=NEW,
        processed_date=DAY, range_end_date=date(2019, 10, 31),
        settings_provider=calls.settings, equivalence_prior_run=prior,
    )

    assert receipt["status"] == "hold"
    assert receipt["silver"]["status"] == "not_started"
    calls.month.assert_called_once_with(backend.root)
    calls.settings.assert_not_called()
    calls.silver.assert_not_called()
    calls.pg.assert_not_called()


def test_unreadable_manifest_holds_after_month_before_settings(tmp_path, preflight, monkeypatch):
    backend, calls = preflight
    observed = []

    def unreadable(self, dataset, partition):
        calls.month.assert_called_once_with(backend.root)
        assert self.root == backend.root and self.policy == backend.policy
        assert partition == PARTITION and dataset in ("silver_events", "quarantine_silver")
        observed.append(dataset)
        raise ManifestError("합성 manifest 조회 실패")

    monkeypatch.setattr(LocalBackend, "manifest", unreadable)

    receipt = runner.run_day(
        lake_root=backend.root, output_dir=tmp_path / "output", run_id=NEW,
        processed_date=DAY, range_end_date=date(2019, 10, 31),
        settings_provider=calls.settings,
    )

    assert observed
    assert receipt["status"] == "hold"
    assert receipt["silver"]["status"] == "not_started"
    calls.settings.assert_not_called()
    calls.silver.assert_not_called()
    calls.pg.assert_not_called()


@pytest.mark.parametrize("prior", ["invalid=prior", NEW])
def test_invalid_prior_stops_before_settings(tmp_path, preflight, prior):
    backend, calls = preflight
    # 두 활성 버전이 입력과 일치해도 Stage 3 run ID 규칙을 검증해야 한다.
    seed_manifest(backend, "silver_events", prior)
    seed_manifest(backend, "quarantine_silver", prior)

    receipt = runner.run_day(
        lake_root=backend.root, output_dir=tmp_path / "output", run_id=NEW,
        processed_date=DAY, range_end_date=date(2019, 10, 31),
        settings_provider=calls.settings, equivalence_prior_run=prior,
    )

    assert receipt["status"] == "hold"
    assert receipt["silver"]["status"] == "not_started"
    calls.settings.assert_not_called()
    calls.silver.assert_not_called()
    calls.pg.assert_not_called()

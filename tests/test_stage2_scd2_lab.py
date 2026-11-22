"""SCD2 전용 프로젝트와 호출 순서를 접속 없이 검증한다."""

from pathlib import Path


PROJECT = Path(__file__).resolve().parents[1] / "dbt" / "stage2_scd2"


def test_timestamp_snapshot_uses_shared_source_and_explicit_tombstone():
    """전용 프로젝트에서 원천 갱신 시각과 명시적 tombstone을 사용한다."""
    snapshot = (PROJECT / "snapshots" / "dim_product_scd2_a.sql").read_text(encoding="utf-8")
    assert "{% snapshot dim_product_scd2_a %}" in snapshot
    assert "strategy='timestamp'" in snapshot
    assert "unique_key='product_id'" in snapshot
    assert "updated_at='updated_at'" in snapshot
    assert "hard_deletes='ignore'" in snapshot
    assert "is_deleted" in snapshot
    assert "source('stage2_scd2', 'products')" in snapshot
    assert "snapshot_get_time" not in snapshot
    sources = (PROJECT / "models" / "sources.yml").read_text(encoding="utf-8")
    assert "var('stage2_source_schema')" in sources
    assert "var('stage2_source_table')" in sources


def test_dbt_calls_keep_distinct_redacted_snapshot_logs(tmp_path, monkeypatch):
    """같은 대상의 snapshot 호출마다 별도 실행 기록을 남긴다."""
    import json
    import subprocess

    import pytest

    from ingest import scd2_lab

    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, b"out fixture-secret", b"err fixture-secret")

    monkeypatch.setattr(scd2_lab.subprocess, "run", run)
    injected = {"DBT_STAGE2_PROFILE": "fake", "DBT_ENV_SECRET_STAGE2_PASSWORD": "fixture-secret"}
    for stage in ("snapshot-001", "snapshot-002"):
        scd2_lab.run_dbt("snapshot", stage, "t2_work", "current_rows", "t2_lab", tmp_path, injected)

    for index, (argv, kwargs) in enumerate(calls, 1):
        assert Path(argv[0]).resolve() == Path(scd2_lab.sys.executable).resolve()
        assert argv[4] == "snapshot"
        assert argv[argv.index("--project-dir") + 1] == str(PROJECT)
        assert argv[argv.index("--select") + 1] == "dim_product_scd2_a"
        assert json.loads(argv[argv.index("--vars") + 1]) == {
            "stage2_source_schema": "t2_work",
            "stage2_source_table": "current_rows",
        }
        assert kwargs["env"] == {**injected, "DBT_STAGE2_FIXTURE_SCHEMA": "t2_lab"}
        assert kwargs["timeout"] == 30 and kwargs["shell"] is False
        assert (tmp_path / f"snapshot-{index:03}" / "command.log").read_bytes() == (
            b"status exit=0\nstdout\nout [REDACTED]\nstderr\nerr [REDACTED]\n"
        )

    with pytest.raises(FileExistsError):
        scd2_lab.run_dbt("snapshot", "snapshot-001", "t2_work", "current_rows", "t2_lab", tmp_path, injected)
    assert len(calls) == 2


def test_as_of_and_invariants_count_tombstones_in_half_open_intervals():
    """두 방식의 열을 정규화하고 삭제 구간도 시점 조인에 포함한다."""
    from ingest.scd2_lab import as_of_sql

    query = as_of_sql("t2_lab", "t2_work", "a").as_string()
    assert 'from "t2_lab"."dim_product_scd2_a"' in query
    assert '"dbt_valid_from" as valid_from' in query
    assert '"dbt_valid_to" as valid_to' in query
    assert 'left join "t2_work"."events"' not in query
    assert 'from "t2_work"."events" as e' in query
    assert "e.event_ts >= v.valid_from" in query
    assert "e.event_ts < v.valid_to or v.valid_to is null" in query
    assert "when v.is_deleted then 'deleted'" in query

    test_sql = (PROJECT / "tests" / "scd2_invariants.sql").read_text(encoding="utf-8")
    assert "ref('dim_product_scd2_a')" in test_sql
    assert "ref('dim_product_scd2_b')" in test_sql
    assert "count(v.valid_from) <> 1" in test_sql


def test_comparison_replays_normal_batches_and_records_late_difference(monkeypatch):
    """공유 준비 API 결과를 두 소스에 나누어 보내고 지연 비교를 남긴다."""
    from datetime import UTC, datetime
    from decimal import Decimal

    from ingest import scd2_fixture
    from ingest.scd2_lab import run_scd2_lab

    first, past, following, arrival = (datetime(2025, 1, day, tzinfo=UTC) for day in range(1, 5))
    versions = [
        (" p ", Decimal("1.000000000000000001"), "initial", None, False, first, following),
        (" p ", Decimal("1.000000000000000001"), "initial", None, False, first, past),
        (" p ", None, "late", None, False, past, following),
        (" p ", None, "current", None, False, following, None),
    ]
    normal = [{"snapshot_ts": first}, {"snapshot_ts": following}]
    late = {"snapshot_ts": arrival}
    initial = {"updated_at": first}
    current = {"updated_at": following}
    historical = {"updated_at": past}

    def prepare(snapshots):
        """각 입력에 대한 공유 준비 결과를 대역으로 제공한다."""
        assert snapshots in (normal, [*normal, late])
        batches = [
            {"current_rows": [initial], "new_changes": [initial], "snapshot_ts": first},
            {"current_rows": [current], "new_changes": [current], "snapshot_ts": following},
        ]
        changes = [initial, current]
        if snapshots[-1] == late:
            batches.append({"current_rows": [historical], "new_changes": [historical], "snapshot_ts": arrival})
            changes.append(historical)
        return {"batches": batches, "changes": changes}

    class Fixture:
        """데이터베이스 없이 조정 순서와 비교 입력을 기록한다."""

        calls = []
        late = False

        def replace_source(self, table, rows):
            self.calls.append(("load", table, rows))

        def dbt(self, command, stage, table):
            self.calls.append((command, stage, table))
            if stage == "late-run":
                self.late = True

        def versions(self, method):
            return [versions[1], versions[2], versions[3]] if self.late and method == "b" else [
                versions[0], versions[3],
            ]

        def events(self, method):
            return []

    monkeypatch.setattr(scd2_fixture, "prepare_scd2_changes", prepare, raising=False)
    fixture = Fixture()
    report = run_scd2_lab(fixture, normal, late)
    assert fixture.calls == [
        ("load", "current_rows", [initial]),
        ("snapshot", "normal-snapshot-001", "current_rows"),
        ("load", "current_rows", [current]),
        ("snapshot", "normal-snapshot-002", "current_rows"),
        ("load", "all_changes", [initial, current]),
        ("run", "normal-run", "all_changes"),
        ("test", "normal-test", "all_changes"),
        ("load", "current_rows", [historical]),
        ("snapshot", "late-snapshot", "current_rows"),
        ("load", "all_changes", [initial, current, historical]),
        ("run", "late-run", "all_changes"),
        ("test", "late-test", "all_changes"),
    ]
    assert report["normal"]["equal"] is True
    assert report["late"]["equal"] is False
    assert report["late"]["a_unchanged"] is True
    assert report["late"]["only_a"][0]["valid_to"] == following
    assert report["late"]["only_b"][1]["brand"] == "late"


def test_model_backup_drop_is_restricted_to_the_owned_lab_target():
    """dbt 표 교체의 백업 정리를 전용 대상과 RESTRICT로 제한한다."""
    from types import SimpleNamespace

    import pytest
    from jinja2 import Environment

    class InvalidRelation(Exception):
        pass

    def reject(message):
        raise InvalidRelation(message)

    macros = (PROJECT / "macros" / "generate_schema_name.sql").read_text(encoding="utf-8")
    template = Environment(extensions=["jinja2.ext.do"]).from_string(macros)
    module = template.make_module({
        "target": SimpleNamespace(schema="t2_lab", database="fixture"),
        "exceptions": SimpleNamespace(raise_compiler_error=reject),
    })
    drop = module.postgres__get_drop_sql
    owned = SimpleNamespace(
        is_table=True, database="fixture", schema="t2_lab", identifier="dim_product_scd2_b__dbt_backup",
        render=lambda: '"fixture"."t2_lab"."dim_product_scd2_b__dbt_backup"',
    )
    assert drop(owned).strip() == (
        'drop table if exists "fixture"."t2_lab"."dim_product_scd2_b__dbt_backup" restrict'
    )
    owned.identifier = "dim_product_scd2_b__dbt_tmp"
    with pytest.raises(InvalidRelation):
        drop(owned)

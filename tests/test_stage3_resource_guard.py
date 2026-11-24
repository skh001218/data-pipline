"""C1 실행 가드에서 메모리와 Docker 조회를 대역으로 확인한다."""

import json
import subprocess
from unittest.mock import Mock

import pytest

from ingest import stage3_resource_guard as guard


BASELINE_ENV = "ELP_STAGE3_EXECUTION_GUARD_JSON"
CONTAINER_ID = "a" * 64
STARTED_AT = "2026-11-19T01:02:03.000000000Z"
BASELINE = {"container_id": CONTAINER_ID, "restart_count": 0, "started_at": STARTED_AT}
INSPECT = {
    "Id": CONTAINER_ID,
    "RestartCount": 0,
    "State": {"Running": True, "OOMKilled": False, "StartedAt": STARTED_AT},
}


@pytest.fixture
def resource_queries(monkeypatch):
    monkeypatch.setenv(BASELINE_ENV, json.dumps(BASELINE))
    meminfo = Mock()
    meminfo.return_value.read_text.return_value = (
        "MemTotal: 16777216 kB\nMemAvailable: 3145728 kB\n"
    )
    inspect = Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(INSPECT), ""))
    monkeypatch.setattr(guard, "Path", meminfo)
    monkeypatch.setattr(guard.subprocess, "run", inspect)
    return meminfo, inspect


def test_allows_matching_baseline_at_memory_threshold(resource_queries):
    meminfo, inspect = resource_queries
    assert isinstance(guard.check_execution_resources(), dict)

    meminfo.assert_called_once_with("/proc/meminfo")
    meminfo.return_value.read_text.assert_called_once()
    inspect.assert_called_once()
    argv = inspect.call_args.args[0]
    assert argv[:2] == ["docker", "inspect"]
    assert argv[-1] == CONTAINER_ID
    template = argv[argv.index("--format") + 1]
    assert ".Config" not in template and ".Env" not in template
    for field in (".Id", ".RestartCount", ".State.Running", ".State.OOMKilled", ".State.StartedAt"):
        assert field in template
    assert inspect.call_args.kwargs["check"] is True
    assert inspect.call_args.kwargs["capture_output"] is True
    assert 0 < inspect.call_args.kwargs["timeout"] <= 10


@pytest.mark.parametrize(
    "meminfo",
    ["MemAvailable: 3145727 kB\n", "MemTotal: 16777216 kB\n", "MemAvailable: 3145728 B\n"],
    ids=["below-threshold", "missing-field", "invalid-unit"],
)
def test_holds_on_insufficient_or_unknown_memory(resource_queries, meminfo):
    read_meminfo, _ = resource_queries
    read_meminfo.return_value.read_text.return_value = meminfo
    with pytest.raises(guard.ResourceHold):
        guard.check_execution_resources()


@pytest.mark.parametrize(
    "change",
    [
        {"Id": "b" * 64},
        {"RestartCount": 1},
        {"State": {**INSPECT["State"], "StartedAt": "2026-11-23T00:00:00Z"}},
        {"State": {**INSPECT["State"], "OOMKilled": True}},
        {"State": {**INSPECT["State"], "Running": False}},
        {"State": {"Running": True, "StartedAt": STARTED_AT}},
    ],
    ids=["id-mismatch", "restart-count", "restart-time", "oom", "stopped", "state-unknown"],
)
def test_holds_on_changed_or_unknown_pg_state(resource_queries, change):
    _, inspect = resource_queries
    inspect.return_value.stdout = json.dumps({**INSPECT, **change})
    with pytest.raises(guard.ResourceHold):
        guard.check_execution_resources()


@pytest.mark.parametrize(
    "value",
    [
        None,
        "{",
        json.dumps({**BASELINE, "container_id": "a" * 63}),
        json.dumps({**BASELINE, "restart_count": -1}),
        json.dumps({**BASELINE, "restart_count": False}),
        json.dumps({**BASELINE, "started_at": ""}),
    ],
    ids=["missing", "malformed", "short-id", "negative-count", "bool-count", "empty-start"],
)
def test_holds_on_missing_or_invalid_pinned_baseline(resource_queries, monkeypatch, value):
    _, inspect = resource_queries
    if value is None:
        monkeypatch.delenv(BASELINE_ENV)
    else:
        monkeypatch.setenv(BASELINE_ENV, value)
    with pytest.raises(guard.ResourceHold):
        guard.check_execution_resources()
    inspect.assert_not_called()


@pytest.mark.parametrize(
    "failure",
    [
        OSError("대역 Docker 조회 실패"),
        subprocess.TimeoutExpired(["docker", "inspect"], 1),
        subprocess.CalledProcessError(1, ["docker", "inspect"]),
    ],
    ids=["os-error", "timeout", "nonzero-exit"],
)
def test_holds_on_failed_docker_inspect(resource_queries, failure):
    _, inspect = resource_queries
    inspect.side_effect = failure
    with pytest.raises(guard.ResourceHold):
        guard.check_execution_resources()


def test_holds_on_malformed_docker_output(resource_queries):
    _, inspect = resource_queries
    inspect.return_value.stdout = "대역 조회 오류 원문"
    with pytest.raises(guard.ResourceHold):
        guard.check_execution_resources()


def test_holds_on_meminfo_read_error(resource_queries):
    meminfo, _ = resource_queries
    meminfo.return_value.read_text.side_effect = OSError("대역 메모리 조회 실패")
    with pytest.raises(guard.ResourceHold):
        guard.check_execution_resources()


def test_processing_budget_is_not_fixed_four_gib():
    """현재 사용량과 과거 peak를 재가산하지 않고 여유 예산만 남긴다."""
    g = 1024 ** 3
    b = guard.calculate_execution_budget(mem_available_bytes=12*g+g//16,
        mem_total_bytes=16*g, pg_connections=4, work_mem_bytes=4*1024**2,
        maintenance_work_mem_bytes=64*1024**2)
    assert b['cap_bytes'] == 6*g
    assert b['system_reserve_bytes'] == 4*g
    assert b['pg_growth_bytes'] == b['other_growth_bytes'] == g
    assert b['swap_max_bytes'] == 0


def test_installation_budget_is_separate():
    """순차 설치는 엔진 묶음 예산 없이 1GiB로 시작한다."""
    g = 1024 ** 3
    b = guard.calculate_execution_budget(mem_available_bytes=5*g,
        mem_total_bytes=16*g, installation_only=True)
    assert b['cap_bytes'] == g
    assert b['pg_growth_bytes'] == b['other_growth_bytes'] == 0


def test_budget_ceiling_new_services_and_pg_growth():
    """8GiB 상한, 새 동시 서비스 배분, 실제 연결 증가식을 적용한다."""
    g = 1024 ** 3
    assert guard.calculate_execution_budget(mem_available_bytes=30*g,
        mem_total_bytes=40*g)['cap_bytes'] == 8*g
    assert guard.calculate_execution_budget(mem_available_bytes=12*g,
        mem_total_bytes=16*g, separate_service_caps=(g,))['cap_bytes'] == 5*g
    assert guard.calculate_execution_budget(mem_available_bytes=16*g,
        mem_total_bytes=16*g, pg_connections=2, work_mem_bytes=g//4,
        maintenance_work_mem_bytes=0)['pg_growth_bytes'] == 2*g


@pytest.mark.parametrize('kwargs', [
    {'mem_available_bytes': 6*1024**3-1, 'mem_total_bytes': 16*1024**3},
    {'mem_available_bytes': True, 'mem_total_bytes': 16*1024**3},
    {'mem_available_bytes': 12*1024**3, 'mem_total_bytes': 16*1024**3, 'pg_connections': -1},
])
def test_policy_budget_fails_closed(kwargs):
    """형식 오류나 1GiB 미만 처리 예산에서는 실행을 허용하지 않는다."""
    with pytest.raises(guard.ResourceHold):
        guard.calculate_execution_budget(**kwargs)

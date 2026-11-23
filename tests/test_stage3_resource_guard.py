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
        "MemTotal: 2000000 kB\nMemAvailable: 1572864 kB\n"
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
    ["MemAvailable: 1572863 kB\n", "MemTotal: 2000000 kB\n", "MemAvailable: 1572864 B\n"],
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

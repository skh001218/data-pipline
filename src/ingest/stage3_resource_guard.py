"""다음 실행의 개발 우선 자원 예산과 날짜/태스크 사이의 PG·가용량을 확인한다."""

import json
import os
from pathlib import Path
import re
import subprocess


_BASELINE_ENV = "ELP_STAGE3_EXECUTION_GUARD_JSON"
_MIN_AVAILABLE_BYTES = 3_221_225_472
_INSPECT_FORMAT = (
    '{"Id":{{json .Id}},"RestartCount":{{json .RestartCount}},'
    '"State":{"Running":{{json .State.Running}},"OOMKilled":{{json .State.OOMKilled}},'
    '"StartedAt":{{json .State.StartedAt}}}'
    '}'
)


class ResourceHold(RuntimeError):
    """실행 직전 자원 조건을 충족하거나 확인할 수 없어 다음 날짜를 보류한다."""


def _unique_json_object(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("JSON 필드가 중복됩니다")
    return fields


def calculate_execution_budget(*, mem_available_bytes, mem_total_bytes,
                               pg_connections=0, work_mem_bytes=0,
                               maintenance_work_mem_bytes=0,
                               separate_service_caps=(), installation_only=False) -> dict:
    """향후 실행 묶음의 강제 상한을 산정한다. 호출자가 cgroup에 적용해야 한다.

    기존 서비스 현재 사용량/과거 PG peak는 MemAvailable에 다시 가산하지 않는다.
    이 함수는 프로세스를 기동·종료하지 않으며 실규모 적합성을 보장하지 않는다.
    """
    values = (mem_available_bytes, mem_total_bytes, pg_connections,
              work_mem_bytes, maintenance_work_mem_bytes)
    if any(type(v) is not int or v < 0 for v in values):
        raise ResourceHold("자원 입력은 비음수 정수여야 합니다")
    if (mem_total_bytes == 0 or mem_available_bytes > mem_total_bytes
            or type(installation_only) is not bool
            or not isinstance(separate_service_caps, (tuple, list))
            or any(type(v) is not int or v < 0 for v in separate_service_caps)):
        raise ResourceHold("자원 입력 또는 새 서비스 상한을 확인할 수 없습니다")
    g = 1024 ** 3
    system = max(4*g, (mem_total_bytes+3)//4)
    # 순차 설치에는 별도의 엔진 묶음 증가 예산을 요구하지 않는다.
    if installation_only:
        if separate_service_caps or mem_available_bytes-system < g:
            raise ResourceHold("순차 1GiB 설치를 위한 시스템 여유가 부족합니다")
        pg_growth = other_growth = new_caps = 0
        cap = g
    else:
        pg_growth = max(g, pg_connections*work_mem_bytes*4 + maintenance_work_mem_bytes)
        other_growth = g
        new_caps = sum(separate_service_caps)
        cap = min(8*g, ((mem_available_bytes-system-pg_growth-other_growth-new_caps)//g)*g)
        if cap < g:
            raise ResourceHold("새 처리 묶음에 배분할 1GiB 이상의 여유가 없습니다")
    return {"cap_bytes": cap, "system_reserve_bytes": system,
            "pg_growth_bytes": pg_growth, "other_growth_bytes": other_growth,
            "separate_service_caps_bytes": new_caps, "swap_max_bytes": 0,
            "oom_group": True, "installation_only": installation_only}


def check_execution_resources() -> dict:
    """고정된 PG 기준과 호스트 가용 메모리를 읽기 전용으로 확인한다."""
    try:
        baseline = json.loads(os.environ.get(_BASELINE_ENV, ""), object_pairs_hook=_unique_json_object)
    except (ValueError, RecursionError):
        raise ResourceHold("PG 기준 JSON을 확인할 수 없습니다") from None

    if not isinstance(baseline, dict) or baseline.keys() != {
        "container_id", "restart_count", "started_at"
    }:
        raise ResourceHold("PG 기준 필드가 올바르지 않습니다")
    container_id = baseline["container_id"]
    restart_count = baseline["restart_count"]
    started_at = baseline["started_at"]
    if (
        not isinstance(container_id, str)
        or re.fullmatch(r"[0-9a-fA-F]{64}", container_id) is None
        or type(restart_count) is not int
        or restart_count < 0
        or not isinstance(started_at, str)
        or not started_at.strip()
    ):
        raise ResourceHold("PG 기준 값이 올바르지 않습니다")

    # 커널이 보고하는 MemAvailable의 kB를 1024바이트 단위로 환산한다.
    try:
        meminfo = Path("/proc/meminfo").read_text(encoding="ascii")
        entries = [line for line in meminfo.splitlines() if line.startswith("MemAvailable:")]
        if len(entries) != 1:
            raise ValueError("MemAvailable 항목을 하나로 확인할 수 없습니다")
        match = re.fullmatch(r"MemAvailable:[ \t]+([0-9]+)[ \t]+kB[ \t]*", entries[0])
        if match is None:
            raise ValueError("MemAvailable 형식을 확인할 수 없습니다")
        available_bytes = int(match[1]) * 1024
    except (OSError, ValueError):
        raise ResourceHold("가용 메모리를 확인할 수 없습니다") from None
    if available_bytes < _MIN_AVAILABLE_BYTES:
        raise ResourceHold("가용 메모리가 3 GiB 미만이므로 다음 배치/날짜를 보류합니다")

    # 지정된 컨테이너의 상태 필드만 읽고 제한 시간은 이 조회에만 적용한다.
    try:
        result = subprocess.run(
            ["docker", "inspect", "--type", "container", "--format", _INSPECT_FORMAT, container_id],
            capture_output=True,
            encoding="utf-8",
            check=True,
            timeout=3,
        )
        observed = json.loads(result.stdout, object_pairs_hook=_unique_json_object)
    except (OSError, subprocess.SubprocessError, ValueError, RecursionError):
        raise ResourceHold("PG 컨테이너 상태를 확인할 수 없습니다") from None

    state = observed.get("State") if isinstance(observed, dict) else None
    if (
        not isinstance(state, dict)
        or observed.get("Id") != container_id
        or type(observed.get("RestartCount")) is not int
        or observed["RestartCount"] != restart_count
        or state.get("StartedAt") != started_at
        or state.get("Running") is not True
        or state.get("OOMKilled") is not False
    ):
        raise ResourceHold("PG 컨테이너의 실행 상태 또는 고정 기준이 일치하지 않습니다")

    return {"status": "ok", "mem_available_bytes": available_bytes}

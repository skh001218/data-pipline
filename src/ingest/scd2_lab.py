"""합성 상품 이력의 두 SCD2 방식을 전용 dbt 프로젝트에서 비교한다."""

from collections import Counter
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import quote, quote_plus
from psycopg import sql


_ROOT = Path(__file__).resolve().parents[2]
_PROJECT = _ROOT / "dbt" / "stage2_scd2"
_NODES = {
    "snapshot": "dim_product_scd2_a",
    "run": "dim_product_scd2_b",
    "test": "scd2_invariants",
}


def _masked_output(data, secrets, *, partial):
    """자식 출력의 비밀값과 시간 초과로 잘린 끝 조각을 가린다."""
    output = data or b""
    if partial:
        size = max(
            (size for secret in secrets for size in range(1, len(secret))
             if output.endswith(secret[:size])),
            default=0,
        )
        if size:
            output = output[:-size] + b"[REDACTED]"
    if secrets:
        pattern = b"|".join(re.escape(secret) for secret in secrets)
        output = re.sub(pattern, b"[REDACTED]", output)
    return output


def run_dbt(command, stage, source_schema, source_table, target_schema, profiles_dir, dbt_env):
    """호출자가 주입한 프로필로 고정 노드 하나를 30초 안에 한 번 실행한다."""
    node = _NODES[command]
    if any(not re.fullmatch(r"t2_[a-z0-9_]{1,60}", name) for name in (source_schema, target_schema)):
        raise ValueError("전용 t2 스키마가 필요합니다")
    stage_dir = profiles_dir / stage
    stage_dir.mkdir()
    argv = [
        sys.executable, "-B", "-c", "from dbt.cli.main import cli; cli()", command,
        "--project-dir", str(_PROJECT), "--profiles-dir", str(profiles_dir),
        "--log-path", str(stage_dir / "logs"), "--target-path", str(stage_dir / "target"),
        "--target", "fixture", "--no-partial-parse", "--no-write-json",
        "--log-level-file", "none", "--no-use-colors", "--select", node,
        "--warn-error-options", '{"error": ["NoNodesForSelectionCriteria"]}',
        "--vars", json.dumps({
            "stage2_source_schema": source_schema,
            "stage2_source_table": source_table,
        }),
    ]
    forms = set()
    for name, value in dbt_env.items():
        if name.startswith("DBT_ENV_SECRET_") and value:
            forms.update((
                value, value.replace('"', '""'),
                value.replace("\\", "\\\\").replace("'", "\\'"),
                json.dumps(value, ensure_ascii=False)[1:-1], json.dumps(value)[1:-1],
                quote(value, safe=""), quote_plus(value, safe=""),
            ))
    secrets = sorted((form.encode("utf-8") for form in forms), key=len, reverse=True)
    with (stage_dir / "command.log").open("xb") as log:
        timed_out = False
        try:
            result = subprocess.run(
                argv, shell=False, cwd=_ROOT,
                env={**dbt_env, "DBT_STAGE2_FIXTURE_SCHEMA": target_schema},
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=30, check=False,
            )
        except subprocess.TimeoutExpired as error:
            timed_out = True
            status, stdout, stderr = "TimeoutExpired", error.output, error.stderr
            failed = True
        except OSError as error:
            status, stdout, stderr = type(error).__name__, b"", b""
            failed = True
        else:
            status, stdout, stderr = f"exit={result.returncode}", result.stdout, result.stderr
            failed = result.returncode != 0
        log.write(f"status {status}\n".encode("ascii"))
        for name, data in ((b"stdout", stdout), (b"stderr", stderr)):
            log.write(name + b"\n" + _masked_output(data, secrets, partial=timed_out) + b"\n")
    if failed:
        raise RuntimeError(f"dbt {command} 실행 실패 ({status})")


def versions_sql(target_schema, method):
    """비교에 쓰는 업무 열과 두 방식의 유효 기간을 같은 이름으로 읽는다."""
    dates = {"a": ("dbt_valid_from", "dbt_valid_to"), "b": ("valid_from", "valid_to")}
    valid_from, valid_to = dates[method]
    return sql.SQL("""
        select product_id, price, brand, category_id, is_deleted,
               {} as valid_from, {} as valid_to
        from {}
    """).format(
        sql.Identifier(valid_from), sql.Identifier(valid_to),
        sql.Identifier(target_schema, f"dim_product_scd2_{method}"),
    )


def as_of_sql(target_schema, work_schema, method):
    """이벤트를 반개구간으로 연결하고 삭제 버전도 결과에 포함한다."""
    return sql.SQL("""
        with versions as ({})
        select e.event_id, e.product_id, e.event_ts, v.valid_from, v.valid_to,
               case when v.valid_from is null then null
                    when v.is_deleted then 'deleted'
                    else 'active' end as product_state
        from {} as e
        left join versions as v
            on e.product_id = v.product_id
           and e.event_ts >= v.valid_from
           and (e.event_ts < v.valid_to or v.valid_to is null)
        order by e.event_id, v.valid_from
    """).format(versions_sql(target_schema, method), sql.Identifier(work_schema, "events"))


_VERSION_COLUMNS = (
    "product_id", "price", "brand", "category_id", "is_deleted", "valid_from", "valid_to",
)
_EVENT_COLUMNS = ("event_id", "product_id", "event_ts", "valid_from", "valid_to", "product_state")


def _records(columns, rows):
    """비교 보고서에 고정 열 이름을 붙인다."""
    return [dict(zip(columns, row, strict=True)) for row in rows]


def _rebuild_and_compare(fixture, phase, changes):
    """같은 전체 변경 입력으로 B를 재구축한 뒤 두 방법의 결과를 읽는다."""
    fixture.replace_source("all_changes", changes)
    fixture.dbt("run", f"{phase}-run", "all_changes")
    fixture.dbt("test", f"{phase}-test", "all_changes")
    a, b = (Counter(fixture.versions(method)) for method in ("a", "b"))
    return {
        "equal": a == b,
        "versions_a": _records(_VERSION_COLUMNS, a.elements()),
        "versions_b": _records(_VERSION_COLUMNS, b.elements()),
        "only_a": _records(_VERSION_COLUMNS, (a - b).elements()),
        "only_b": _records(_VERSION_COLUMNS, (b - a).elements()),
        "events_a": _records(_EVENT_COLUMNS, fixture.events("a")),
        "events_b": _records(_EVENT_COLUMNS, fixture.events("b")),
    }


def run_scd2_lab(fixture, snapshots, late_snapshot):
    """정상 관측은 순서대로 반영하고 지연 도착은 B의 전체 재구축으로 비교한다."""
    from .scd2_fixture import prepare_scd2_changes

    if not snapshots or late_snapshot["snapshot_ts"] <= max(s["snapshot_ts"] for s in snapshots):
        raise ValueError("지연 입력의 관측 시각은 모든 정상 관측보다 뒤여야 합니다")
    normal = prepare_scd2_changes(snapshots)
    late = prepare_scd2_changes([*snapshots, late_snapshot])

    for index, batch in enumerate(normal["batches"], 1):
        fixture.replace_source("current_rows", batch["current_rows"])
        fixture.dbt("snapshot", f"normal-snapshot-{index:03}", "current_rows")
    normal_report = _rebuild_and_compare(fixture, "normal", normal["changes"])

    fixture.replace_source("current_rows", late["batches"][-1]["current_rows"])
    fixture.dbt("snapshot", "late-snapshot", "current_rows")
    late_report = _rebuild_and_compare(fixture, "late", late["changes"])
    late_report["a_unchanged"] = late_report["versions_a"] == normal_report["versions_a"]
    return {
        "a_scope": "방법 A는 순서대로 도착한 변경을 반영하며 늦은 과거 변경을 보정하지 않습니다.",
        "normal": normal_report,
        "late": late_report,
    }

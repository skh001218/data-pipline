"""1단계 스냅샷 집계 보고서와 판정 전 미리보기를 제공한다."""
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from ingest.profiling import profile_bronze_snapshot
from lake_io import LocalBackend


def write_profile_report(
    backend: LocalBackend,
    source_file_id: str,
    *,
    expected_month: str,
    workspace_run_id: str,
    memory_limit_bytes: int,
    max_spill_bytes: int,
    output_path: Path,
) -> dict:
    """정규 조회 집계를 호출자 지정 신규 JSON 파일에 저장하고 반환한다."""
    report = profile_bronze_snapshot(
        backend, source_file_id, expected_month=expected_month,
        workspace_run_id=workspace_run_id, memory_limit_bytes=memory_limit_bytes,
        max_spill_bytes=max_spill_bytes,
    )
    report["policy"] = dict.fromkeys(
        ("allowed_event_types", "price_extreme", "session_inactive_days_k", "rfm_f_boundaries"),
        "UNKNOWN",
    )
    payload = json.dumps(report, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    destination = Path(output_path)
    # 완전히 쓴 임시 파일만 연결하고 호출자가 이미 만든 결과는 보존한다.
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=destination.parent) as stream:
        stream.write(payload)
        stream.flush()
        os.link(stream.name, destination)
    return report


def render_gate_preview() -> str:
    """실측과 출처가 비어 있는 검토용 서식을 문자열로 반환한다."""
    template = Path(__file__).resolve().parents[2] / "templates/stage1_candidate/gate-preview.md"
    return template.read_text(encoding="utf-8")

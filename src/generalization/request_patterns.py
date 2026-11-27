"""G1 request 공통 typed 행에서 선택한 마트만 신규 dbt 프로젝트로 생성한다."""

import hashlib
import json
from pathlib import Path
import re

from jinja2 import Environment, StrictUndefined
import yaml


SUPPORTED_MARTS = ("daily_activity", "top_objects", "action_ratio", "session_summary")
_TEMPLATES = Path(__file__).resolve().parents[2] / "templates/generalization"
_GRAINS = {
    "daily_activity": ["event_date"],
    "top_objects": ["event_date", "object_id"],
    "action_ratio": ["event_date", "action"],
    "session_summary": ["session_key"],
}
_METRICS = {
    "daily_activity": {"event_count": "이벤트 수", "actor_count": "NULL 제외 고유 행위자 수"},
    "top_objects": {"event_count": "대상별 이벤트 수", "object_rank": "건수 내림차순, 대상 오름차순 순번"},
    "action_ratio": {"event_count": "행위별 이벤트 수", "daily_event_count": "NULL 행위 포함 일자 전체 수", "ratio": "NUMERIC 나눗셈 후 소수 6자리 반올림"},
    "session_summary": {"event_count": "세션별 이벤트 수", "session_duration_seconds": "UTC 마지막 시각과 첫 시각의 초 차이"},
}
_MACROS = """{# 비율과 기간 계산은 명시적인 adapter dispatch를 거친다. #}
{% macro request_numeric(expression) -%}
  {{ return(adapter.dispatch('request_numeric', 'generalization_request')(expression)) }}
{%- endmacro %}
{% macro default__request_numeric(expression) -%}cast({{ expression }} as numeric){%- endmacro %}
{% macro duckdb__request_numeric(expression) -%}cast({{ expression }} as decimal(38, 9)){%- endmacro %}
{% macro request_round(expression, places) -%}
  {{ return(adapter.dispatch('request_round', 'generalization_request')(expression, places)) }}
{%- endmacro %}
{% macro default__request_round(expression, places) -%}
cast(round({{ expression }}, {{ places }}) as numeric(38, {{ places }}))
{%- endmacro %}
{% macro duckdb__request_round(expression, places) -%}
cast(round({{ expression }}, {{ places }}) as decimal(38, {{ places }}))
{%- endmacro %}
{% macro request_seconds(start_expression, end_expression) -%}
  {{ return(adapter.dispatch('request_seconds', 'generalization_request')(start_expression, end_expression)) }}
{%- endmacro %}
{% macro default__request_seconds(start_expression, end_expression) -%}
extract(epoch from ({{ end_expression }} - {{ start_expression }}))
{%- endmacro %}
{% macro duckdb__request_seconds(start_expression, end_expression) -%}
epoch({{ end_expression }} - {{ start_expression }})
{%- endmacro %}
"""


def _identifier(value):
    """관계 이름과 소스 값은 제한된 식별자만 허용하며 오류에 원문을 싣지 않는다."""
    if not isinstance(value, str) or re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", value) is None:
        raise ValueError("request 생성 식별자 형식 위반")
    return value


def generate_request_project(contract, output_dir, *, source_schema, source_table) -> dict:
    """출력 경로를 배타적으로 만들고 원본 계약 SHA 및 정확한 선택 파일을 반환한다.

    입력 관계는 이미 정제된 공통 이벤트 테이블이다. 원본 파싱, 해싱, 세션
    생성과 실행·원자 게시를 수행하지 않는다. 프로필 접속 설정은 호출자가 둔다.
    """
    output = Path(output_dir)
    if output.exists() or output.is_symlink():
        raise FileExistsError("기존 request 출력은 덮어쓸 수 없습니다")
    source_schema = _identifier(source_schema)
    source_table = _identifier(source_table)
    if contract.get("log_type") != "request":
        raise ValueError("log_type: request 계약이 필요합니다")
    marts = contract.get("marts")
    if (not isinstance(marts, list) or not marts or len(marts) > 4 or
            any(not isinstance(m, str) or m not in SUPPORTED_MARTS for m in marts) or
            len(set(marts)) != len(marts)):
        raise ValueError("marts: 지원 request 패턴 1~4개를 중복 없이 선택해야 합니다")
    if "session_summary" in marts and contract.get("session", {}).get("mode") != "inactivity":
        raise ValueError("session.mode: request 세션 요약은 inactivity만 지원합니다")
    # 전체 계약의 검증은 계약 소유 모듈의 기존 API를 사용한다.
    from .contracts import validate_contract

    checked = validate_contract(contract)
    source_id = _identifier(checked["source_id"])
    contract_sha = getattr(contract, "contract_sha256", None)
    sha_kind = "raw_file"
    if contract_sha is None:
        contract_sha = hashlib.sha256(json.dumps(contract, sort_keys=True, ensure_ascii=False,
            separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        sha_kind = "canonical_json_synthetic"
    if not isinstance(contract_sha, str) or re.fullmatch("[0-9a-f]{64}", contract_sha) is None:
        raise ValueError("contract_sha256: 잘못된 계약 해시")
    environment = Environment(undefined=StrictUndefined, autoescape=False,
        variable_start_string="[[", variable_end_string="]]", keep_trailing_newline=True)
    files = {}
    models = []
    for mart in marts:
        template = environment.from_string((_TEMPLATES / f"request_{mart}.sql.j2").read_text(encoding="utf-8"))
        files[f"models/{mart}.sql"] = template.render()
        grain = ["source_id", *_GRAINS[mart]]
        columns = [*grain, *_METRICS[mart], "data_origin"]
        if mart == "session_summary":
            columns += ["session_start_utc", "session_end_utc"]
        models.append({"name": mart, "columns": [
            {"name": column, "tests": ["not_null"]} for column in columns]})
        keys = ", ".join(grain)
        nulls = " or ".join(f"{column} is null" for column in grain)
        files[f"tests/{mart}_grain.sql"] = (
            "-- 그레인 NULL과 중복은 게시 전 검사 실패다.\n"
            f"select {keys} from {{{{ ref('{mart}') }}}}\n"
            f"group by {keys} having count(*) > 1 or {nulls}\n")
        files[f"tests/{mart}_real.sql"] = (
            "-- 다른 소스나 real 외 행은 허용하지 않는다.\n"
            f"select 1 from {{{{ ref('{mart}') }}}}\n"
            f"where data_origin is null or data_origin <> 'real'\n"
            f"   or source_id is null or source_id <> '{source_id}'\n")
    files["models/request_common_events.sql"] = (
        "-- 공통 typed 열만 선택한다. 원문 속성과 식별자 재계산은 사용하지 않는다.\n"
        "{{ config(materialized='view') }}\n"
        "select source_id, event_id, event_ts_utc, event_date, actor_id, session_key,\n"
        "       action, object_id, data_origin\n"
        "from {{ source('request_input', 'events') }}\n"
        f"where source_id = '{source_id}' and data_origin = 'real'\n")
    files["models/request_sources.yml"] = yaml.safe_dump({"version": 2, "sources": [{
        "name": "request_input", "schema": source_schema, "tables": [{"name": "events", "identifier": source_table}]}]}, sort_keys=False)
    files["models/request_schema.yml"] = yaml.safe_dump({"version": 2, "models": models}, sort_keys=False)
    files["metrics.yml"] = yaml.safe_dump({"definition_kind": "simple_request_metrics_not_metricflow",
        "patterns": {m: {"grain": _GRAINS[m], "metrics": _METRICS[m]} for m in marts}}, allow_unicode=True, sort_keys=False)
    files["macros/request_adapter.sql"] = _MACROS
    files["dbt_project.yml"] = yaml.safe_dump({"name": "generalization_request", "version": "1.0.0",
        "config-version": 2, "profile": "generalization_request", "model-paths": ["models"],
        "macro-paths": ["macros"], "test-paths": ["tests"],
        "quoting": {"database": True, "schema": True, "identifier": True},
        "flags": {"send_anonymous_usage_stats": False}}, sort_keys=False)
    result = {"source_id": source_id, "contract_sha256": contract_sha,
        "contract_sha256_kind": sha_kind, "marts": list(marts),
        "files": sorted([*files, "generation-manifest.json"])}
    files["generation-manifest.json"] = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    # 검증과 렌더링을 끝낸 뒤 배타적으로 생성한다. 원자 게시는 부모 책임이다.
    output.mkdir(parents=True, exist_ok=False)
    for relative, content in files.items():
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("x", encoding="utf-8") as handle:
            handle.write(content)
    return result

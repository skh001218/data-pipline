"""기존 REES46 마트 세 개만 신규 dbt 프로젝트로 생성한다.

DB·lake·환경을 읽지 않으며 부모가 준비한 동일 기간의 입력 관계를 참조한다.
"""

import hashlib
import json
import re
from pathlib import Path

from jinja2 import Environment, StrictUndefined


SUPPORTED_MARTS = ("mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered")
OWNED_INPUTS = (
    "fct_events", "fct_sessions", "fct_orders", "fct_order_items", "session_index",
    "dim_user", "dim_product", "dim_product_attr_combo", "dim_date", "dim_time",
    "dim_category",
)
_TEMPLATES = Path(__file__).resolve().parents[2] / "templates" / "generalization"


def _literal(value):
    """계약의 행위값을 SQL 문자열 리터럴로만 렌더링한다."""
    if not isinstance(value, str) or not value or "\x00" in value:
        raise ValueError("행위값에는 비어 있지 않은 문자열이 필요합니다.")
    return "'" + value.replace("'", "''") + "'"


def generate_project(contract: dict, output_dir: Path, *, baseline_dbt_dir: Path,
                     source_schema: str, source_table: str) -> dict:
    """검증 계약으로 신규 파일만 생성하고 계약 SHA와 상대 파일 목록을 반환한다.

    g0_owned_schema와 g0_owned_<모델>_identifier dbt vars로 부모 소유 입력을
    지정한다. stage2_processed_date/range_end_date는 기존 날짜 문맥을 유지한다.
    실제 실행·비교·게시와 입력 기간의 검증은 호출자 책임이다.
    """
    if contract.get("log_type") == "transaction":
        # 거래형만 새 생성기로 위임하며 기존 baseline API를 유지한다.
        from .transaction_patterns import generate_transaction_project

        return generate_transaction_project(contract, output_dir,
                                            source_schema=source_schema, source_table=source_table)
    if contract.get("log_type") == "request":
        from .request_patterns import generate_request_project

        return generate_request_project(contract, output_dir,
                                        source_schema=source_schema, source_table=source_table)
    output_dir = Path(output_dir)
    if output_dir.exists() or output_dir.is_symlink():
        raise FileExistsError(f"기존 출력은 덮어쓸 수 없습니다: {output_dir}")

    # 계약 매핑 모듈은 실제 생성 호출에서만 불러온다.
    from .contracts import common_event_select

    marts = contract.get("marts")
    if (not isinstance(marts, list) or not marts or
            any(not isinstance(mart, str) or mart not in SUPPORTED_MARTS for mart in marts)
            or len(marts) != len(set(marts))):
        raise ValueError("marts에는 지원하는 legacy 마트 ID만 중복 없이 지정해야 합니다.")
    common_sql = common_event_select(contract, source_schema, source_table)
    contract_sha = getattr(contract, "contract_sha256", None)
    sha_kind = "raw_file"
    if contract_sha is None:
        # 단순 dict 합성 입력의 해시는 원본 YAML 파일 해시와 구분해 기록한다.
        contract_sha = hashlib.sha256(json.dumps(
            contract, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
            allow_nan=False).encode("utf-8")).hexdigest()
        sha_kind = "canonical_json_synthetic"
    if not isinstance(contract_sha, str) or not re.fullmatch("[0-9a-f]{64}", contract_sha):
        raise ValueError("검증 계약의 contract_sha256이 올바르지 않습니다.")

    # 생성용 구분자를 dbt Jinja와 분리하여 dbt 매크로를 그대로 보존한다.
    environment = Environment(undefined=StrictUndefined, autoescape=False,
                              variable_start_string="[[", variable_end_string="]]",
                              keep_trailing_newline=True)
    steps = contract.get("funnel", {"steps": ["view", "cart", "purchase"]})["steps"]
    if steps != ["view", "cart", "purchase"]:
        raise ValueError("G0 기존 view/cart/purchase 세 단계만 지원합니다.")
    values = {name + "_sql": _literal(step)
              for name, step in zip(("view", "cart", "purchase"), steps)}
    files = {}
    for mart in marts:
        template = environment.from_string((_TEMPLATES / (mart + ".sql.j2")).read_text(encoding="utf-8"))
        files[f"models/{mart}.sql"] = template.render(**values)

    files["models/g0_common_events.sql"] = (
        "-- 기존 silver를 수정하지 않고 공통 이벤트 열로 매핑한다.\n"
        "{{ config(materialized='view') }}\n" + common_sql.rstrip().rstrip(";") + "\n"
    )
    files["models/g0_compat_events.sql"] = """-- 공통 이벤트의 식별자와 속성을 기존 퍼널 입력 이름으로 연결한다.
{{ config(materialized='view') }}
select session_key, {{ stage2_nullable('object_id') }} as product_id,
       attributes ->> 'category_id' as category_id,
       action as event_type, event_ts_utc, event_id as source_event_id, data_origin
from {{ ref('g0_common_events') }}
"""
    # 원래 11개 모델은 source 선언만 두며 생성 프로젝트에서 재처리하지 않는다.
    files["models/owned_sources.yml"] = (
        "version: 2\nsources:\n  - name: g0_owned\n"
        '    schema: "{{ var(\'g0_owned_schema\') }}"\n    tables:\n' +
        "".join(f"      - name: {name}\n"
                f'        identifier: "{{{{ var(\'g0_owned_{name}_identifier\', \'{name}\') }}}}"\n'
                for name in OWNED_INPUTS)
    )
    files["dbt_project.yml"] = """# 프로필·소유 입력·처리 날짜는 실행자가 명시한다.
name: generalization_g0
version: '1.0.0'
config-version: 2
profile: generalization_g0
model-paths: [models]
macro-paths: [macros]
test-paths: [tests]
quoting:
  database: true
  schema: true
  identifier: true
flags:
  send_anonymous_usage_stats: false
"""
    baseline_dbt_dir = Path(baseline_dbt_dir)
    # 기존 날짜·NULL·후보 전용 materialization과 마트 검사만 재사용한다.
    for name in ("stage2_derived_value.sql", "stage2_fixture_table.sql", "stage2_session_context.sql",
                 "stage2_mart_dates.sql"):
        content = (baseline_dbt_dir / "macros" / name).read_text(encoding="utf-8")
        if name == "stage2_mart_dates.sql":
            content = content.replace("ref('fct_sessions')", "source('g0_owned', 'fct_sessions')")
        files[f"macros/{name}"] = content
    if "mart_daily_kpi" in marts:
        files["models/daily_kpi_schema.yml"] = (
            baseline_dbt_dir / "models/daily_kpi_schema.yml").read_text(encoding="utf-8")
    if any(mart.startswith("mart_funnel_") for mart in marts):
        # 선택되지 않은 모델의 검사 선언은 생성하지 않는다.
        import yaml
        schema = yaml.safe_load((baseline_dbt_dir / "models/funnel_schema.yml").read_text(encoding="utf-8"))
        schema["models"] = [model for model in schema["models"] if model["name"] in marts]
        files["models/funnel_schema.yml"] = yaml.safe_dump(schema, allow_unicode=True, sort_keys=False)
    if "mart_funnel_ordered" in marts:
        files["tests/mart_funnel_ordered_monotonic.sql"] = (
            baseline_dbt_dir / "tests/mart_funnel_ordered_monotonic.sql").read_text(encoding="utf-8")

    result = {"contract_sha256": contract_sha, "contract_sha256_kind": sha_kind,
              "marts": list(marts),
              "files": sorted([*files, "generation-manifest.json"]),
              "owned_inputs": list(OWNED_INPUTS),
              "scope": "G0 REES46 legacy marts only"}
    files["generation-manifest.json"] = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    # 검증·렌더링을 마친 뒤 디렉터리를 배타적으로 생성한다. 경쟁 충돌도 덮어쓰지 않는다.
    output_dir.mkdir(parents=True, exist_ok=False)
    for relative, content in files.items():
        target = output_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("x", encoding="utf-8") as handle:
            handle.write(content)
    return result

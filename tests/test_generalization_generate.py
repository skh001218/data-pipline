"""G0 생성기의 신규 출력 보호와 실제 SQL 연결을 합성 입력으로 확인한다."""

import ast
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path

import duckdb
from jinja2 import Environment, StrictUndefined
import pytest
import yaml


_ROOT = Path(__file__).resolve().parents[1]
# 정상 저장소의 기존 dbt/시험을 사용하며 후보 전용 baseline 복사본에 의존하지 않는다.
_BASELINE = _ROOT / "dbt/stage2"


@pytest.fixture
def contract():
    from src.generalization.contracts import load_contract

    return load_contract(_ROOT / "sources/rees46.yaml")


def _generate(contract, output):
    from src.generalization.generate import generate_project

    return generate_project(contract, output, baseline_dbt_dir=_BASELINE,
                            source_schema="owned", source_table="events")


def _render(project, model):
    """DB 연결 없이 실제 dbt 모델과 기존 순수 SQL 매크로를 렌더링한다."""
    environment = Environment(undefined=StrictUndefined)
    nullable = environment.from_string(
        (project / "macros/stage2_derived_value.sql").read_text(encoding="utf-8")
    ).module.stage2_nullable
    environment.globals.update(
        config=lambda **_: "", ref=lambda name: name,
        source=lambda owner, name: name, stage2_nullable=nullable,
        stage2_session_context=lambda: {"processed_date": "2019-10-03"},
    )
    environment.globals["stage2_mart_dates"] = environment.from_string(
        (project / "macros/stage2_mart_dates.sql").read_text(encoding="utf-8")
    ).module.stage2_mart_dates
    return environment.from_string(
        (project / "models" / (model + ".sql")).read_text(encoding="utf-8")
    ).render()


@pytest.fixture
def facts(tmp_path):
    """기존 퍼널 fixture 함수만 추출하여 suite·dbt·환경 로딩 없이 재사용한다."""
    module = ast.parse((_ROOT / "tests/test_stage2_funnels.py").read_text(encoding="utf-8"))
    fixture = next(node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "facts")
    fixture.decorator_list = []
    namespace = {"duckdb": duckdb}
    exec(compile(ast.Module(body=[fixture], type_ignores=[]), "baseline-funnel-fixture", "exec"), namespace)
    with contextmanager(namespace["facts"])(tmp_path) as db:
        # 기존 NULL/blank·동률·엄격한 후속 시각 fixture에 NULL 시각/ID와 빈 상품을 더한다.
        db.execute("""
            insert into fct_events values
            ('s1', 'null-time', 'null-category', 'view', null, 'real', null),
            ('s1', 'null-time', 'null-category', 'cart', null, 'real', null),
            ('s1', '', 'empty-product', 'view', 'empty1', 'real', timestamp '2019-10-02'),
            ('s1', '', 'empty-product', 'cart', 'empty2', 'real', timestamp '2019-10-02 00:00:01'),
            ('s1', null, 'no-product', 'view', 'null1', 'real', timestamp '2019-10-02')
        """)
        db.execute("alter table fct_events add column user_id varchar default 'u1'")
        db.execute("alter table fct_events add column event_date date default date '2019-10-02'")
        db.execute("alter table fct_events add column quality_flags varchar[] default []")
        db.execute("alter table fct_events add column price decimal(38,18)")
        db.execute("alter table fct_sessions add column user_id varchar default 'u1'")
        for action in ("view", "cart", "purchase"):
            db.execute(f"alter table fct_sessions add column has_{action} boolean default false")
            db.execute(f"""update fct_sessions set has_{action} = exists (
                select 1 from fct_events e where e.session_key = fct_sessions.session_key
                and e.event_type = '{action}' and e.data_origin = 'real')""")
        db.execute("""create table fct_orders as select * from (values
            ('s1', 12.345678901234567890::decimal(38,18), 'real'),
            ('s2', null, 'real'), ('s3', 888, 'replay')
        ) as o(session_key, purchase_price_sum, data_origin)""")
        db.execute("create schema owned")
        # raw silver 입력을 별도로 보존하고 baseline fct_events의 실제 NULL 규칙을 적용한다.
        # 빈 상품을 정규화하지 않은 옛 fixture를 baseline으로 쓰면 잘못된 기대값이 된다.
        db.execute("create table owned.events as select * from fct_events")
        nullable = Environment(undefined=StrictUndefined).from_string(
            (_BASELINE / "macros/stage2_derived_value.sql").read_text(encoding="utf-8")
        ).module.stage2_nullable
        db.execute("update fct_events set product_id = " + nullable("product_id"))
        yield db


def test_existing_output_is_never_overwritten(tmp_path):
    from src.generalization.generate import generate_project

    output = tmp_path / "existing"
    output.mkdir()
    marker = output / "keep.txt"
    marker.write_text("보존", encoding="utf-8")
    with pytest.raises(FileExistsError):
        generate_project({}, output, baseline_dbt_dir=_BASELINE,
                         source_schema="owned", source_table="events")
    assert marker.read_text(encoding="utf-8") == "보존"


def test_generate_exposes_only_three_legacy_selectors():
    from src.generalization.generate import SUPPORTED_MARTS

    assert set(SUPPORTED_MARTS) == {
        "mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered",
    }


def test_actual_project_manifest_jinja_and_owned_sources(contract, tmp_path):
    output = tmp_path / "project"
    result = _generate(contract, output)
    assert result["contract_sha256"] == hashlib.sha256((_ROOT / "sources/rees46.yaml").read_bytes()).hexdigest()
    assert result["contract_sha256_kind"] == "raw_file"
    assert set(result["files"]) == {str(path.relative_to(output)) for path in output.rglob("*") if path.is_file()}
    assert json.loads((output / "generation-manifest.json").read_text()) == result
    sources = yaml.safe_load((output / "models/owned_sources.yml").read_text())["sources"][0]
    assert sources["schema"] == "{{ var('g0_owned_schema') }}"
    assert len(sources["tables"]) == 11
    for table in sources["tables"]:
        assert "g0_owned_" + table["name"] + "_identifier" in table["identifier"]
    for path in (output / "models").glob("*.sql"):
        rendered = _render(output, path.stem)
        assert "{{" not in rendered and "[[ " not in rendered
    assert "to_jsonb" in _render(output, "g0_common_events")
    assert "attributes ->> 'category_id'" in _render(output, "g0_compat_events")
    assert "g0_compat_events" in _render(output, "mart_funnel_reach")
    assert "g0_compat_events" in _render(output, "mart_funnel_ordered")
    assert not (output / "models/fct_sessions.sql").exists()
    assert (output / "tests/mart_funnel_ordered_monotonic.sql").is_file()


@pytest.mark.parametrize("mart", ["mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered"])
def test_generated_rows_equal_baseline_through_common_views(contract, tmp_path, facts, mart):
    output = tmp_path / "project"
    _generate(contract, output)
    # PostgreSQL JSON 직렬화 함수 이름만 DuckDB 대응 이름으로 치환한다.
    common = _render(output, "g0_common_events").replace('to_jsonb("raw")', 'to_json("raw")')
    facts.execute(f"create view g0_common_events as {common}")
    facts.execute(f"create view g0_compat_events as {_render(output, 'g0_compat_events')}")
    actual_query = _render(output, mart)
    baseline_query = _render(_BASELINE, mart)
    assert actual_query.split("\n", 1)[1].strip() == baseline_query.replace(
        "fct_events", "g0_compat_events").strip()
    if mart != "mart_daily_kpi":
        expected = facts.execute(baseline_query).fetchall()
        facts.execute(f"""create or replace view g0_common_events as
            select * replace ('ignored' as action) from ({common}) as mapped""")
        assert facts.execute(actual_query).fetchall() != expected
        facts.execute(f"create or replace view g0_common_events as {common}")
    for empty in (False, True):
        if empty:
            facts.execute("delete from fct_events")
            facts.execute("delete from fct_sessions")
            facts.execute("delete from fct_orders")
        actual = facts.execute(actual_query).fetchall()
        expected = facts.execute(baseline_query).fetchall()
        assert sorted(actual, key=repr) == sorted(expected, key=repr)
        assert actual or mart != "mart_daily_kpi"


def test_selector_subset_unsupported_and_synthetic_sha(contract, tmp_path):
    selected = dict(contract)
    selected["marts"] = ["mart_funnel_reach"]
    output = tmp_path / "subset"
    result = _generate(selected, output)
    assert result["contract_sha256_kind"] == "canonical_json_synthetic"
    assert (output / "models/mart_funnel_reach.sql").exists()
    assert not (output / "models/mart_daily_kpi.sql").exists()
    assert not (output / "models/mart_funnel_ordered.sql").exists()
    models = yaml.safe_load((output / "models/funnel_schema.yml").read_text())["models"]
    assert [model["name"] for model in models] == ["mart_funnel_reach"]
    for unsupported in ("daily_activity", "ordered_funnel", "top_objects", "unknown"):
        selected["marts"] = [unsupported]
        denied = tmp_path / unsupported
        with pytest.raises(ValueError):
            _generate(selected, denied)
        assert not denied.exists()


def test_invalid_relation_is_rejected_before_any_output(contract, tmp_path):
    from src.generalization.generate import generate_project

    output = tmp_path / "bad"
    with pytest.raises(ValueError):
        generate_project(contract, output, baseline_dbt_dir=_BASELINE,
                         source_schema="owned;drop schema x", source_table="events")
    assert not output.exists()

"""합성 공통 행과 생성 SQL만 검사한다. DuckDB는 최소 의미 검사 대역이다."""

from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import duckdb
from jinja2 import Environment, StrictUndefined
import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
MARTS = ["daily_activity", "top_objects", "action_ratio", "session_summary"]


@pytest.fixture
def contract(tmp_path):
    from src.generalization.contracts import load_contract

    # 공개 원본이나 원문 행 없이 실제 계약 로더를 거친다.
    mapping = {
        "contract_version": 1, "source_id": "synthetic_http", "log_type": "request",
        "description": "합성 요청", "license": {"name": "synthetic", "attribution": "synthetic.invalid", "usage_note": "시험 전용"},
        "input": {"files": ["synthetic.log.gz"], "format": {"type": "text_regex", "pattern": "common_log"}, "encoding": "latin-1", "timezone": "-04:00"},
        "fields": {"event_time": {"from": "timestamp", "format": "%d/%b/%Y:%H:%M:%S %z"}, "actor_id": {"from": "host", "pii": "hash"}, "action": {"from": "status"}, "object_id": {"from": "request_path"}, "attributes": ["method", "protocol", "bytes"]},
        "identity": {"event_id": "file_record"},
        "quality": {"required": ["event_time", "object_id"], "allowed": {"action": "^[1-5][0-9]{2}$"}, "quarantine_on": ["missing_required", "unparsable_time", "out_of_range_time", "disallowed_value"], "flag_on": [{"name": "bytes_missing", "when": "bytes == '-'"}], "block_if_quarantine_ratio_over": 0.01},
        "session": {"mode": "inactivity", "key": ["actor_id"], "gap_minutes": 30},
        "execution": {"batch": {"enabled": True, "partition": "day"}, "stream": {"enabled": False}},
        "marts": MARTS, "slack": {"llm_dimension_allowlist": ["action"]},
    }
    path = tmp_path / "synthetic.yaml"
    raw = yaml.safe_dump(mapping, allow_unicode=True).encode()
    path.write_bytes(raw)
    checked = load_contract(path)
    assert checked.contract_sha256 == hashlib.sha256(raw).hexdigest()
    return checked


def generate(contract, output):
    from src.generalization.request_patterns import generate_request_project

    return generate_request_project(contract, output, source_schema="typed", source_table="events")


def render(project, relative, *, adapter_name="duckdb"):
    """실제 생성 매크로를 사용하며 dbt adapter.dispatch만 DuckDB로 결합한다."""
    env = Environment(undefined=StrictUndefined)
    class Adapter:
        def dispatch(self, name, namespace):
            assert namespace == "generalization_request"
            return getattr(module, adapter_name + "__" + name,
                           getattr(module, "default__" + name))
    env.globals.update(config=lambda **_: "", ref=lambda name: name,
                       source=lambda owner, name: "typed.events", adapter=Adapter(),
                       **{"return": lambda value: value})
    module = env.from_string((project / "macros/request_adapter.sql").read_text()).module
    env.globals.update({name: getattr(module, name) for name in
                        ("request_numeric", "request_round", "request_seconds")})
    return env.from_string((project / relative).read_text()).render()


def test_existing_output_protected_without_contract(tmp_path):
    output = tmp_path / "existing"
    output.mkdir()
    (output / "marker").write_text("보존")
    with pytest.raises(FileExistsError):
        generate({}, output)
    assert (output / "marker").read_text() == "보존"


@pytest.mark.parametrize("selected", [["action_ratio"], ["daily_activity", "top_objects"],
                                     MARTS[:3], MARTS])
def test_selected_models_manifest_and_delegate(contract, tmp_path, selected):
    from src.generalization.generate import generate_project
    from src.generalization.contracts import load_contract

    # 선택 변경 후에도 파일 원문 해시라는 의미를 유지하도록 로더를 다시 거친다.
    mapping = dict(contract)
    mapping["marts"] = selected
    path = tmp_path / "selection.yaml"
    path.write_text(yaml.safe_dump(mapping), encoding="utf-8")
    contract = load_contract(path)
    output = tmp_path / "selected"
    result = generate_project(contract, output, baseline_dbt_dir=ROOT / "missing_baseline",
                              source_schema="typed", source_table="events")
    assert result["source_id"] == "synthetic_http"
    assert result["contract_sha256"] == contract.contract_sha256
    assert result["contract_sha256_kind"] == "raw_file"
    assert result["marts"] == selected
    assert {p.stem for p in (output / "models").glob("*.sql")} == {"request_common_events", *selected}
    assert {p.stem for p in (output / "tests").glob("*.sql")} == {m + suffix for m in selected for suffix in ("_grain", "_real")}
    assert result == json.loads((output / "generation-manifest.json").read_text())
    assert set(result["files"]) == {str(p.relative_to(output)) for p in output.rglob("*") if p.is_file()}
    assert yaml.safe_load((output / "dbt_project.yml").read_text())["profile"] == "generalization_request"
    schema = yaml.safe_load((output / "models/request_schema.yml").read_text())
    assert [m["name"] for m in schema["models"]] == selected
    assert yaml.safe_load((output / "metrics.yml").read_text())["patterns"].keys() == set(selected)
    source = yaml.safe_load((output / "models/request_sources.yml").read_text())["sources"][0]
    assert source["schema"] == "typed" and source["tables"] == [{"name": "events", "identifier": "events"}]


def test_registered_request_contract_generation(tmp_path):
    from src.generalization.contracts import load_contract

    contract = load_contract(ROOT / "sources/nasa_http.yaml")
    result = generate(contract, tmp_path / "registered")
    assert result["contract_sha256"] == contract.contract_sha256
    assert result["contract_sha256_kind"] == "raw_file"
    assert result["marts"] == contract["marts"]


def test_postgres_macro_render_only_and_synthetic_digest(contract, tmp_path):
    # 실제 PostgreSQL 실행 검증이 아니며 생성된 기본 어댑터 SQL만 확인한다.
    synthetic = dict(contract)
    result = generate(synthetic, tmp_path / "synthetic")
    assert result["contract_sha256_kind"] == "canonical_json_synthetic"
    assert result["contract_sha256"] == hashlib.sha256(json.dumps(
        synthetic, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    ratio = render(tmp_path / "synthetic", "models/action_ratio.sql", adapter_name="postgres")
    session = render(tmp_path / "synthetic", "models/session_summary.sql", adapter_name="postgres")
    assert "as numeric)" in ratio and "as numeric(38, 6)" in ratio
    assert "extract(epoch from (session_end_utc - session_start_utc))" in session
    assert "{{" not in ratio and "{{" not in session


@pytest.mark.parametrize("marts", [[], ["ordered_funnel"], ["daily_activity", "daily_activity"]])
def test_invalid_selection_has_no_output(contract, tmp_path, marts):
    contract["marts"] = marts
    output = tmp_path / "denied"
    with pytest.raises(ValueError):
        generate(contract, output)
    assert not output.exists()


def test_invalid_relation_and_session_have_no_output(contract, tmp_path):
    from src.generalization.request_patterns import generate_request_project

    with pytest.raises(ValueError):
        generate_request_project(contract, tmp_path / "relation", source_schema="bad;", source_table="events")
    contract["session"]["mode"] = "none"
    with pytest.raises(ValueError):
        generate(contract, tmp_path / "session")
    assert not (tmp_path / "relation").exists()
    assert not (tmp_path / "session").exists()


def test_duckdb_minimal_semantics_generated_models_and_checks(contract, tmp_path):
    output = tmp_path / "project"
    generate(contract, output)
    with duckdb.connect(":memory:") as db:
        db.execute("create schema typed")
        db.execute("""create table typed.events (
            source_id varchar, event_id varchar, event_date date, event_ts_utc timestamptz,
            actor_id varchar, session_key varchar, action varchar, object_id varchar,
            amount decimal(38,9), quantity decimal(38,9), attributes json,
            quality_flags varchar[], data_origin varchar)""")
        # NULL은 typed NULL이며, 세션은 UTC 날짜 경계를 넘어 한 키로 묶인다.
        rows = [
            ("synthetic_http", "e1", "2000-01-01", "2000-01-01 23:59:30+00", "hash-a", "s1", "200", "/b", None, None, "{}", [], "real"),
            ("synthetic_http", "e2", "2000-01-02", "2000-01-02 00:00:00+00", "hash-a", "s1", "404", "/a", None, None, "{}", [], "real"),
            ("synthetic_http", "e3", "2000-01-02", "2000-01-02 00:00:01+00", "hash-b", "s2", "200", "/b", None, None, "{}", [], "real"),
            ("synthetic_http", "e4", "2000-01-02", "2000-01-02 00:00:02+00", None, None, "200", None, None, None, "{}", [], "real"),
        ]
        rows += [tuple([*rows[1][:-1], origin]) for origin in ("replay", "fault_test", None)]
        other = list(rows[1]); other[0] = "other_source"; rows.append(tuple(other))
        db.executemany("insert into typed.events values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        db.execute("create view request_common_events as " + render(output, "models/request_common_events.sql"))
        for mart in MARTS:
            db.execute(f"create table {mart} as " + render(output, f"models/{mart}.sql"))
        assert db.execute("select event_count, actor_count from daily_activity order by event_date").fetchall() == [(1, 1), (3, 2)]
        assert db.execute("select object_id, event_count, object_rank from top_objects where event_date = date '2000-01-02' order by object_rank").fetchall() == [("/a", 1, 1), ("/b", 1, 2)]
        assert db.execute("select action, event_count, daily_event_count, ratio from action_ratio where event_date = date '2000-01-02' order by action").fetchall() == [("200", 2, 3, Decimal("0.666667")), ("404", 1, 3, Decimal("0.333333"))]
        assert db.execute("select session_key, event_count, session_duration_seconds from session_summary order by session_key").fetchall() == [("s1", 2, 30), ("s2", 1, 0)]
        assert db.execute("select session_start_utc, session_end_utc from session_summary where session_key='s1'").fetchone() == (datetime(2000, 1, 1, 23, 59, 30, tzinfo=timezone.utc), datetime(2000, 1, 2, tzinfo=timezone.utc))
        for check in sorted((output / "tests").glob("*.sql")):
            assert db.execute(render(output, str(check.relative_to(output)))).fetchall() == []
        schema = yaml.safe_load((output / "models/request_schema.yml").read_text())
        for model in schema["models"]:
            for column in model["columns"]:
                assert column["tests"] == ["not_null"]
                assert db.execute(f"select count(*) from {model['name']} where {column['name']} is null").fetchone() == (0,)
        # NULL 날짜는 날짜 마트에서 제외되고 NULL 행위는 전체 분모에만 기여한다.
        db.execute("insert into typed.events values ('synthetic_http', 'n1', date '2000-01-02', timestamp '2000-01-02', null, null, null, null, null, null, '{}', [], 'real')")
        db.execute("insert into typed.events values ('synthetic_http', 'n2', null, null, null, null, '200', null, null, null, '{}', [], 'real')")
        assert db.execute("select sum(event_count) from (" + render(output, "models/daily_activity.sql") + ")").fetchone() == (5,)
        assert db.execute("select daily_event_count, ratio from (" + render(output, "models/action_ratio.sql") + ") where event_date = date '2000-01-02' and action='200'").fetchone() == (4, Decimal("0.500000"))
        # 생성 검사가 실제 선택 모델의 위반을 검출하는지 역방향으로 확인한다.
        db.execute("insert into action_ratio select * from action_ratio limit 1")
        assert db.execute(render(output, "tests/action_ratio_grain.sql")).fetchall()
        db.execute("update action_ratio set data_origin='replay'")
        assert db.execute(render(output, "tests/action_ratio_real.sql")).fetchall()
        for mart in MARTS:
            db.execute(f"drop table {mart}")
        db.execute("delete from typed.events")
        for mart in MARTS:
            assert db.execute(render(output, f"models/{mart}.sql")).fetchall() == []

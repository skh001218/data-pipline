"""Offline checks of F-18 examples against the checked-in serving contracts."""

import ast
from hashlib import sha256
import json
from pathlib import Path
import re

import pytest

from db_explorer.mart_examples import batch_mart_examples, realtime_mart_examples
from realtime.window_oracle import Event, aggregate


_ROOT = Path(__file__).resolve().parents[1]
_CATALOG = "src/db_explorer/mart_catalog.py"
_RUNTIME = "src/generalization/b5_batch_runtime.py"
_MISSING = {
    "status": "missing",
    "reason": "unrecognized_mart_contract",
    "measures": (),
    "examples": (),
}


def _literal(path, name):
    # Read the actual declarations without loading database driver dependencies.
    for node in ast.parse((_ROOT / path).read_text()).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            return ast.literal_eval(node.value)
    pytest.fail(f"{name} missing from {path}")


@pytest.fixture
def batch_contract():
    fields = ("source_id", "source_table", "mart_id", "adapter_revision")
    model = (_ROOT / "src/generalization/b5_batch_runtime_config.json").read_bytes()
    digest = sha256(model).hexdigest()
    assert digest == _literal(_RUNTIME, "CONFIG_SHA256") == _literal(_CATALOG, "_B5_MODEL_SHA256")
    mart = dict(zip(fields, _literal(_CATALOG, "_B5_MART"), strict=True))
    assert mart["adapter_revision"] == _literal(_RUNTIME, "REVISION")
    return {**mart, "operation": "aggregate", "model_config_sha256": digest}


def test_batch_example_matches_pinned_model_and_registered_metric(batch_contract):
    model = json.loads((_ROOT / "src/generalization/b5_batch_runtime_config.json").read_bytes())
    assert model["definitions"] == {"timezone_for_calendar": "UTC"}
    assert model["marts"] == [{
        "name": batch_contract["mart_id"],
        "op": batch_contract["operation"],
        "grains": ["day"],
        "measures": ["event_count", "amount_minor_sum"],
    }]
    metricflow = "src/generalization/b5_metricflow.py"
    metric = _literal(metricflow, "METRIC")
    assert '"name": METRIC, "agg": "sum", "expr": "event_count"' in (_ROOT / metricflow).read_text()
    assert batch_mart_examples(batch_contract) == {
        "status": "ok",
        "measures": (metric,),
        "examples": ("게시된 데이터 중 가장 최근 UTC 날짜의 이벤트는 몇 건인가요?",),
    }


@pytest.mark.parametrize("field", (
    "source_id", "source_table", "mart_id", "adapter_revision", "operation", "model_config_sha256",
))
def test_batch_requires_every_exact_contract_field(batch_contract, field):
    assert batch_mart_examples({**batch_contract, field: "unknown"}) == _MISSING
    del batch_contract[field]
    assert batch_mart_examples(batch_contract) == _MISSING


def test_realtime_examples_match_all_pinned_catalog_names_and_model_outputs():
    ddl = (_ROOT / "realtime/clickhouse.sql").read_text()
    views = tuple(re.findall(r"^CREATE VIEW IF NOT EXISTS (rt\.\w+) AS", ddl, re.MULTILINE))
    assert views == _literal(_CATALOG, "REALTIME_MARTS")
    rules = _literal(_CATALOG, "_REALTIME_RULES")
    events = [
        Event(event_ts=offset, event_type="purchase", user_key="one-user",
              product_id=product, category_top="electronics", price_cents=300,
              received_at=offset, offset=offset)
        for offset, product in enumerate((2, 1))
    ]
    rows = {f"rt.{row['metric']}": row for row in aggregate(events)}
    assert set(rows) == set(views) == set(rules)
    expected_questions = {
        "rt.events_1m": ("1분", "이벤트 유형별"),
        "rt.revenue_1m": ("1분", "대분류별", "구매 건수", "근사 구매액"),
        "rt.active_users_5m": ("5분", "고유 사용자"),
        "rt.top_products_5m": ("5분", "구매 건수", "최대 10개", "상품 ID가 작은 순서"),
    }
    for name in views:
        row = rows[name]
        response = realtime_mart_examples(name)
        assert response["status"] == "ok"
        seconds, _, measures = rules[name]
        assert response["measures"] == measures == tuple(json.loads(row["result"]))
        assert row["window_end"] - row["window_start"] == seconds * 1000
        question, = response["examples"]
        assert all(fragment in question for fragment in expected_questions[name])
        assert response == realtime_mart_examples(name)
    assert json.loads(rows["rt.top_products_5m"]["result"]) == {
        "products": [{"product_id": 1, "purchase_count": 1}, {"product_id": 2, "purchase_count": 1}],
    }


@pytest.mark.parametrize("name", [
    None, [], "", "events_1m", "RT.events_1m", "rt.events_1m ", "rt.events_1m\x00",
    "rt.window_revisions", "daily_event_totals",
])
def test_realtime_rejects_unrecognized_identifiers(name):
    assert realtime_mart_examples(name) == _MISSING


@pytest.mark.parametrize("mart", [None, [], "daily_event_totals", {"mart_id": "daily_event_totals"}])
def test_batch_does_not_infer_a_contract_from_a_name(mart):
    assert batch_mart_examples(mart) == _MISSING

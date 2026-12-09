"""Opt-in offline tests of the Dec09 Gateway's two-patch source chain."""

from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.query_chart_png import render_chart_png
from nl_mart.stage2_gold_store import PublicationVersion
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource
from nl_mart.stage2_query import SlackQueryContext
from nl_mart.stage2_service import Stage2CreateCard, Stage2Service
from test_stage2_public_gateway_renderer import (
    BASE_SHA256, BOT_ID, BOT_USER, PATCH, THREAD, VIEW, SlackDouble, _posted_button_matches,
)

SUCCESSOR = Path(__file__).resolve().parents[1] / "examples/stage2-category-charts/renderer-charts.patch"
POST_452 = "c66f83389604f045149ab9a0673ef2153b7fa932054e3b1d29e15e4084860d32"
POST_CHARTS = "3c1dd817f42815e9372c2303373fe04bb7aa4e4c293ffa88a55fc4df1c432bea"
MART = "dm_daily_payment_by_product_type"
METRIC = f"{MART}.total"
SOURCE_ID = "src_" + "a" * 24
SILVER = "b" * 64
RELEASE = PublicationVersion(7, "internal-release-ref", "c" * 64)
AS_OF = datetime(2026, 11, 10, 7, 8, tzinfo=UTC)
START, END = date(2026, 11, 1), date(2026, 11, 2)
SCOPE = SimpleNamespace(app="A123", workspace="T123", user="U123", channel="C456")
LABEL = "완료 결제 합계"
RAW_ROWS = [
    {"day": START, "category": "아이템", "total": Decimal("11.25")},
    {"day": START, "category": "이용권", "total": Decimal("4")},
    {"day": END, "category": "아이템", "total": Decimal("8")},
]
EXPECTED_BY_DAY_CATEGORY = (
    ("2026-11-01", "아이템", Decimal("11.25")),
    ("2026-11-01", "이용권", Decimal("4")),
    ("2026-11-02", "아이템", Decimal("8")),
)


@pytest.fixture
def gateway(tmp_path, monkeypatch):
    base = os.environ.get("STAGE2_PUBLIC_BASE")
    if not base:
        pytest.skip("set STAGE2_PUBLIC_BASE to the Dec09 sealed elp_stage2.py")
    source = Path(base).read_bytes()
    assert sha256(source).hexdigest() == BASE_SHA256
    repo = tmp_path / "runtime" / "repo"
    local = repo / "gateway" / "elp_stage2.py"
    local.parent.mkdir(parents=True)
    local.write_bytes(source)
    (tmp_path / "stage2-operation.lock").touch()

    def apply(*args):
        return subprocess.run(
            ["git", "apply", *args], cwd=repo, capture_output=True, text=True, timeout=10,
        )

    premature = apply("--check", str(SUCCESSOR))
    assert premature.returncode and "patch does not apply" in premature.stderr
    for patch in (PATCH, SUCCESSOR):
        for options in (("--check",), ()):
            result = apply(*options, str(patch))
            assert result.returncode == 0, result.stderr
        if patch == PATCH:
            assert sha256(local.read_bytes()).hexdigest() == POST_452
    assert sha256(local.read_bytes()).hexdigest() == POST_CHARTS
    assert sha256(Path(base).read_bytes()).hexdigest() == BASE_SHA256

    publisher = ModuleType("slack_publisher")
    publisher.Destination = lambda scope, thread: (scope, thread)
    publisher.TS = re.compile(r"[0-9]{10}\.[0-9]{6}")
    publisher.matches = lambda pattern, value: isinstance(value, str) and pattern.fullmatch(value) is not None
    publisher.obj = lambda value: value if isinstance(value, dict) else {}
    host = ModuleType("gateway.elp_multiplex")
    host._posted_button_matches = _posted_button_matches
    for module in (publisher, host):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    spec = spec_from_file_location("stage2_chart_gateway_fixture", local)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def chart_font():
    path = os.environ.get("STAGE2_CHART_FONT")
    if not path:
        pytest.skip("set STAGE2_CHART_FONT to a local Korean Noto font")
    return Path(path).resolve(strict=True)


def binding_files(gateway, tmp_path, monkeypatch, registry, opener, model):
    enrollment = PublicationEnrollment(
        PublicationSource(SOURCE_ID, 1, "game_demo.purchases", SILVER), f"gold_{SOURCE_ID}",
    )
    receipt = SimpleNamespace(
        key=("purchase_id",), configured_mode=SimpleNamespace(value="snapshot"),
        source_count=3, bronze_count=3, silver_count=3,
    )
    current = SimpleNamespace(
        evidence=SimpleNamespace(result=SimpleNamespace(relations=[receipt])),
        source=SimpleNamespace(artifacts=object()), enrollment=enrollment,
    )
    jobs = SimpleNamespace(store=object(), directory=tmp_path, read_first_load_receipt=Mock())
    monkeypatch.setattr(Stage2Service, "_input", lambda self: current)
    monkeypatch.setattr(gateway, "read_stage2_filter_choices", Mock(return_value=("COMPLETED",)))
    ports = ModuleType("stage2_chart_gateway_fixture_ports")
    ports.JOBS, ports.MODEL, ports.open_gold = jobs, model, opener
    monkeypatch.setitem(sys.modules, ports.__name__, ports)

    def write(name, data):
        path = tmp_path / name
        path.write_text(data)
        path.chmod(0o600)
        return {"path": str(path), "sha256": sha256(path.read_bytes()).hexdigest()}

    authority = tmp_path / "authority.json"
    authority.write_text(json.dumps({
        "expires_at": "2099-01-01T00:00:00+00:00", "commit": gateway.COMMIT, "approved": True,
        "supersedes_revoked_phase2": True, "source_id": SOURCE_ID, "source_version": 1,
        "silver_sha256": SILVER, "config_sha256": "d" * 64, "object_id": "fixture-object",
        "job_id": "fixture-job", "explorer_url": "",
        "registry": write("registry.json", json.dumps({
            "app": SCOPE.app, "workspace": SCOPE.workspace,
            "channels": {SCOPE.channel: {SCOPE.user: gateway.Permission.QUERY_CREATE.value}},
            **registry,
        })),
        "snapshot": write("snapshot.py", f"from {ports.__name__} import JOBS, MODEL\n"),
        "gold": write("gold.py", f"from {ports.__name__} import open_gold\n"),
    }))
    authority.chmod(0o600)
    return authority


class SlackChartDouble(SlackDouble):
    def __init__(self):
        super().__init__(SCOPE)
        self.uploads = []
        self.after_post = lambda: None
        self.result_thread = THREAD
        self.upload_response = {"ok": True, "files": [{"id": "F123"}]}

    def chat_postMessage(self, **kwargs):
        result = super().chat_postMessage(**kwargs)
        if len(self.posts) == 2:
            result["message"] = {**result["message"], "thread_ts": self.result_thread}
        self.after_post()
        return result

    def files_upload_v2(self, *, channel, thread_ts, file_uploads, request_file_info):
        assert len(self.posts) == 2
        self.uploads.append((channel, thread_ts, file_uploads, request_file_info))
        return self.upload_response


def chart_route(gateway, tmp_path, monkeypatch, chart_font, axes):
    store = Mock(spec=["read_registered", "read_committed", "read_data_as_of", "read_category_rows"])
    store.read_registered.return_value = store.read_committed.return_value = RELEASE
    store.read_data_as_of.return_value = AS_OF
    store.read_category_rows.return_value = RAW_ROWS
    calls = []

    def open_gold(enrollment, *, target, metric_id, category_column):
        assert enrollment.gold_target == f"gold_{SOURCE_ID}"
        assert (target.source_id, target.name, metric_id, category_column) == (SOURCE_ID, MART, METRIC, "product_type")
        calls.append(target)
        return store

    model = ScriptedAdapter([RawResponse(json.dumps({
        "metric": METRIC, "start": str(START), "end": str(END), "dimensions": axes, "measures": ["total"],
    }))])
    authority = binding_files(
        gateway, tmp_path, monkeypatch, {"category_column": "product_type", "chart_font": str(chart_font)},
        open_gold, model,
    )
    route = gateway.build(SCOPE, authority)
    assert calls == []
    return route, store


@pytest.mark.parametrize(("axes", "request_text", "chart", "chart_label", "labels", "rows"), [
    (["day"], "일자별 결제 추이", "line", "꺾은선", ("일자",),
     (("2026-11-01", Decimal("15.25")), ("2026-11-02", Decimal("8")))),
    (["product_type"], "상품 유형별 결제", "bar", "막대", ("상품 유형",),
     (("아이템", Decimal("19.25")), ("이용권", Decimal("4")))),
    (["day", "product_type"], "일자 및 상품 유형별 구성", "stacked_bar", "누적 막대",
     ("일자", "상품 유형"), EXPECTED_BY_DAY_CATEGORY),
    (["day", "product_type"], "일자 및 상품 유형별 히트맵", "heatmap", "히트맵",
     ("일자", "상품 유형"), EXPECTED_BY_DAY_CATEGORY),
])
def test_view_delivers_exact_chart_to_same_thread(
    gateway, tmp_path, monkeypatch, chart_font, axes, request_text, chart, chart_label, labels, rows,
):
    route, store = chart_route(gateway, tmp_path, monkeypatch, chart_font, axes)
    slack = SlackChartDouble()
    receiver = route.attach(slack, slack, lambda dest: dest == (SCOPE, THREAD), BOT_ID, BOT_USER)
    view = Mock(wraps=receiver.service.view)
    monkeypatch.setattr(receiver.service, "view", view)
    with gateway.operation_lease(), pytest.raises(BlockingIOError):
        receiver.route_text(f"stage2 query {request_text}", THREAD)
    assert slack.posts == []
    receiver.route_text(f"stage2 query {request_text}", THREAD)

    store.read_category_rows.assert_not_called()
    assert slack.uploads == []
    _, preview, _ = slack.posts[0]
    assert preview["blocks"][0]["text"]["text"] == "\n".join((
        f"지표: {LABEL}", f"기준: {' × '.join(labels)}", f"기간: {START} ~ {END} (Asia/Seoul)",
        "필터: payment_status = COMPLETED", f"차트: {chart_label}",
        "데이터 기준 시각: 2026-11-10 16:08+09:00",
    ))
    button, = preview["blocks"][1]["elements"]
    assert (button["action_id"], button["text"]) == (VIEW, {"type": "plain_text", "text": "보기"})

    slack.click(VIEW, thread="1796688000.000002")
    view.assert_not_called()
    store.read_category_rows.assert_not_called()
    slack.click(VIEW)
    ctx = SlackQueryContext(SCOPE.user, SCOPE.channel, THREAD)
    view.assert_called_once_with(button["value"], ctx)
    assert store.read_category_rows.call_args.args == (RELEASE, START, END)
    assert store.read_category_rows.call_count == 1
    _, message, _ = slack.posts[1]
    assert message["text"] == "완료 결제 합계 조회 결과"
    assert [block["text"]["text"] for block in message["blocks"]] == [
        f"지표: {LABEL} · 기간: {START} ~ {END} · 기준: {' × '.join(labels)} · 필터: payment_status = COMPLETED",
        f"결과 {len(rows)}개\n{LABEL} 합계: 23.25 원",
        "\n".join([" | ".join((*labels, f"{LABEL} (원)")),
                   *(" | ".join(map(str, row)) for row in sorted(rows))]),
        "데이터 기준 시각: 2026-11-10 16:08+09:00",
    ]
    for channel, posted, options in slack.posts:
        assert (channel, posted["thread_ts"]) == (SCOPE.channel, THREAD)
        assert options == {"unfurl_links": False, "unfurl_media": False, "mrkdwn": False}
        sections = [block for block in posted["blocks"] if block["type"] == "section"]
        assert all(block["text"]["type"] == "plain_text" for block in sections)
        public = json.dumps([posted["text"], sections], ensure_ascii=False)
        for secret in (button["value"], SOURCE_ID, RELEASE.ref, RELEASE.checksum, METRIC,
                       "product_type", "model_notice", "draft_digest", "재연", "미검증"):
            assert secret not in public
    expected_png = render_chart_png(
        chart=chart, dimensions=labels, measure=LABEL, unit="원", rows=rows, font_path=chart_font, title=LABEL,
    )
    assert slack.uploads == [
        (SCOPE.channel, THREAD, [{"filename": "stage2-chart-1.png", "title": LABEL, "file": expected_png}], False),
    ]


@pytest.mark.parametrize("failure", ["admission_revoked", "wrong_receipt_thread", "missing_file_receipt"])
def test_incomplete_delivery_is_not_sent(gateway, tmp_path, monkeypatch, chart_font, failure):
    route, _ = chart_route(gateway, tmp_path, monkeypatch, chart_font, ["day"])
    slack = SlackChartDouble()
    allowed = True

    def after_post():
        nonlocal allowed
        if failure == "admission_revoked" and len(slack.posts) == 2:
            allowed = False

    slack.after_post = after_post
    if failure == "wrong_receipt_thread":
        slack.result_thread = "1796688000.000002"
    slack.upload_response = {"ok": True, "files": []}
    receiver = route.attach(slack, slack, lambda dest: allowed and dest == (SCOPE, THREAD), BOT_ID, BOT_USER)
    service_view = receiver.service.view
    statuses = []

    def view(token, context):
        status = service_view(token, context)
        statuses.append(status)
        return status

    monkeypatch.setattr(receiver.service, "view", view)
    receiver.route_text("stage2 query 일자별", THREAD)
    slack.click(VIEW)
    assert len(slack.uploads) == (1 if failure == "missing_file_receipt" else 0)
    if failure != "admission_revoked":
        assert slack.posts[-1][1]["blocks"][0]["text"]["text"] == gateway.QueryStatus.FAILED.value
    assert statuses == [gateway.QueryStatus.FAILED]


def test_category_create_card_shows_fixed_scope(gateway):
    service = Mock()
    service.prepare_create.return_value = Stage2CreateCard(
        token="opaque-create", source_id=SOURCE_ID, source_version=1,
        relation="game_demo.purchases", gold_schema=f"gold_{SOURCE_ID}", mart_name=MART,
        date_column="purchased_at", measure_column="paid_amount", interpretation="internal interpretation",
        synthetic_examples=(), timezone="Asia/Seoul", filter_column="payment_status",
        filter_value="COMPLETED", filter_choices=(), category_column="product_type",
    )
    route = gateway.Stage2Route(SCOPE, lambda: True, lambda *_: service, category_charts=True)
    slack = SlackChartDouble()
    receiver = route.attach(slack, slack, lambda dest: dest == (SCOPE, THREAD), BOT_ID, BOT_USER)
    receiver.publish_card(THREAD, object())
    _, message, _ = slack.posts[0]
    assert message["blocks"][0]["text"]["text"] == (
        f"game_demo.purchases → {MART}\n"
        "purchased_at (Asia/Seoul) · SUM(paid_amount)\npayment_status = COMPLETED\n범주: product_type"
    )
    service.create.assert_not_called()


def test_legacy_registry_is_optional_and_partial_chart_config_fails(gateway, tmp_path, monkeypatch):
    opener = Mock()

    def legacy_open_gold(enrollment, *, target, metric_id):
        return opener(enrollment, target=target, metric_id=metric_id)

    authority = binding_files(gateway, tmp_path, monkeypatch, {}, legacy_open_gold, ScriptedAdapter([]))
    route = gateway.build(SCOPE, authority)
    slack = SlackDouble(SCOPE)
    route.attach(slack, slack, lambda dest: dest == (SCOPE, THREAD), BOT_ID, BOT_USER)
    opener.assert_not_called()

    for entry in ({"category_column": "product_type"}, {"chart_font": "/local/font.otf"},
                  {"category_column": "game_mode", "chart_font": "/local/font.otf"},
                  {"category_column": "product_type", "chart_font": "relative.otf"}):
        authority = binding_files(gateway, tmp_path, monkeypatch, entry, legacy_open_gold, ScriptedAdapter([]))
        with pytest.raises(ValueError, match="Stage2 category registry|Stage2 chart font"):
            gateway.build(SCOPE, authority)
    opener.assert_not_called()


def test_category_registry_rejects_older_gold_adapter(gateway, tmp_path, monkeypatch, chart_font):
    old_opener = Mock()

    def legacy_open_gold(enrollment, *, target, metric_id):
        return old_opener(enrollment, target=target, metric_id=metric_id)

    authority = binding_files(
        gateway, tmp_path, monkeypatch, {"category_column": "product_type", "chart_font": str(chart_font)},
        legacy_open_gold, ScriptedAdapter([]),
    )
    with pytest.raises(TypeError, match="category_column"):
        gateway.build(SCOPE, authority)
    old_opener.assert_not_called()

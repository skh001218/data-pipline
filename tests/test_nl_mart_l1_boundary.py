import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from nl_mart.adapters import ApiAdapter, CliAdapter, Environment, run_request
from nl_mart.confirmation import Action, Confirmation, ConfirmationFlow, Menu
from nl_mart.offline_adapter import (
    MENU_GUIDANCE,
    AdapterRequest,
    BackendError,
    Failure,
    FormatError,
    RawResponse,
    ScriptedAdapter,
    Success,
)


PROMPT = "합성 요청"
VALID = RawResponse('{"answer": "합성 응답"}')
CONTEXT = {"channel_id": "synthetic-channel", "user_id": "synthetic-user"}
PROCESS = """
import json
import os
import sys
import time

mode, trace = sys.argv[1:]
request = json.load(sys.stdin)
assert not os.listdir(".")
read_fd, write_fd = os.pipe()
child = os.fork()
if child == 0:
    os.close(read_fd)
    os.setsid()
    grandchild = os.fork()
    if grandchild == 0:
        os.close(write_fd)
        time.sleep(30)
        sys.exit(0)
    os.write(write_fd, str(grandchild).encode())
    os.close(write_fd)
    time.sleep(30)
    sys.exit(0)
os.close(write_fd)
grandchild = int(os.read(read_fd, 32))
os.close(read_fd)
with open(trace, "a") as handle:
    handle.write(json.dumps([os.getppid(), os.getpid(), child, grandchild, request]) + "\\n")
if mode == "timeout":
    time.sleep(30)
elif mode == "signal":
    os.kill(os.getpid(), 15)
elif mode == "malformed":
    print({
        None: '{"answer": nope}',
        "invalid_json": '{"answer": 1}',
        "schema_mismatch": '{"answer": "truncated',
    }[request["repair_for"]])
elif mode == "success":
    print('{"answer": "합성 응답"}')
else:
    sys.exit(int(mode))
"""


def assert_menu(result, reason):
    assert result == Failure(reason)
    assert MENU_GUIDANCE in result.guidance


@pytest.fixture
def cli(monkeypatch, tmp_path):
    # Exercise the local route against a synthetic process even on a CI host.
    monkeypatch.delenv("CI", raising=False)

    def build(mode):
        trace = tmp_path / "processes.jsonl"
        launcher = (sys.executable, "-I", "-B", "-c", PROCESS, mode, str(trace))
        return CliAdapter(launcher, 0.6, tmp_path), trace

    return build


def assert_processes_gone(trace, requests):
    rows = [json.loads(line) for line in trace.read_text().splitlines()]
    assert [row[4] for row in rows] == [
        {"prompt": PROMPT, "repair_for": reason} for reason in requests
    ]
    pids = [pid for row in rows for pid in row[:4]]
    assert len(pids) == 4 * len(requests)
    assert all(not Path(f"/proc/{pid}").exists() for pid in pids)
    assert list(trace.parent.iterdir()) == [trace]


@pytest.mark.skipif(sys.platform != "linux", reason="CLI process supervision uses Linux /proc")
@pytest.mark.parametrize(
    ("mode", "reason"),
    [
        ("timeout", BackendError.TIMEOUT),
        ("23", BackendError.ABNORMAL_EXIT),
        ("signal", BackendError.ABNORMAL_EXIT),
        ("10", BackendError.LOGIN_EXPIRED),
        ("11", BackendError.USAGE_LIMIT),
        ("12", BackendError.BUDGET_EXCEEDED),
    ],
)
def test_cli_failure_guides_to_menu_and_reaps_every_process(cli, monkeypatch, mode, reason):
    def unexpected(*args):
        pytest.fail("The request switched to another adapter.")

    monkeypatch.setattr(ApiAdapter, "respond", unexpected)
    monkeypatch.setattr(ScriptedAdapter, "respond", unexpected)
    adapter, trace = cli(mode)

    assert_menu(run_request(PROMPT, adapter), reason)
    assert_processes_gone(trace, [None])


@pytest.mark.skipif(sys.platform != "linux", reason="CLI process supervision uses Linux /proc")
def test_cli_h03_stays_on_same_adapter_then_routes_to_human_and_menu(cli):
    adapter, trace = cli("malformed")

    result = run_request(PROMPT, adapter)

    assert_menu(result, FormatError.INVALID_JSON)
    assert result.needs_human_review
    assert_processes_gone(trace, [None, FormatError.INVALID_JSON, FormatError.SCHEMA_MISMATCH])


@pytest.mark.skipif(sys.platform != "linux", reason="CLI process supervision uses Linux /proc")
def test_cli_success_reaps_descendants_with_inherited_output_pipes(cli):
    adapter, trace = cli("success")

    flow = ConfirmationFlow()
    preview = flow.prepare(PROMPT, adapter, **CONTEXT)
    assert isinstance(preview, Confirmation)
    assert flow.confirm(preview.token, **CONTEXT, action=Action.CONFIRM) == Success("합성 응답")
    assert_processes_gone(trace, [None])


def test_api_disabled_in_local_and_ci_before_budget_or_transport(monkeypatch, cli):
    def unexpected(*args):
        pytest.fail("A blocked route reached its backend.")

    api = ApiAdapter(unexpected, unexpected, Environment.CLOUD)
    local_api = ApiAdapter(unexpected, unexpected)
    adapter, trace = cli("success")

    assert_menu(run_request(PROMPT, api), BackendError.BACKEND_DISABLED)
    assert_menu(run_request(PROMPT, api, environment=Environment.CI), BackendError.BACKEND_DISABLED)
    assert_menu(run_request(PROMPT, adapter, environment=Environment.CI), BackendError.BACKEND_DISABLED)
    assert local_api.respond(AdapterRequest(PROMPT)) is BackendError.BACKEND_DISABLED

    monkeypatch.setenv("CI", "true")
    assert_menu(run_request(PROMPT, api, environment=Environment.CLOUD), BackendError.BACKEND_DISABLED)
    assert api.respond(AdapterRequest(PROMPT)) is BackendError.BACKEND_DISABLED
    assert adapter.respond(AdapterRequest(PROMPT)) is BackendError.BACKEND_DISABLED
    fake = ScriptedAdapter([VALID])
    assert run_request(PROMPT, fake, environment=Environment.CI) == Success("합성 응답")
    assert not trace.exists()


@pytest.mark.parametrize("guard_raises", [False, True])
def test_api_budget_failure_blocks_transport(monkeypatch, guard_raises):
    monkeypatch.delenv("CI", raising=False)
    reservations = []

    def reserve(request):
        reservations.append(request)
        if guard_raises:
            raise RuntimeError("synthetic budget ledger failure")
        return False

    def transport(request):
        pytest.fail("Transport was called without a budget reservation.")

    result = run_request(
        PROMPT, ApiAdapter(reserve, transport, Environment.CLOUD), environment=Environment.CLOUD
    )

    assert_menu(result, BackendError.BUDGET_EXCEEDED)
    assert reservations == [AdapterRequest(PROMPT)]


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        (VALID, Success("합성 응답")),
        (BackendError.LOGIN_EXPIRED, Failure(BackendError.LOGIN_EXPIRED)),
        (BackendError.USAGE_LIMIT, Failure(BackendError.USAGE_LIMIT)),
        (TimeoutError(), Failure(BackendError.TIMEOUT)),
        (OSError(), Failure(BackendError.ABNORMAL_EXIT)),
    ],
)
def test_synthetic_api_calls_only_the_selected_transport(monkeypatch, outcome, expected):
    monkeypatch.delenv("CI", raising=False)
    events = []

    def reserve(request):
        events.append(("reserve", request))
        return True

    def transport(request):
        events.append(("transport", request))
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    result = run_request(
        PROMPT, ApiAdapter(reserve, transport, Environment.CLOUD), environment=Environment.CLOUD
    )
    assert result == expected
    if isinstance(expected, Failure):
        assert result.guidance == MENU_GUIDANCE
    assert events == [("reserve", AdapterRequest(PROMPT)), ("transport", AdapterRequest(PROMPT))]


def test_api_requires_new_budget_for_same_route_repair(monkeypatch):
    monkeypatch.delenv("CI", raising=False)
    reservations, calls = [], []

    def reserve(request):
        reservations.append(request)
        return request.repair_for is None

    def transport(request):
        calls.append(request)
        return RawResponse("{")

    result = run_request(
        PROMPT, ApiAdapter(reserve, transport, Environment.CLOUD), environment=Environment.CLOUD
    )

    assert_menu(result, BackendError.BUDGET_EXCEEDED)
    assert calls == [AdapterRequest(PROMPT)]
    assert reservations == [*calls, AdapterRequest(PROMPT, FormatError.INVALID_JSON)]


def test_confirmation_reuses_validated_answer_and_consumes_the_token_once():
    flow = ConfirmationFlow()
    fake = ScriptedAdapter([VALID])
    preview = flow.prepare(PROMPT, fake, **CONTEXT)
    assert isinstance(preview, Confirmation)
    assert preview.answer == "합성 응답"
    assert fake.requests == (AdapterRequest(PROMPT),)

    for field in CONTEXT:
        wrong_context = {**CONTEXT, field: "other"}
        assert flow.confirm(preview.token, **wrong_context, action=Action.CONFIRM) == Menu()

    def confirm(_):
        return flow.confirm(preview.token, **CONTEXT, action=Action.CONFIRM)

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(confirm, range(4)))
    assert results.count(Success(preview.answer)) == 1
    assert results.count(Menu()) == 3
    assert fake.requests == (AdapterRequest(PROMPT),)


def test_confirmation_change_expiry_and_adapter_failure_guide_to_menu():
    clock = [0]
    flow = ConfirmationFlow(clock=lambda: clock[0], ttl=1)
    fake = ScriptedAdapter([VALID, VALID, BackendError.LOGIN_EXPIRED])

    preview = flow.prepare(PROMPT, fake, **CONTEXT)
    assert flow.confirm(preview.token, **CONTEXT, action=Action.CHANGE) == Menu()
    assert flow.confirm(preview.token, **CONTEXT, action=Action.CONFIRM) == Menu()

    preview = flow.prepare(PROMPT, fake, **CONTEXT)
    clock[0] = 1
    assert flow.confirm(preview.token, **CONTEXT, action=Action.CONFIRM) == Menu()

    result = flow.prepare(PROMPT, fake, **CONTEXT)
    assert_menu(result, BackendError.LOGIN_EXPIRED)

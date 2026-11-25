"""합성 fixture와 경계 더블만 사용하는 S5 producer 준비 시험."""
from pathlib import Path
import importlib.util
import os
import socket
import subprocess
import sys
import tempfile

import pytest

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "scripts/run_s5_producer_native_001.py"
K = Path("/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff")


@pytest.fixture(autouse=True)
def no_external_start(monkeypatch):
    # 실제 외부 프로세스와 소켓은 시험 전 구간에서 금지한다.
    def forbidden(*args, **kwargs):
        pytest.fail("실제 프로세스/소켓 기동 금지: 경계 더블 필요")
    for name in ("Popen", "run", "call", "check_call", "check_output"):
        monkeypatch.setattr(subprocess, name, forbidden)
    for name in ("system", "fork", "posix_spawn", "posix_spawnp", "kill", "killpg"):
        if hasattr(os, name):
            monkeypatch.setattr(os, name, forbidden)
    # SSL 모듈의 클래스 상속은 허용하되 실제 소켓 생성은 막는다.
    class ForbiddenSocket(socket.socket):
        def __new__(cls, *args, **kwargs):
            forbidden(*args, **kwargs)
    monkeypatch.setattr(socket, "socket", ForbiddenSocket)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    import builtins
    import io
    for owner, name in ((builtins, "open"), (io, "open"), (os, "open")):
        original = getattr(owner, name)
        def guarded(path, *args, _original=original, **kwargs):
            if isinstance(path, (str, bytes, os.PathLike)):
                value = os.fsdecode(path)
                if value.startswith(("/proc/", "/sys/")):
                    pytest.fail("실제 proc/cgroup 조회 금지: 합성 fixture 필요")
            return _original(path, *args, **kwargs)
        monkeypatch.setattr(owner, name, guarded)


@pytest.fixture
def runner():
    assert RUNNER.is_file(), "separate guarded runner missing"
    spec = importlib.util.spec_from_file_location("producer_native_001_test", RUNNER)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def owned_dir():
    # 실패 증거를 포함한 소유 fixture는 지우지 않는다.
    return Path(tempfile.mkdtemp(prefix="s5-pnative-B-", dir=os.environ["TMPDIR"]))


def test_runner_entrypoint_exists():
    assert RUNNER.is_file(), "separate guarded runner missing"


def test_import_has_no_external_start(runner):
    assert callable(runner.main)


def test_missing_decision_rejected_without_runtime(runner):
    try:
        code = runner.main(["--packet", str(K / "S5-PRODUCER-native-001-packet-DRAFT.json")])
    except (SystemExit, ValueError, RuntimeError) as error:
        assert not isinstance(error, SystemExit) or error.code != 0
    else:
        assert code != 0


class ReaderDouble:
    """실제 Kafka/Spark 연결 없이 reader 호출과 collect 횟수를 남긴다."""
    def __init__(self, rows=(), error=None, streaming=False):
        self.rows = list(rows)
        self.error = error
        self.isStreaming = streaming
        self.options = {}
        self.calls = []
        self.collect_count = 0

    def format(self, name):
        self.calls.append(("format", name))
        return self

    def option(self, name, value):
        self.options[name] = value
        return self

    def load(self):
        self.calls.append(("load",))
        return self

    def collect(self):
        self.collect_count += 1
        if self.error is not None:
            raise self.error
        return self.rows


class SparkDouble:
    def __init__(self, reader):
        self.read = reader

    @property
    def readStream(self):
        pytest.fail("streaming 경계 접근 금지")


def test_bounded_batch_uses_frozen_offsets_and_collect_once(runner):
    import json
    reader = ReaderDouble([{"key": bytearray(b"k"), "value": bytearray(b"v")}])
    result = runner.read_bounded_batch(SparkDouble(reader), topic="shop.events.replay.fixture",
                                       bootstrap_servers="127.0.0.1:19094", start=0, end=2)
    assert result == reader.rows
    assert reader.calls == [("format", "kafka"), ("load",)]
    assert reader.collect_count == 1
    assert json.loads(reader.options["assign"]) == {"shop.events.replay.fixture": [0]}
    assert json.loads(reader.options["startingOffsets"]) == {"shop.events.replay.fixture": {"0": 0}}
    assert json.loads(reader.options["endingOffsets"]) == {"shop.events.replay.fixture": {"0": 2}}
    assert str(reader.options["failOnDataLoss"]).lower() == "true"
    assert str(reader.options["kafka.allow.auto.create.topics"]).lower() == "false"
    assert reader.options["kafka.bootstrap.servers"] == "127.0.0.1:19094"
    assert "subscribe" not in reader.options
    assert "checkpointLocation" not in reader.options


def test_batch_dataloss_preserves_original_exception_and_does_not_retry(runner):
    error = RuntimeError("synthetic DataLoss")
    reader = ReaderDouble(error=error)
    with pytest.raises(RuntimeError) as raised:
        runner.read_bounded_batch(SparkDouble(reader), topic="shop.events.replay.fixture",
                                 bootstrap_servers="127.0.0.1:19094", start=0, end=2)
    assert raised.value is error
    assert reader.collect_count == 1


def test_streaming_frame_is_refused_before_collect(runner):
    reader = ReaderDouble(streaming=True)
    with pytest.raises(runner.Hold):
        runner.read_bounded_batch(SparkDouble(reader), topic="shop.events.replay.fixture",
                                 bootstrap_servers="127.0.0.1:19094", start=0, end=2)
    assert reader.collect_count == 0


class ProcessDouble:
    """PID는 더블 표식이며 실제 서비스 소유권을 주장하지 않는다."""
    pid = 99112233
    returncode = None

    def __init__(self, events, timeout=False):
        self.events = events
        self.timeout = timeout
        self.stdin = self

    def close(self):
        self.events.append("stdin.close")

    def wait(self, timeout):
        self.events.append(("wait", timeout))
        if self.timeout:
            raise subprocess.TimeoutExpired(["synthetic-only"], timeout)
        self.returncode = 0
        return 0

    def poll(self):
        return self.returncode

    def terminate(self):
        self.events.append("terminate")

    def kill(self):
        pytest.fail("forcekill 금지")


def test_all_required_helpers_present(runner):
    for name in ("prepare_check", "validate_authority", "check_destinations", "check_cgroup",
                 "resource_guard", "read_bounded_batch", "compare_readback", "teardown_native",
                 "stop_owned_broker", "wait_owned"):
        assert callable(getattr(runner, name))


@pytest.fixture
def packet_fixture(owned_dir):
    import hashlib
    import json
    # 승인 파일과 무관한 합성 fixture다. 실행 진입점으로 전달하지 않는다.
    packet = json.loads((K / "S5-PRODUCER-native-001-packet-DRAFT.json").read_text())
    source = owned_dir / "synthetic.csv"
    source.write_bytes((K / "S5-PRODUCER-native-001-input.csv").read_bytes())
    packet["pins"].pop(packet["input"])
    packet["input"] = str(source)
    packet["pins"][str(source)] = hashlib.sha256(source.read_bytes()).hexdigest()
    for key in ("work", "claim", "result", "runtime_log", "broker_log", "worker_log",
                "worker_result", "cli_log", "native_py_stdout"):
        packet[key] = str(owned_dir / key)
    broker_config = owned_dir / "synthetic-server.properties"
    text = Path(packet["broker_config"]).read_text()
    old_work = __import__("json").loads((K / "S5-PRODUCER-native-001-packet-DRAFT.json").read_text())["work"]
    broker_config.write_text(text.replace(old_work + "/broker-data", packet["work"] + "/broker-data"))
    packet["pins"].pop(packet["broker_config"])
    packet["broker_config"] = str(broker_config)
    packet["pins"][str(broker_config)] = hashlib.sha256(broker_config.read_bytes()).hexdigest()
    packet_path = owned_dir / "packet.json"
    packet_path.write_text(json.dumps(packet))
    return packet, packet_path


def test_prepare_draft_is_read_only(runner, packet_fixture):
    packet, path = packet_fixture
    before = {str(p): p.read_bytes() for p in path.parent.iterdir() if p.is_file()}
    assert isinstance(runner.prepare_check(path), dict)
    assert {str(p): p.read_bytes() for p in path.parent.iterdir() if p.is_file()} == before
    assert not Path(packet["work"]).exists()


def test_prepare_pin_mismatch_refused(runner, packet_fixture):
    packet, path = packet_fixture
    Path(packet["input"]).write_text("synthetic tampered")
    with pytest.raises(runner.Hold):
        runner.prepare_check(path)


def test_prepare_requires_exactly_two_synthetic_rows(runner, packet_fixture):
    import hashlib
    import json
    packet, path = packet_fixture
    source = Path(packet["input"])
    source.write_bytes(b"\n".join(source.read_bytes().splitlines()[:2]) + b"\n")
    packet["pins"][str(source)] = hashlib.sha256(source.read_bytes()).hexdigest()
    path.write_text(json.dumps(packet))
    with pytest.raises(runner.Hold):
        runner.prepare_check(path)


@pytest.mark.parametrize("key", ["work", "claim", "result", "runtime_log", "worker_log",
                                  "worker_result", "cli_log", "broker_log"])
def test_existing_destination_refused_without_modification(runner, packet_fixture, key):
    packet, _ = packet_fixture
    destination = Path(packet[key])
    if key == "work":
        destination.mkdir()
    else:
        destination.write_bytes(b"owned earlier; preserve")
    with pytest.raises(runner.Hold):
        runner.check_destinations(packet)
    if key == "work":
        assert list(destination.iterdir()) == []
    else:
        assert destination.read_bytes() == b"owned earlier; preserve"


@pytest.fixture
def authority_fixture(runner, packet_fixture, monkeypatch):
    import hashlib
    import json
    import shlex
    packet, path = packet_fixture
    decision_path = path.parent / "fixture-decision.json"
    driver = [packet["python"], "-I", "-B", packet["runner"], "--packet", str(path),
              "--decision", str(decision_path)]
    launcher = ["systemd-run", "--user", "--scope", "--unit=" + packet["unit"], "-p",
                "MemoryMax=5368709120", "-p", "MemorySwapMax=0", "-p", "OOMPolicy=kill"] + driver
    packet.update(execution_enabled=True, final_packet=str(path), driver_argv=driver, argv=launcher,
                  decision_path=str(decision_path), fixture_only=True)
    packet["exact_command"] = "set -C; " + shlex.join(launcher) + " > " + shlex.quote(packet["native_py_stdout"]) + " 2>&1"
    packet["commands"] = runner.expected_commands(packet)
    packet["worker_argv"] = driver + ["--worker"]
    path.write_text(json.dumps(packet))
    monkeypatch.setattr(runner, "FINAL_PACKET", str(path))
    monkeypatch.setattr(runner, "check_pins", lambda *a, **k: None)
    decision = dict(allow=True, scope=packet["scope"], packet_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                    argv=launcher, decision_path=str(decision_path))
    decision_path.write_text(json.dumps(decision))
    # 파일 pin/명령구조 시험은 prepare 전용 시험이 담당한다.
    monkeypatch.setattr(runner, "prepare_check", lambda *a, **k: packet)
    monkeypatch.setattr(sys, "orig_argv", driver)
    return packet, path, decision, decision_path, driver


@pytest.mark.parametrize("mutation", ["allowfalse", "oldscope", "wronghash", "launcherargv", "decisionpath",
                                       "driverargv", "disabled", "wrongfinalpath"])
def test_authority_mismatch_refused_before_claim(runner, authority_fixture, mutation):
    import json
    packet, path, decision, decision_path, driver = authority_fixture
    if mutation == "allowfalse":
        decision["allow"] = False
    elif mutation == "oldscope":
        decision["scope"] = "old-001-scope"
    elif mutation == "wronghash":
        decision["packet_sha256"] = "0" * 64
    elif mutation == "launcherargv":
        decision["argv"] = driver
    elif mutation == "decisionpath":
        decision["decision_path"] = str(path.parent / "old-decision.json")
    elif mutation == "driverargv":
        driver = driver + ["--extra"]
    elif mutation == "disabled":
        packet["execution_enabled"] = False
    elif mutation == "wrongfinalpath":
        packet["final_packet"] = str(path.parent / "old-packet.json")
    if mutation in ("disabled", "wrongfinalpath"):
        path.write_text(json.dumps(packet))
        decision["packet_sha256"] = __import__("hashlib").sha256(path.read_bytes()).hexdigest()
    decision_path.write_text(json.dumps(decision))
    with pytest.raises(runner.Hold):
        runner.validate_authority(path, decision_path, driver)
    assert not Path(packet["claim"]).exists()


def test_authority_binds_driver_and_launcher_separately(runner, authority_fixture):
    packet, path, _, decision_path, driver = authority_fixture
    assert runner.validate_authority(path, decision_path, driver) == packet
    assert not Path(packet["claim"]).exists()


@pytest.fixture
def cgroup_fixture(packet_fixture, runner, monkeypatch):
    packet, path = packet_fixture
    cgroup = path.parent / "fake-cgroup"
    cgroup.mkdir()
    packet["cgroup_path"] = "/fixture/" + packet["unit"] + ".scope"
    monkeypatch.setattr(runner, "self_cgroup", lambda *a: packet["cgroup_path"])
    for key, value in {"memory.max": str(packet["joint_cap"]), "memory.swap.max": "0",
                       "memory.oom.group": "1"}.items():
        (cgroup / key).write_text(value + "\n")
    return packet, cgroup


def test_exact_cgroup_limits_accept_fixture_only(runner, cgroup_fixture):
    packet, root = cgroup_fixture
    assert isinstance(runner.check_cgroup(packet, cgroup_root=root), dict)


@pytest.mark.parametrize("key,value", [("memory.max", "max"), ("memory.max", "5368709119"),
                                         ("memory.max", "6442450944"), ("memory.swap.max", "1"),
                                         ("memory.oom.group", "0")])
def test_cgroup_limits_fail_closed(runner, cgroup_fixture, key, value):
    packet, root = cgroup_fixture
    (root / key).write_text(value + "\n")
    with pytest.raises(runner.Hold):
        runner.check_cgroup(packet, cgroup_root=root)


@pytest.fixture
def budget_fixture(packet_fixture):
    import hashlib
    packet, path = packet_fixture
    guard = path.parent / "budget_double.py"
    calls = path.parent / "budget_calls.json"
    guard.write_text(
        "import json\nfrom pathlib import Path\n"
        "def check_execution_resources(*a, **k):\n    raise AssertionError('PG inspect forbidden')\n"
        "def calculate_execution_budget(**kwargs):\n"
        "    Path(" + repr(str(calls)) + ").write_text(json.dumps(kwargs))\n"
        "    return {'cap_bytes': 5368709120}\n")
    packet["resource_guard"] = str(guard)
    packet["pins"][str(guard)] = hashlib.sha256(guard.read_bytes()).hexdigest()
    meminfo = path.parent / "meminfo-double"
    meminfo.write_text("MemTotal: 16777216 kB\nMemAvailable: 12582912 kB\n")
    return packet, guard, calls, meminfo


def test_admission_calls_only_pinned_budget_with_explicit_pg_zero(runner, budget_fixture):
    import json
    packet, _, calls, meminfo = budget_fixture
    result = runner.resource_guard(packet, meminfo_path=meminfo)
    assert result["cap_bytes"] >= packet["joint_cap"]
    values = json.loads(calls.read_text())
    assert values["mem_total_bytes"] == 16777216 * 1024
    assert values["mem_available_bytes"] == 12582912 * 1024
    assert values["pg_connections"] == 0
    assert values["work_mem_bytes"] == 0
    assert values["maintenance_work_mem_bytes"] == 0
    assert values["separate_service_caps"] == []
    assert values.get("installation_only", False) is False


def test_admission_rejects_guard_pin_before_import(runner, budget_fixture):
    packet, guard, calls, meminfo = budget_fixture
    guard.write_text("raise AssertionError('must not import an unpinned guard')\n")
    with pytest.raises(runner.Hold):
        runner.resource_guard(packet, meminfo_path=meminfo)
    assert not calls.exists()


def test_admission_rejects_returned_cap_below_joint_cap(runner, budget_fixture):
    import hashlib
    packet, guard, _, meminfo = budget_fixture
    guard.write_text("def calculate_execution_budget(**kwargs):\n    return {'cap_bytes': 4294967296}\n")
    packet["pins"][str(guard)] = hashlib.sha256(guard.read_bytes()).hexdigest()
    with pytest.raises(runner.Hold):
        runner.resource_guard(packet, meminfo_path=meminfo)


class RowDouble(dict):
    def asDict(self):
        return dict(self)


@pytest.fixture
def readback_fixture(runner, packet_fixture, monkeypatch):
    # 현재 source helper가 합성 CSV를 DTO로 바꾸며, expected는 실 encoder로 독립 생성한다.
    monkeypatch.syspath_prepend(str(ROOT / "src"))
    from ingest.stream_replay import encode_replay_record
    packet, _ = packet_fixture
    digest, bounds, dtos = runner._fixture(packet)
    assert len(dtos) == 2
    assert digest == __import__("hashlib").sha256(Path(packet["input"]).read_bytes()).hexdigest()
    topic = packet["topic"]
    T0 = bounds[0] + 2_000_000
    sent_clocks = [T0 + 123, T0 + 333_456]
    expected = [encode_replay_record(**dto, run_generation=packet["generation"], T0_us=T0,
                t0_us=bounds[0], num=3, den=1, sent_at_us=sent,
                replay_batch_id=packet["generation"]) for dto, sent in zip(dtos, sent_clocks, strict=True)]
    rows = [RowDouble(topic=topic, partition=0, offset=i, key=bytearray(key),
                      value=bytearray(value), timestampType=1) for i, (key, value) in enumerate(expected)]
    manifest = dict(header=dict(topic=topic, partition=0, start_offset=0), attempts=2, acks=2,
                    errors=0, unacked=0, ack_offsets=[0, 1], capture_complete=True,
                    end=dict(kind="end", end_offset_exclusive=2, captured_by="fixture-admin",
                             captured_at_us=123456789, producer_stopped=True))
    return topic, expected, rows, manifest


def test_readback_compares_exact_bytes_offsets_and_counters(runner, readback_fixture):
    topic, expected, rows, manifest = readback_fixture
    result = runner.compare_readback(rows, topic=topic, start=0, end=2, expected=expected, manifest=manifest)
    assert isinstance(result, dict)
    # 바이트 비교 이후 보고값은 해시와 길이를 포함해야 한다.
    import hashlib
    import json
    report = json.dumps(result)
    for key, value in expected:
        assert hashlib.sha256(key).hexdigest() in report
        assert hashlib.sha256(value).hexdigest() in report


@pytest.mark.parametrize("mutation", ["keybyte", "valuebyte", "outside", "duplicateoffset", "topic",
                                       "partition", "timestamp", "count", "unacked", "end"])
def test_readback_mismatch_fails_closed(runner, readback_fixture, mutation):
    topic, expected, rows, manifest = readback_fixture
    if mutation == "keybyte":
        rows[0]["key"] = b"wrong-key"
    elif mutation == "valuebyte":
        rows[0]["value"] = b'{"synthetic":9}'
    elif mutation == "outside":
        rows[1]["offset"] = 2
    elif mutation == "duplicateoffset":
        rows[1]["offset"] = 0
    elif mutation == "topic":
        rows[0]["topic"] = "shop.events.replay.other"
    elif mutation == "partition":
        rows[0]["partition"] = 1
    elif mutation == "timestamp":
        rows[0]["timestampType"] = 0
    elif mutation == "count":
        rows.pop()
    elif mutation == "unacked":
        manifest["acks"] = 1
        manifest["unacked"] = 1
    elif mutation == "end":
        manifest["end"]["end_offset_exclusive"] = 3
    with pytest.raises(runner.Hold):
        runner.compare_readback(rows, topic=topic, start=0, end=2, expected=expected, manifest=manifest)


@pytest.mark.parametrize("timeout", [False, True])
def test_gateway_teardown_order_and_timeout_preserves_process(runner, timeout):
    from types import SimpleNamespace
    events, records = [], []
    proc = ProcessDouble(events, timeout=timeout)
    spark = SimpleNamespace(stop=lambda: events.append("spark.stop"))
    gateway = SimpleNamespace(shutdown=lambda: events.append("gateway.shutdown"))
    assert runner.teardown_native(spark, gateway, proc, timeout=20, record=records.append) is (not timeout)
    assert events == ["spark.stop", "gateway.shutdown", "stdin.close", ("wait", 20)]
    assert records[-1]["reaped"] is (not timeout)
    if timeout:
        assert records[-1]["status"] == "HOLD"
        assert proc.returncode is None


def test_teardown_unknown_prevents_broker_signal(runner):
    from types import SimpleNamespace
    events, records = [], []
    error = RuntimeError("synthetic stop failure")
    def stop():
        events.append("spark.stop")
        raise error
    proc = ProcessDouble(events)
    reaped = runner.teardown_native(SimpleNamespace(stop=stop),
        SimpleNamespace(shutdown=lambda: events.append("gateway.shutdown")),
        proc, timeout=20, record=records.append)
    assert reaped is False
    assert events == ["spark.stop"]
    assert records[-1]["status"] == "HOLD"
    assert runner.stop_owned_broker(proc, identity={}, worker_reaped=True,
        gateway_reaped=reaped, timeout=30, record=records.append) is False
    assert events == ["spark.stop"]


@pytest.mark.parametrize("worker_reaped,gateway_reaped", [(False, False), (False, True), (True, False)])
def test_broker_preserved_until_worker_and_gateway_reaped(runner, worker_reaped, gateway_reaped):
    events, records = [], []
    proc = ProcessDouble(events)
    assert runner.stop_owned_broker(proc, identity={}, worker_reaped=worker_reaped,
        gateway_reaped=gateway_reaped, timeout=30, record=records.append) is False
    assert events == []
    assert records[-1]["status"] == "HOLD"


@pytest.mark.parametrize("identity_changed", [False, True])
def test_broker_termination_requires_exact_owned_identity(runner, monkeypatch, identity_changed):
    events, records = [], []
    proc = ProcessDouble(events)
    identity = dict(pid=proc.pid, startticks=1234, ppid=os.getpid(), cgroup="/fixture.scope",
                    argv=[b"fixture-java", b"fixture-server.properties"])
    observed = dict(identity, startticks=9999) if identity_changed else dict(identity)
    monkeypatch.setattr(runner, "process_identity", lambda pid: observed)
    result = runner.stop_owned_broker(proc, identity=identity, worker_reaped=True,
        gateway_reaped=True, timeout=30, record=records.append)
    assert result is (not identity_changed)
    assert events == ([] if identity_changed else ["terminate", ("wait", 30)])


def test_zero_pid_is_not_a_real_owned_native_process(runner):
    with pytest.raises(runner.Hold):
        runner.process_identity(0)


def test_minimal_native_env_excludes_inherited_secrets(runner, packet_fixture, monkeypatch):
    packet, _ = packet_fixture
    for name in ("PGPASSWORD", "POSTGRES_PASSWORD", "AWS_SECRET_ACCESS_KEY", "GOOGLE_CREDENTIALS",
                 "AZURE_CLIENT_SECRET", "SSH_AUTH_SOCK", "PYSPARK_GATEWAY_SECRET", "PYSPARK_GATEWAY_PORT"):
        monkeypatch.setenv(name, "synthetic-secret-marker")
    env = runner.minimal_env(packet)
    assert not any(name.startswith(("PG", "POSTGRES", "AWS", "GOOGLE", "AZURE", "SSH")) for name in env)
    assert "PYSPARK_GATEWAY_SECRET" not in env and "PYSPARK_GATEWAY_PORT" not in env
    assert "synthetic-secret-marker" not in env.values()
    assert env["JAVA_HOME"] == packet["java_home"]
    assert env["TMPDIR"].startswith(packet["work"] + "/")


def test_parent_worker_timeout_preserves_original_hold_and_broker(runner, packet_fixture, monkeypatch):
    import json
    packet, path = packet_fixture
    packet.update(driver_argv=["fixture-driver"], argv=["fixture-launcher"], worker_argv=["fixture-worker"])
    packet["commands"] = runner.expected_commands(packet)
    decision = path.parent / "non-authority-fixture.json"
    decision.write_text("{}")
    events, launched = [], []
    def identity(pid):
        is_broker = any(proc.pid == pid and argv == packet["commands"]["start"] for argv, proc in launched)
        argv = [b"kafka.Kafka", packet["broker_config"].encode()] if is_broker else [b"synthetic-only"]
        return dict(pid=pid, startticks=pid + 1000, ppid=os.getpid(), cgroup="/fixture.scope", argv=argv)
    monkeypatch.setattr(runner, "process_identity", identity)
    monkeypatch.setattr(runner, "check_cgroup", lambda *a: {})
    monkeypatch.setattr(runner, "resource_guard", lambda *a: {"cap_bytes": packet["joint_cap"]})
    monkeypatch.setattr(runner, "reject_duplicates", lambda *a: None)
    monkeypatch.setattr(runner, "check_ports", lambda: None)
    monkeypatch.setattr(runner, "ready_gate", lambda *a: None)
    def popen(argv, **kwargs):
        assert kwargs["stdout"] is kwargs["stderr"]
        assert hasattr(kwargs["stdout"], "fileno")
        assert kwargs["stdin"] == subprocess.DEVNULL
        assert kwargs["cwd"] == packet["work"]
        assert "PYSPARK_GATEWAY_SECRET" not in kwargs["env"]
        proc = ProcessDouble(events, timeout=argv == packet["worker_argv"])
        proc.pid = 99112233 + len(launched)
        launched.append((argv, proc))
        return proc
    monkeypatch.setattr(subprocess, "Popen", popen)
    with pytest.raises(runner.Hold) as raised:
        runner.run_parent(packet, path, decision)
    assert "worker timeout" in str(raised.value)
    assert not any(event == "terminate" for event in events)
    assert launched[-1][0] == packet["worker_argv"]
    assert launched[-1][1].returncode is None
    assert json.loads(Path(packet["result"]).read_text())["status"] == "HOLD"
    records = [json.loads(line) for line in Path(packet["runtime_log"]).read_text().splitlines()]
    assert any(r["stage"] == "worker:timeout" and r["reaped"] is False for r in records)
    assert not any(r["stage"] == "broker:before_terminate" for r in records)


@pytest.mark.parametrize("mutation", ["missingclaim", "startticks", "ppid", "cgroup", "olddecision", "oldworkerargv"])
def test_worker_cannot_bypass_parent_claim_authority(runner, packet_fixture, monkeypatch, mutation):
    import hashlib
    import json
    packet, path = packet_fixture
    packet.update(driver_argv=["synthetic-driver"], argv=["synthetic-launcher"],
                  worker_argv=["synthetic-driver", "--worker"])
    path.write_text(json.dumps(packet))
    decision = path.parent / "synthetic-decision.json"
    decision.write_text("{}")
    parent = dict(pid=os.getppid(), startticks=12345, ppid=100,
                  cgroup="/fixture.scope", argv=[b"synthetic-driver"])
    claim = dict(pid=parent["pid"], startticks=parent["startticks"], cgroup=parent["cgroup"],
                 packet_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                 decision_sha256=hashlib.sha256(decision.read_bytes()).hexdigest(),
                 driver_argv=packet["driver_argv"], argv=packet["argv"])
    actual = packet["worker_argv"]
    if mutation == "startticks":
        claim["startticks"] -= 1
    elif mutation == "ppid":
        claim["pid"] += 1
    elif mutation == "cgroup":
        claim["cgroup"] = "/old.scope"
    elif mutation == "olddecision":
        claim["decision_sha256"] = "0" * 64
    elif mutation == "oldworkerargv":
        actual = ["old-worker", "--worker"]
    if mutation != "missingclaim":
        Path(packet["claim"]).write_text(json.dumps(claim))
    monkeypatch.setattr(runner, "validate_authority", lambda *a: packet)
    monkeypatch.setattr(runner, "check_cgroup", lambda *a: {})
    monkeypatch.setattr(runner, "process_identity", lambda pid: parent)
    monkeypatch.setattr(runner, "self_cgroup", lambda *a: "/fixture.scope")
    def forbidden(*a, **k):
        pytest.fail("worker authority 거부 전에 실행/claim 생성 금지")
    monkeypatch.setattr(runner, "native_worker", forbidden)
    monkeypatch.setattr(runner, "exclusive_json", forbidden)
    with pytest.raises((runner.Hold, FileNotFoundError)):
        runner.worker_entry(path, decision, actual)
    assert not Path(packet["work"]).exists()


def test_prepare_cli_disabled_draft_creates_no_outputs(runner, packet_fixture):
    packet, path = packet_fixture
    before = {p.name: p.read_bytes() for p in path.parent.iterdir() if p.is_file()}
    assert runner.main(["--packet", str(path), "--prepare-check"]) == 0
    assert {p.name: p.read_bytes() for p in path.parent.iterdir() if p.is_file()} == before
    assert not Path(packet["work"]).exists()
    assert runner.main(["--packet", str(path), "--prepare-check", "--worker"]) != 0


def test_prepare_command_structure_tamper_refused(runner, packet_fixture):
    import json
    packet, path = packet_fixture
    packet["commands"] = runner.expected_commands(packet)
    packet["commands"]["topic_create"] += ["--partitions", "2"]
    path.write_text(json.dumps(packet))
    with pytest.raises(runner.Hold):
        runner.prepare_check(path)


def test_prepare_relative_output_path_refused(runner, packet_fixture):
    import json
    packet, path = packet_fixture
    packet["work"] = "relative-work"
    path.write_text(json.dumps(packet))
    with pytest.raises(runner.Hold):
        runner.prepare_check(path)


@pytest.fixture
def complete_pin_fixture(packet_fixture):
    import hashlib
    packet, path = packet_fixture
    base = path.parent / "pinned-runtime"
    base.mkdir()
    for key, name in {"runner": "runner.py", "python": "python-double", "resource_guard": "guard.py"}.items():
        target = base / name
        target.write_text("synthetic pin fixture only")
        packet[key] = str(target)
    for key, folder, filename in [("source_root", "source", "fixture.py"),
                                  ("java_home", "java", "bin/java"),
                                  ("broker_home", "broker", "bin/server.sh"),
                                  ("spark_python_root", "site", "pyspark/fixture.py")]:
        target = base / folder / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("synthetic pin fixture only")
        packet[key] = str(base / folder)
    for relative in ("broker/libs/broker.jar", "site/py4j/fixture.py"):
        target = base / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("synthetic pin fixture only")
    packet["connector_jars"] = []
    for i in range(4):
        target = base / ("connector" + str(i) + ".jar")
        target.write_text("synthetic pin fixture only")
        packet["connector_jars"].append(str(target))
    packet["pins"] = {str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                      for p in base.rglob("*") if p.is_file()}
    for key in ("input", "broker_config"):
        packet["pins"][packet[key]] = hashlib.sha256(Path(packet[key]).read_bytes()).hexdigest()
    return packet


def test_complete_pins_validate_files_without_starting_runtime(runner, complete_pin_fixture):
    runner.check_pins(complete_pin_fixture, complete=True)


@pytest.mark.parametrize("kind", ["runner", "source", "java", "broker", "connector", "py4j", "guard"])
def test_required_runtime_pin_omission_fails_closed(runner, complete_pin_fixture, kind):
    packet = complete_pin_fixture
    paths = dict(runner=packet["runner"], source=str(Path(packet["source_root"]) / "fixture.py"),
                 java=str(Path(packet["java_home"]) / "bin/java"),
                 broker=str(Path(packet["broker_home"]) / "libs/broker.jar"),
                 connector=packet["connector_jars"][0],
                 py4j=str(Path(packet["spark_python_root"]) / "py4j/fixture.py"),
                 guard=packet["resource_guard"])
    packet["pins"].pop(paths[kind])
    with pytest.raises(runner.Hold):
        runner.check_pins(packet, complete=True)


def test_worker_original_failure_hold_preserves_partial_without_claim_recreation(runner, packet_fixture, monkeypatch):
    import hashlib
    import json
    packet, path = packet_fixture
    packet.update(driver_argv=["synthetic-driver"], argv=["synthetic-launcher"],
                  worker_argv=["synthetic-driver", "--worker"])
    path.write_text(json.dumps(packet))
    decision = path.parent / "fixture-decision.json"
    decision.write_text("{}")
    parent = dict(pid=os.getppid(), startticks=12345, ppid=100,
                  cgroup="/fixture.scope", argv=[b"synthetic-driver"])
    claim = dict(pid=parent["pid"], startticks=parent["startticks"], cgroup=parent["cgroup"],
                 packet_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                 decision_sha256=hashlib.sha256(decision.read_bytes()).hexdigest(),
                 driver_argv=packet["driver_argv"], argv=packet["argv"])
    claim_path = Path(packet["claim"])
    claim_path.write_text(json.dumps(claim))
    original_claim = claim_path.read_bytes()
    Path(packet["work"]).mkdir()
    partial = Path(packet["work"]) / "partial-producer.jsonl"
    original_error = RuntimeError("synthetic controller original failure")
    def native(*args):
        with partial.open("x") as f:
            f.write('{"kind":"header","fixture_only":true}\n')
        raise original_error
    monkeypatch.setattr(runner, "native_worker", native)
    monkeypatch.setattr(runner, "validate_authority", lambda *a: packet)
    monkeypatch.setattr(runner, "check_cgroup", lambda *a: {})
    monkeypatch.setattr(runner, "process_identity", lambda pid: dict(parent, pid=pid))
    monkeypatch.setattr(runner, "self_cgroup", lambda *a: "/fixture.scope")
    with Path(packet["runtime_log"]).open("x") as runtime:
        # 실제 환경을 읽거나 지우지 않고 worker에 넘길 최소 환경만 흉내 낸다.
        monkeypatch.setattr(os, "environ", {"PNATIVE_RUNTIME_FD": str(runtime.fileno())})
        with pytest.raises(RuntimeError) as raised:
            runner.worker_entry(path, decision, packet["worker_argv"])
    assert raised.value is original_error
    assert claim_path.read_bytes() == original_claim
    assert partial.read_bytes() == b'{"kind":"header","fixture_only":true}\n'
    result = json.loads(Path(packet["worker_result"]).read_text())
    assert result["status"] == "HOLD" and result["gateway_reaped"] is False
    records = [json.loads(line) for line in Path(packet["runtime_log"]).read_text().splitlines()]
    assert records[-1]["stage"] == "worker:HOLD"


@pytest.mark.parametrize("exit_code", [1, 0, 143, -15])
def test_safety_broker_reaped_is_distinct_from_clean_exit(runner, monkeypatch, exit_code):
    # 가짜 broker 회수 사실과 허용 정상 종료코드를 각각 검증한다.
    events, records = [], []
    proc = ProcessDouble(events)
    def wait(timeout):
        events.append(("wait", timeout))
        proc.returncode = exit_code
        return exit_code
    proc.wait = wait
    identity = dict(pid=proc.pid, startticks=321, ppid=os.getpid(), cgroup="/fixture.scope",
                    argv=[b"kafka.Kafka", b"synthetic-server.properties"])
    monkeypatch.setattr(runner, "process_identity", lambda pid: dict(identity))
    accepted = runner.stop_owned_broker(proc, identity=identity, worker_reaped=True,
        gateway_reaped=True, timeout=30, record=records.append)
    assert any(r.get("reaped") is True and r.get("exit") == exit_code for r in records)
    assert proc.returncode == exit_code
    assert events == ["terminate", ("wait", 30)]
    if exit_code == 1:
        assert accepted is False, "회수된 broker exit1은 정상 종료/PASS를 허용하면 안 된다"
        assert any(r.get("status") == "HOLD" for r in records)
    else:
        assert accepted is True


def test_safety_pinned_guard_source_ignores_owned_stale_pyc(runner, owned_dir):
    import hashlib
    import py_compile
    import importlib.util
    # 동일 mtime/size의 오래된 bytecode가 정확히 pin한 source를 대체하지 못해야 한다.
    guard = owned_dir / "stale_guard.py"
    old = b'def calculate_execution_budget(**kw):\n    return {"cap_bytes": 0}\n'
    source = b'def calculate_execution_budget(**kw):\n    return {"cap_bytes": 5}\n'
    assert len(old) == len(source)
    guard.write_bytes(old)
    original = guard.stat()
    cache = Path(importlib.util.cache_from_source(str(guard)))
    py_compile.compile(str(guard), cfile=str(cache), doraise=True,
                       invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
    cached_bytes = cache.read_bytes()
    guard.write_bytes(source)
    os.utime(guard, ns=(original.st_atime_ns, original.st_mtime_ns))
    assert guard.stat().st_size == len(old)
    assert guard.stat().st_mtime_ns == original.st_mtime_ns
    digest = hashlib.sha256(source).hexdigest()
    assert hashlib.sha256(guard.read_bytes()).hexdigest() == digest
    meminfo = owned_dir / "synthetic-meminfo"
    meminfo.write_text("MemTotal: 64000000 kB\nMemAvailable: 48000000 kB\n")
    packet = dict(resource_guard=str(guard), pins={str(guard): digest}, joint_cap=5)
    observed = runner.resource_guard(packet, meminfo_path=meminfo)
    assert observed["cap_bytes"] == 5
    assert guard.read_bytes() == source
    assert cache.read_bytes() == cached_bytes


def test_safety_noclobber_exact_command_control(runner, authority_fixture):
    import hashlib
    import json
    import shlex
    packet, path, decision, decision_path, driver = authority_fixture
    # 공백 경로도 stdout의 한 인자로 인용된 형태만 결속한다. 셸은 실행하지 않는다.
    packet["native_py_stdout"] = str(path.parent / "owned stdout.log")
    packet["exact_command"] = "set -C; " + shlex.join(packet["argv"]) + " > " + shlex.quote(packet["native_py_stdout"]) + " 2>&1"
    path.write_text(json.dumps(packet))
    decision["packet_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    decision_path.write_text(json.dumps(decision))
    assert runner.validate_authority(path, decision_path, driver) == packet
    assert not Path(packet["native_py_stdout"]).exists()
    assert not Path(packet["claim"]).exists()


def test_safety_bare_stdout_redirection_rejected(runner, authority_fixture):
    import hashlib
    import json
    import shlex
    packet, path, decision, decision_path, driver = authority_fixture
    packet["exact_command"] = shlex.join(packet["argv"]) + " > " + packet["native_py_stdout"] + " 2>&1"
    path.write_text(json.dumps(packet))
    decision["packet_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    decision_path.write_text(json.dumps(decision))
    with pytest.raises(runner.Hold):
        runner.validate_authority(path, decision_path, driver)
    assert not Path(packet["native_py_stdout"]).exists()
    assert not Path(packet["claim"]).exists()

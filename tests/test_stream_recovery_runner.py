"""S5-RRUN 준비 경계 시험. Native 통합 성공의 근거가 아니다."""
from pathlib import Path
import importlib.util
import sys
import pytest

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "scripts/run_s5_stream_recovery_001.py"


def load_runner():
    spec = importlib.util.spec_from_file_location("s5_recovery_runner_under_test", RUNNER)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_recovery_runner_entrypoint():
    assert RUNNER.is_file(), "scoped recovery runner missing"


def test_preparation_api_exists_without_native_imports(runner):
    assert callable(runner.prepare_check)
    assert callable(runner.validate_authority)
    assert callable(runner.run_parent)


@pytest.fixture
def runner(monkeypatch):
    # import 및 모든 시험에서 실제 프로세스/소켓/PG 실행을 금지한다.
    import socket
    import subprocess
    import os
    import builtins
    def forbidden(*args, **kwargs):
        raise AssertionError("실제 외부 자원 접근 금지")
    original_import = builtins.__import__
    def guarded_import(name, *args, **kwargs):
        if name.split(".")[0] in {"pyspark", "psycopg", "kafka", "confluent_kafka"}:
            raise AssertionError("Native/PG/Kafka import 금지")
        return original_import(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", guarded_import)
    import io
    original_io_open, original_open = io.open, builtins.open
    def protect_open(original):
        def checked(file, *args, **kwargs):
            if isinstance(file, (str, bytes, Path)):
                name = str(file).lower()
                if name.startswith(("/proc/", "/sys/")):
                    raise AssertionError("실제 process/cgroup 관측 금지: provider double 필요")
                if any((".env" in part and part != ".env.example") or "credential" in part
                       for part in name.split("/")):
                    raise AssertionError("비밀 파일 실제 읽기 금지")
            return original(file, *args, **kwargs)
        return checked
    monkeypatch.setattr(io, "open", protect_open(original_io_open))
    monkeypatch.setattr(builtins, "open", protect_open(original_open))
    monkeypatch.setattr(os, "kill", forbidden)
    monkeypatch.setattr(os, "killpg", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(subprocess, "run", forbidden)
    class ForbiddenSocket(socket.socket):
        def __new__(cls,*args,**kwargs):
            raise AssertionError("실제 socket 생성 금지")
    monkeypatch.setattr(socket, "socket", ForbiddenSocket)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    return load_runner()


def test_nonfinal_packet_path_rejected_before_read(runner, monkeypatch):
    def forbidden_read(*args, **kwargs):
        raise AssertionError("잘못된 경로는 읽기 전 거절해야 한다")
    monkeypatch.setattr(Path, "read_bytes", forbidden_read)
    monkeypatch.setattr(Path, "read_text", forbidden_read)
    with pytest.raises(runner.Hold):
        runner.prepare_check("/tmp/unbound-packet.json")


def test_standalone_worker_denied(runner, monkeypatch):
    monkeypatch.setattr(runner, "read_json", lambda path: {})
    with pytest.raises(runner.Hold):
        runner.worker_entry(str(runner.FINAL_PACKET), "/tmp/wrong-decision.json", [])


class ProcessDouble:
    def __init__(self, events, code=0, error=None):
        self.pid = 43210
        self.events, self.code, self.error = events, code, error
        self.returncode = None
        self.stdin = self
    def close(self):
        self.events.append("stdin.close")
    def wait(self, *, timeout):
        self.events.append(("wait", timeout))
        if self.error:
            raise self.error
        self.returncode = self.code
        return self.code
    def terminate(self):
        self.events.append("terminate")
    def send_signal(self, sig):
        self.events.append(("signal", sig))
    def poll(self):
        return None
    def kill(self):
        raise AssertionError("강제 종료 금지")


def test_wait_timeout_preserves_process(runner):
    import subprocess
    events, records = [], []
    proc = ProcessDouble(events, error=subprocess.TimeoutExpired("double", 7))
    assert runner.wait_owned(proc, timeout=7, stage="worker", record=records.append) is False
    assert records[-1]["status"] == "HOLD"
    assert records[-1]["reaped"] is False
    assert events == [("wait", 7)]


def test_gateway_teardown_order_and_bounded_wait(runner):
    from types import SimpleNamespace
    events, records = [], []
    spark = SimpleNamespace(stop=lambda: events.append("spark.stop"))
    gateway = SimpleNamespace(shutdown=lambda: events.append("gateway.shutdown"))
    proc = ProcessDouble(events)
    assert runner.teardown_native(spark, gateway, proc, timeout=20, record=records.append) is True
    assert events == ["spark.stop", "gateway.shutdown", "stdin.close", ("wait", 20)]


def test_foreign_broker_identity_is_preserved(runner, monkeypatch):
    events, records = [], []
    owned = {"pid":43210,"startticks":100,"ppid":200,"cgroup":"/owned","argv":[b"java", b"kafka.Kafka", b"owned-config"]}
    foreign = dict(owned, startticks=101)
    monkeypatch.setattr(runner, "process_identity", lambda pid: foreign)
    assert runner.stop_owned_broker(ProcessDouble(events), identity=owned,
        worker_reaped=True, gateway_reaped=True, timeout=30, record=records.append) is False
    assert records[-1]["status"] == "HOLD"
    assert events == []


def test_existing_destination_preserved(runner, tmp_path):
    existing = tmp_path / "kept-result.json"
    existing.write_bytes(b"original")
    with pytest.raises(runner.Hold):
        runner.check_destinations({"outputs":{
            "claim":str(tmp_path / "claim"), "result":str(existing),
            "runtime_log":str(tmp_path / "runtime"), "stdout":str(tmp_path / "stdout")},
            "cases":[], "pins":{}})
    assert existing.read_bytes() == b"original"


@pytest.mark.parametrize("worker_reaped,gateway_reaped", [(False, True), (True, False)])
def test_broker_shutdown_waits_for_owned_children(runner, monkeypatch, worker_reaped, gateway_reaped):
    events = []
    identity = {"pid":43210,"startticks":100,"ppid":200,"cgroup":"/owned","argv":[b"java", b"kafka.Kafka", b"owned-config"]}
    monkeypatch.setattr(runner, "process_identity", lambda pid: identity)
    monkeypatch.setattr(runner.os, "getpid", lambda: 200)
    assert runner.stop_owned_broker(ProcessDouble(events), identity=identity,
        worker_reaped=worker_reaped, gateway_reaped=gateway_reaped,
        timeout=30, record=lambda event: None) is False
    assert events == []


@pytest.mark.parametrize("code", [0, 143, -15])
def test_only_normal_owned_broker_stop_is_clean(runner, monkeypatch, code):
    import signal
    events = []
    identity = {"pid":43210,"startticks":100,"ppid":200,"cgroup":"/owned","argv":[b"java", b"kafka.Kafka", b"owned-config"]}
    monkeypatch.setattr(runner, "process_identity", lambda pid: identity)
    monkeypatch.setattr(runner.os, "getpid", lambda: 200)
    assert runner.stop_owned_broker(ProcessDouble(events, code=code), identity=identity,
        worker_reaped=True, gateway_reaped=True, timeout=30, record=lambda event: None) is True
    assert events[-1] == ("wait", 30)
    assert events[0] in ["terminate", ("signal", signal.SIGTERM)]


def test_abnormal_owned_broker_exit_is_hold(runner, monkeypatch):
    events = []
    identity = {"pid":43210,"startticks":100,"ppid":200,"cgroup":"/owned","argv":[b"java", b"kafka.Kafka", b"owned-config"]}
    monkeypatch.setattr(runner, "process_identity", lambda pid: identity)
    monkeypatch.setattr(runner.os, "getpid", lambda: 200)
    assert runner.stop_owned_broker(ProcessDouble(events, code=1), identity=identity,
        worker_reaped=True, gateway_reaped=True, timeout=30, record=lambda event: None) is False
    assert events[-1] == ("wait", 30)


def test_native_boundary_incomplete_fails_before_any_launch(runner):
    result = runner.run_parent({"scope":runner.SCOPE,
        "phase_authority":runner.PHASE_AUTHORITY,"cases":runner._case_ids()},
        runner.FINAL_PACKET, runner.FINAL_DECISION)
    assert result["status"] == "HOLD"
    assert result["native_executed"] is False


def test_unplanned_phase_never_restarts_or_resumes(runner):
    class Boundary:
        def __init__(self):
            self.events = []
        def execute_phase(self, case, phase):
            self.events.append(("execute", phase))
            raise RuntimeError("unplanned double failure")
        def teardown(self, case, phase):
            self.events.append(("teardown", phase))
            return {"worker_reaped": True, "gateway_reaped": True}
        def verify_phase(self, case, phase, result):
            raise AssertionError("실패한 phase 검증/재개 금지")
        def restart_broker(self, case, result):
            raise AssertionError("예상 밖 실패 후 broker 재시작 금지")
    boundary = Boundary()
    with pytest.raises((runner.Hold, RuntimeError)):
        runner.worker_phase({}, {"fault_point":1}, "expected_fault", boundary=boundary)
    assert ("execute", "planned_resume") not in boundary.events
    assert all(event[0] != "restart" for event in boundary.events)


class PhaseDouble:
    """실제 처리 대신 호출 순서만 기록한다. native 증거를 만들지 않는다."""
    def __init__(self, *, fault_point=1, unknown=False):
        self.events = []
        self.fault_point = fault_point
        self.unknown = unknown
    def execute_phase(self, case, phase):
        self.events.append(("execute", phase))
        return {"planned_fault": phase == "expected_fault", "fault_point": self.fault_point,
            "batch_id":3, "commit_known": not self.unknown, "query_stopped":True,
            "next_offset":1, "checkpoint_committed":True, "query_alive":True}
    def teardown(self, case, phase):
        self.events.append(("teardown", phase))
        return {"query_stopped":True,"worker_reaped":True,"gateway_reaped":True,"gateway_exit":0}
    def verify_phase(self, case, phase, result):
        self.events.append(("verify", phase))
        return True
    def restart_broker(self, case, result):
        self.events.append(("restart", case["fault_point"]))
        return {"restart_count":1,"old_reaped":True,"ready":True,"query_alive":True,"same_data":True}


@pytest.mark.parametrize("fault_point", [1, 2])
def test_planned_fault_phase_requires_reaping_and_evidence(runner, fault_point):
    boundary = PhaseDouble(fault_point=fault_point)
    runner.worker_phase({}, {"fault_point":fault_point}, "expected_fault", boundary=boundary)
    assert boundary.events[0] == ("execute", "expected_fault")
    assert ("teardown", "expected_fault") in boundary.events
    assert ("verify", "expected_fault") in boundary.events
    assert not any(event[0] == "restart" for event in boundary.events)


@pytest.mark.parametrize("fault_point", [1, 2])
def test_unknown_commit_is_hold(runner, fault_point):
    boundary = PhaseDouble(fault_point=fault_point, unknown=True)
    with pytest.raises(runner.Hold):
        runner.worker_phase({}, {"fault_point":fault_point}, "expected_fault", boundary=boundary)
    assert not any(event == ("execute", "planned_resume") for event in boundary.events)


def test_wrong_phase_case_refused_before_effect(runner):
    boundary = PhaseDouble()
    with pytest.raises(runner.Hold):
        runner.worker_phase({}, {"fault_point":1}, "broker_restart", boundary=boundary)
    assert boundary.events == []


@pytest.mark.parametrize("changed", ["path", "memory.max", "memory.swap.max", "memory.oom.group"])
def test_cgroup_ownership_and_exact_caps(runner, monkeypatch, tmp_path, changed):
    values = {"memory.max":"5368709120", "memory.swap.max":"0", "memory.oom.group":"1"}
    current = "/owned/s5-recovery-double.scope"
    monkeypatch.setattr(runner, "self_cgroup", lambda: current)
    for name, value in values.items():
        (tmp_path / name).write_text(value)
    packet = {"cgroup":{"path":current}}
    assert runner.check_cgroup(packet, cgroup_root=tmp_path) == values
    if changed == "path":
        packet["cgroup"]["path"] = "/foreign.scope"
    else:
        (tmp_path / changed).write_text("max" if changed == "memory.max" else "9")
    with pytest.raises(runner.Hold):
        runner.check_cgroup(packet, cgroup_root=tmp_path)


def pg_contract():
    return {"container":"elp-stage0-postgres-1", "driver_connections":2,
        "executor_connections":1,"lock_connections":1,"work_mem_bytes":4194304,
        "maintenance_work_mem_bytes":16777216,"growth_reserve_bytes":67108864,
        "settings_env_file":"/never-read/private.env", "server_global_changes":False}


@pytest.mark.parametrize("field,value", [("container","other"), ("executor_connections",2),
    ("growth_reserve_bytes",0),("server_global_changes",True)])
def test_pg_bounds_and_owner_container_without_secret_read(runner, monkeypatch, field, value):
    def forbidden(*args, **kwargs):
        raise AssertionError("비밀 파일을 stat/read 하면 안 된다")
    monkeypatch.setattr(Path, "read_text", forbidden)
    monkeypatch.setattr(Path, "read_bytes", forbidden)
    monkeypatch.setattr(Path, "stat", forbidden)
    pg = pg_contract()
    runner._check_pg({"pg":pg})
    pg[field] = value
    with pytest.raises(runner.Hold):
        runner._check_pg({"pg":pg})


def argv_contract(runner):
    import shlex
    parent = ["/double/python", "-I", "-B", runner.SELF, "--packet", runner.FINAL_PACKET,
        "--decision", runner.FINAL_DECISION]
    launcher = ["systemd-run", "--user", "--scope", "--unit=s5-recovery-double", "-p",
        "MemoryMax=5368709120", "-p", "MemorySwapMax=0", "-p", "OOMPolicy=kill", *parent]
    workers = {f"{i}:{phase}":parent + ["--worker-case",str(i),"--worker-phase",phase]
        for i, phases in [(1,["expected_fault","planned_resume"]),
                          (2,["expected_fault","planned_resume"]),(3,["broker_restart"])] for phase in phases}
    return {"runtime":{"python":"/double/python"}, "parent_argv":parent,"worker_argv":workers,
        "cgroup":{"unit":"s5-recovery-double","path":"/owned/s5-recovery-double.scope"},
        "systemd_launcher":launcher,"stdout":"/double/output log", "outputs":{"stdout":"/double/output log"},
        "command":"set -C; " + shlex.join(launcher) + " > " + shlex.quote("/double/output log") + " 2>&1"}


@pytest.mark.parametrize("field", ["parent_argv","worker_argv","command","systemd_launcher"])
def test_exact_parent_worker_argv_and_shell_command(runner, field):
    packet = argv_contract(runner)
    runner._check_argv(packet)
    if field == "command":
        packet[field] += " "
    elif field == "worker_argv":
        packet[field]["1:expected_fault"] += ["--extra"]
    else:
        packet[field] += ["--extra"]
    with pytest.raises(runner.Hold):
        runner._check_argv(packet)


@pytest.mark.parametrize("field", ["packet_sha256","scope","allow","phase_authority","caps","outputs","argv"])
def test_authority_binds_exact_bytes_and_argv(runner, monkeypatch, field):
    import copy
    packet = argv_contract(runner)
    packet.update(execution_allowed=True, phase_authority=copy.deepcopy(runner.PHASE_AUTHORITY),caps=dict(runner.CAPS))
    decision = {key:copy.deepcopy(packet[key]) for key in
        ["systemd_launcher","command","worker_argv","phase_authority","outputs","caps"]}
    decision.update(allow=True, scope=runner.SCOPE, decision_path=runner.FINAL_DECISION,packet_sha256="1"*64)
    monkeypatch.setattr(runner, "prepare_check", lambda path, **kwargs: packet)
    monkeypatch.setattr(runner, "read_json", lambda path: decision)
    monkeypatch.setattr(runner, "sha256", lambda path: "1"*64)
    argv = list(packet["parent_argv"])
    assert runner.validate_authority(runner.FINAL_PACKET,runner.FINAL_DECISION,argv) == (packet,decision)
    if field == "argv":
        argv += ["--extra"]
    elif field in {"phase_authority","caps","outputs"}:
        decision[field] = {}
    elif field == "allow":
        decision[field] = False
    else:
        decision[field] = "wrong"
    with pytest.raises(runner.Hold):
        runner.validate_authority(runner.FINAL_PACKET,runner.FINAL_DECISION,argv)


def test_pin_mismatch_rejected_without_runtime_execution(runner, monkeypatch):
    packet = {"runtime":{"python":"/double/python","java_home":"/double/java",
        "broker_home":"/double/broker","spark_python_root":"/double/spark"},
        "pins":{"/double/public.py":"1"*64}}
    monkeypatch.setattr(Path,"is_file",lambda path: True)
    monkeypatch.setattr(runner,"sha256",lambda path: "2"*64)
    with pytest.raises(runner.Hold, match="pin mismatch"):
        runner.check_pins(packet)


@pytest.fixture
def memory_preparation(runner, monkeypatch, tmp_path):
    # 권한 파일은 생성하지 않는다. packet과 CSV 입력은 메모리 IO double이다.
    import hashlib
    packet = argv_contract(runner)
    packet.update(scope=runner.SCOPE, final_packet=runner.FINAL_PACKET,self=runner.SELF,
        decision_path=runner.FINAL_DECISION,execution_allowed=False,source_root=str(runner.ROOT / "src"),
        caps=dict(runner.CAPS),phase_authority=runner.PHASE_AUTHORITY,cases=runner._case_ids(),
        input={"path":runner.INPUT,"sha256":runner.INPUT_SHA256,"records":2},
        replay={"num":1,"den":1,"T0_offset_us":-1200000000,"t0":"first_original_us"},
        ports=[19096,19097],bootstrap_servers="127.0.0.1:19096",pg=pg_contract(),
        resource_guard="/double/resource_guard.py", pins={},
        cluster_ids={str(i):chr(64+i)*22 for i in [1,2,3]})
    import copy
    packet["runtime"] = copy.deepcopy(runner.VALIDATED_RUNTIME)
    for argv in [packet["parent_argv"],packet["systemd_launcher"],*packet["worker_argv"].values()]:
        argv[:] = [packet["runtime"]["python"] if value=="/double/python" else value for value in argv]
    packet["outputs"] = {key:str(tmp_path / key) for key in ["claim","result","runtime_log","stdout","preflight_log"]}
    packet["owner_tokens"] = worker_packet(runner)["owner_tokens"]
    packet["journal_paths"] = {str(case["fault_point"]):case["work"]+"/producer.jsonl" for case in packet["cases"]}
    packet["phase_outputs"] = {f'{case["fault_point"]}:{phase}':runner.phase_paths(case,phase)
        for case in packet["cases"] for phase in runner.PHASE_AUTHORITY[str(case["fault_point"]) ]}
    packet["stdout"] = packet["outputs"]["stdout"]
    import shlex
    packet["command"] = "set -C; " + shlex.join(packet["systemd_launcher"]) + " > " + shlex.quote(packet["stdout"]) + " 2>&1"
    packet["commands"] = runner.expected_commands(packet)
    packet["broker_configs"] = {str(case["fault_point"]):{"path":case["work"]+"/broker.properties",
        "bytes":runner.broker_config(case),"sha256":hashlib.sha256(runner.broker_config(case).encode()).hexdigest()}
        for case in packet["cases"]}
    calls = []
    monkeypatch.setattr(runner,"read_json",lambda path: packet)
    monkeypatch.setattr(runner,"sha256",lambda path: runner.INPUT_SHA256)
    def read_text(path, *args, **kwargs):
        assert str(path) == runner.INPUT
        return ("a,b,c,d,e,f,g,h,i\n" * 3)
    monkeypatch.setattr(Path,"read_text",read_text)
    monkeypatch.setattr(runner,"check_pins",lambda packet: calls.append("pins"))
    return packet, calls


def test_prepare_check_is_readonly_with_all_boundaries(runner, memory_preparation, monkeypatch):
    packet, calls = memory_preparation
    def forbidden(*args, **kwargs):
        raise AssertionError("prepare 중 파일 생성 금지")
    monkeypatch.setattr(Path,"open",forbidden)
    assert runner.prepare_check(runner.FINAL_PACKET) is packet
    assert calls == ["pins"]
    assert packet["execution_allowed"] is False


@pytest.mark.parametrize("field", ["self","source_root","caps","input","phase_authority","cases"])
def test_prepare_rejects_scope_and_cap_mutations(runner, memory_preparation, field):
    packet, calls = memory_preparation
    packet[field] = {} if isinstance(packet[field],dict) else "wrong"
    with pytest.raises(runner.Hold):
        runner.prepare_check(runner.FINAL_PACKET)


class ParentDouble(PhaseDouble):
    def __init__(self, runner, *, fail=None):
        super().__init__()
        self.runner, self.fail = runner, fail
    def preflight(self, packet):
        self.events.append(("preflight",0))
        return True
    def execute_phase(self, case, phase):
        index = case["fault_point"]
        self.events.append(("execute",index,phase))
        if self.fail == "unplanned" and index == 1:
            raise RuntimeError("unplanned double failure")
        return {"planned_fault":phase=="expected_fault","fault_point":index,"batch_id":3,
            "commit_known":self.fail!="unknown", "next_offset":1 if phase=="broker_restart" else 2,
            "checkpoint_committed":True,"query_alive":True,"same_checkpoint":True,
            "same_query_id":True,"different_run_id":True,"raw_version_reused":True,
            "ledger_skipped":True,"counts_delta":0,"metrics_delta":0,"history_unchanged":True}
    def teardown(self, case, phase):
        self.events.append(("teardown",case["fault_point"],phase))
        return {"query_stopped":True,"worker_reaped":True,
            "gateway_reaped":self.fail!="unreaped","gateway_exit":0}
    def verify_phase(self, case, phase, result):
        self.events.append(("verify",case["fault_point"],phase))
        return True
    def restart_broker(self, case, result):
        value = super().restart_broker(case,result)
        value["restart_count"] = 2 if self.fail=="twice" else 1
        return value
    def finish_case(self, case, result):
        self.events.append(("finish",case["fault_point"]))
        return {key:self.fail!="missing_acceptance" for key in self.runner.ACCEPTANCE_FLAGS}


def run_parent_double(runner, boundary):
    return runner.run_parent({"scope":runner.SCOPE,"phase_authority":runner.PHASE_AUTHORITY,
        "cases":runner._case_ids()},runner.FINAL_PACKET,runner.FINAL_DECISION,boundary=boundary)


def test_three_cases_run_once_in_order_and_doubles_never_pass_native(runner):
    boundary = ParentDouble(runner)
    result = run_parent_double(runner,boundary)
    assert result["status"] == "partial"
    assert result["native_executed"] is False and result["native_acceptance"] is False
    executed = [event[1:] for event in boundary.events if event[0]=="execute"]
    assert executed == [(1,"expected_fault"),(1,"planned_resume"),
        (2,"expected_fault"),(2,"planned_resume"),(3,"broker_restart"),(3,"after_restart")]
    for index in [1,2]:
        assert boundary.events.index(("teardown",index,"expected_fault")) < boundary.events.index(("execute",index,"planned_resume"))
    assert [event for event in boundary.events if event[0]=="restart"] == [("restart",3)]
    assert boundary.events.index(("execute",3,"broker_restart")) < boundary.events.index(("restart",3)) < boundary.events.index(("execute",3,"after_restart"))


@pytest.mark.parametrize("failure", ["unknown","unplanned","unreaped","missing_acceptance"])
def test_parent_hold_stops_later_phases_and_cases(runner, failure):
    boundary = ParentDouble(runner,fail=failure)
    result = run_parent_double(runner,boundary)
    assert result["status"] == "HOLD"
    assert result["native_executed"] is False
    assert not any(event[0]=="restart" for event in boundary.events)
    assert not any(event[0]=="execute" and event[1]>1 for event in boundary.events)
    if failure != "missing_acceptance":
        assert ("execute",1,"planned_resume") not in boundary.events


def test_second_broker_restart_is_rejected(runner):
    boundary = ParentDouble(runner,fail="twice")
    result = run_parent_double(runner,boundary)
    assert result["status"] == "HOLD"
    assert ("execute",3,"after_restart") not in boundary.events
    assert [event for event in boundary.events if event[0]=="restart"] == [("restart",3)]


@pytest.mark.parametrize("changed", ["parent","decision_sha256","phase_case","runtime_fd","inode","argv"])
def test_worker_claim_parent_phase_hash_and_fd_binding(wiring_entry_context,changed):
    import json
    runner,packet,io,claim,files,env = wiring_entry_context
    argv = list(packet["worker_argv"]["1:expected_fault"])
    result = runner.worker_entry(runner.FINAL_PACKET,runner.FINAL_DECISION,argv,provider=io)
    assert result["planned_fault"] is True
    runner.os.environ.update(env)
    if changed == "parent":claim["parent"] = dict(claim["parent"],startticks=124)
    elif changed == "inode":claim["runtime_identity"]["ino"] += 1
    elif changed == "argv":argv += ["--extra"]
    elif changed == "runtime_fd":claim[changed] += 1
    else:claim[changed] = "wrong"
    stream = files[runner.phase_paths(packet["cases"][0],"expected_fault")["claim"]]
    stream.seek(0);stream.truncate();json.dump(claim,stream)
    with pytest.raises(runner.Hold):
        runner.worker_entry(runner.FINAL_PACKET,runner.FINAL_DECISION,argv,provider=io)
    assert io.starts == 1


def test_query_stop_precedes_gateway_teardown(runner):
    from types import SimpleNamespace
    events = []
    query = SimpleNamespace(id="query",runId="run",isActive=True)
    def stop_query():
        events.append("query.stop")
        query.isActive = False
    query.stop = stop_query
    spark = SimpleNamespace(stop=lambda:events.append("spark.stop"))
    gateway = SimpleNamespace(shutdown=lambda:events.append("gateway.shutdown"))
    assert runner.teardown_native(spark,gateway,ProcessDouble(events),timeout=20,
        record=lambda event:None,query=query) is True
    assert events == ["query.stop","spark.stop","gateway.shutdown","stdin.close",("wait",20)]


def test_unknown_query_stop_preserves_gateway(runner):
    from types import SimpleNamespace
    events, records = [], []
    query = SimpleNamespace(id="query",runId="run",isActive=True,stop=lambda:events.append("query.stop"))
    spark = SimpleNamespace(stop=lambda:events.append("spark.stop"))
    gateway = SimpleNamespace(shutdown=lambda:events.append("gateway.shutdown"))
    assert runner.teardown_native(spark,gateway,ProcessDouble(events),timeout=20,
        record=records.append,query=query) is False
    assert events == ["query.stop"]
    assert records[-1]["status"] == "HOLD"


def test_raw_readback_uses_only_manifest_parquet_inside_public_reading(runner):
    from contextlib import contextmanager
    from types import SimpleNamespace
    active, calls = [], []
    @contextmanager
    def reading(reader_id, dataset, partition, *, verify):
        calls.append((reader_id,dataset,partition,verify))
        active.append(True)
        try:
            yield SimpleNamespace(version="v1"), [Path("/manifest/data.parquet"),Path("/manifest/identity.json")]
        finally:
            active.pop()
    class Read:
        def parquet(self,*files):
            assert active
            assert files == ("/manifest/data.parquet",)
            return self
        def limit(self,count):
            assert count == 3
            return self
        def collect(self):
            assert active
            return [SimpleNamespace(asDict=lambda **kwargs:{"offset":0,"key":b"k","value":b"v"})]
    spark = SimpleNamespace(read=Read())
    result = runner.verify_raw_readback(spark,SimpleNamespace(reading=reading),
        reader_id="reader",physical_partition="owned",max_records=2)
    assert result["version"] == "v1"
    assert calls == [("reader","bronze_stream","owned",True)]
    assert not active



def test_wiring_native_preflight_has_a_valid_admission_path(native_wiring_admission):
    runner,packet,provider,events,files = native_wiring_admission
    boundary = runner.NativeBoundary(provider=provider)
    assert boundary.preflight(packet) is True
    assert provider.admission["budget"]["observed"]["pg_connections"] == 4
    assert [event for event in events if event[0]=="port.bind"] == [
        ("port.bind",("127.0.0.1",19096)),("port.bind",("127.0.0.1",19097))]
    assert packet["outputs"]["claim"] in files
    assert packet["outputs"]["runtime_log"] in files
    assert any(event[0]=="pg.catalog" for event in events)


def test_wiring_native_worker_reaches_public_production_apis(runner):
    # 실제 NativeBoundary의 worker 실행/회수는 별도 선택 시험에서 검증한다.
    io = WorkerWiringIO(runner)
    result = runner.real_worker(worker_packet(runner),runner._case_ids()[0],"expected_fault",provider=io)
    assert result["planned_fault"] is True and result["commit_known"] is True
    assert any(event[0]=="start_kafka_query" for event in io.events)


def test_wiring_pg_factory_is_lazy_and_has_no_secret_capture(runner,monkeypatch):
    # 실제 값이 아닌 테스트 전용 문자열이다. 구성/직렬화 때 settings를 열면
    # runner fixture의 secret-open guard가 실패시킨다.
    factory = runner.PGFactory("/never-read/settings.env",pg_contract(),{"scope":runner.SCOPE})
    import hashlib
    sdk_path = Path("/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage4-spark-runtime/deps-001/cache/archive-v0/vRbVGNK2U2wv5gFj/pyspark/cloudpickle/cloudpickle.py")
    # 기존 설치의 순수 직렬화 SDK만 읽는다. pyspark import/JVM/새 설치는 없다.
    source = sdk_path.read_bytes()
    assert hashlib.sha256(source).hexdigest()=="29c2c0fee031a762ae3096fdbda4d5bdeec52c5510bbb998903ddd0ac7317917"
    spec = importlib.util.spec_from_file_location("s5_rrun_cloudpickle_sdk",sdk_path)
    sdk = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = sdk
    spec.loader.exec_module(sdk)
    sdk.register_pickle_by_value(runner)
    import builtins
    previous_import = builtins.__import__
    def source_only(name,*args,**kwargs):
        assert name.split(".")[0] not in {"tests","test_stream_recovery_runner"}
        return previous_import(name,*args,**kwargs)
    monkeypatch.setattr(builtins,"__import__",source_only)
    before = sdk.dumps(factory)
    restored = sdk.loads(before)
    assert vars(restored) == vars(factory) and callable(restored)
    assert b"settings.env" in before
    assert b"test-only-password" not in before
    assert not any("password" in key.lower() or "dsn" in key.lower() for key in vars(factory))


class WiringFrame:
    def __init__(self, offsets):
        self.offsets = offsets
    def take(self,n):
        return self.offsets[:n]
    def limit(self,n):
        return WiringFrame(self.offsets[:n])
    def count(self):
        return len(self.offsets)
    def orderBy(self,name):
        assert name == "offset"
        return self
    def collect(self):
        from types import SimpleNamespace
        return [SimpleNamespace(asDict=lambda recursive=True, off=off:
            {"offset":off,"topic":"topic","partition":0,"raw_value_b64":"dg=="}) for off in self.offsets]


class WorkerWiringIO:
    """실제 worker 로직의 외부 API/SDK만 기록하는 두 행 fixture double."""
    def __init__(self,runner, *, unplanned=False):
        import copy
        self.copy, self.runner = copy.deepcopy, runner
        self.events, self.documents, self.journals, self.raw = [], {}, {}, {}
        self.phase, self.case, self.callback, self.query = None,None,None,None
        self.offset, self.unplanned, self.starts = 0,unplanned,0
        self.tables = {name:[] for name in runner.TABLES}
        self.tables["progress"] = [{"next_offset":0,"commit_seq":0,"status":"running","start_intent_us":1}]
    def api(self,name):
        functions = {"create_stream_store":self.create_store,"StreamStore":self.restore_store,
            "create_checkpoint_files":self.create_checkpoint,"start_kafka_query":self.start_query,
            "capture_replay_end":self.capture,"run_interval_producer":self.produce,
            "read_producer_manifest":lambda path:self.copy(self.journals[path]),
            "input_fingerprint":lambda rows:"a"*64,
            "evaluate_checkpoint_start":self.evaluate_checkpoint,
            "make_raw_preserving_foreach_batch":self.raw_callback,
            "publish_raw_kafka_batch":self.publish,"normalize_kafka_batch":lambda df,**kwargs:df,
            "stage_stream_records":self.stage,"finalize_stream":self.finalize,
            "commit_stream_batch":self.commit_refused,"audit_stream_snapshot":self.audit,
            "raw_partition_name":lambda gen,batch,partition:str(batch)}
        def call(*args,**kwargs):
            self.events.append((name,self.phase))
            return functions[name](*args,**kwargs)
        return call
    def make_factory(self,packet,authority):
        return self.runner.PGFactory(packet["pg"]["settings_env_file"],packet["pg"],authority)
    def verify_factory(self,factory):
        # source-only 직렬화 경계의 순수 SDK double. factory를 호출하지 않는다.
        import pickle
        restored = pickle.loads(pickle.dumps(factory))
        assert vars(restored) == vars(factory)
        self.events.append(("factory.roundtrip",self.phase))
        return True
    def check_factory_authority(self,authority):
        self.events.append(("factory.authority",self.phase))
        assert authority["scope"] == self.runner.SCOPE
    def read_settings(self,path):
        self.events.append(("settings.double",self.phase))
        return {"POSTGRES_PASSWORD":"test-only-password"}
    def connect(self,values):
        from types import SimpleNamespace
        assert values == {"POSTGRES_PASSWORD":"test-only-password"}
        outer = self
        class Connection:
            def execute(self,*args):
                outer.events.append(("owned.set_config",outer.phase))
            def close(self):
                outer.events.append(("connection.close",outer.phase))
            def __enter__(self):
                return self
            def __exit__(self,*args):
                self.close()
        return Connection()
    def create_store(self,conn,**kw):
        from types import SimpleNamespace
        self.store = SimpleNamespace(schema=kw["schema"],schema_oid=42,owner="fixture",marker="owned",
            relation_oids={name:i+100 for i,name in enumerate(self.runner.TABLES)},
            query_name=kw["query_name"],run_generation=kw["run_generation"],topic=kw["topic"],partition=0,
            window_us=60000000,horizon_us=600000000,future_tolerance_us=300000000)
        self.tables["progress"][0].update(run_generation=kw["run_generation"],query_name=kw["query_name"],
            topic=kw["topic"],start_offset=0,checkpoint_generation=kw["run_generation"])
        return self.store
    def restore_store(self,**kw):
        from types import SimpleNamespace
        self.store = SimpleNamespace(**kw)
        return self.store
    def create_checkpoint(self,path,*,identity):
        assert identity["serving_schema_oid"] == 42
    def pg_identity(self,conn,store):
        self.events.append(("pg_identity",self.phase))
        assert store.schema_oid == 42
    def start_spark(self,packet,case,phase,record):
        from types import SimpleNamespace
        self.phase,self.case = phase,case
        self.events.append(("spark.start",phase)); self.starts += 1
        spark = SimpleNamespace(stop=lambda:self.events.append(("spark.stop",phase)))
        gateway = SimpleNamespace(jvm=object(),shutdown=lambda:self.events.append(("gateway.shutdown",phase)))
        return spark,gateway,ProcessDouble(self.events)
    def gateway_identity(self,proc):
        return {"pid":proc.pid,"startticks":10,"ppid":20,"cgroup":"/owned"}
    def backend(self,case):
        return object()
    def fixture(self,packet):
        return [{"event_id":"a"*64,"original_us":1000000},
                {"event_id":"b"*64,"original_us":1201000000}], [1000000,1201000001]
    def clock_us(self):
        return 1800000000000000
    def monotonic(self):
        return 1
    def sleep(self,seconds):
        raise AssertionError("fixture 상태가 진행하지 않음")
    def capture(self,jvm,**kw):
        self.events.append(("admin",kw["captured_by"],self.offset))
        return {"end_offset_exclusive":self.offset,"captured_by":kw["captured_by"],"captured_at_us":self.clock_us()}
    def produce(self,jvm,**kw):
        start,count = kw["header"]["start_offset"],len(kw["rows"])
        self.events.append(("send",start,count))
        assert kw["header"]["num"] == kw["header"]["den"] == 1
        assert kw["header"]["T0_us"] == self.clock_us()-1200000000
        assert kw["header"]["source_range"]["source_file_id"] == self.runner.INPUT_SHA256
        if self.case["fault_point"]==3 and count==2:
            disk={"header":kw["header"],"attempts":0,"acks":0,"errors":0,"unacked":0,
                "ack_offsets":[],"end":None,"capture_complete":False}
            self.journals[kw["manifest_path"]]=disk
            for index,dto in enumerate(kw["rows"]):
                target=kw["header"]["T0_us"]+dto["original_us"]-kw["header"]["t0_us"]
                kw["wait_until_us"](target)
                self.events.append(("sdk.send",index))
                self.offset=start+index+1
                if self.query is not None and self.query.isActive:self.dispatch([start+index],index)
                disk["attempts"]=disk["acks"]=index+1
                disk["ack_offsets"].append(start+index)
                self.events.append(("journal.ack",index))
            disk["end"]={"end_offset_exclusive":self.offset}
            disk["capture_complete"]=True
        else:
            self.offset = start+count
            if self.query is not None and self.query.isActive:
                self.dispatch(list(range(start,start+count)),start if self.case["fault_point"]==3 else 1)
            disk={"end":{"end_offset_exclusive":self.offset}}
            self.journals[kw["manifest_path"]]=disk
        return {"manifest":self.copy(disk),"sender":{"attempt_count":count,"ack_count":count,"last_ack_offset":start+count-1}}
    def evaluate_checkpoint(self,**kwargs):
        from ingest.stream_checkpoint import evaluate_checkpoint_start
        self.events.append(("checkpoint.guard",self.phase))
        return evaluate_checkpoint_start(**kwargs)
    def query_callback(self,factory):
        from contextlib import contextmanager
        @contextmanager
        def scope():
            self.callback_factory = factory
            yield
        return scope()
    def start_query(self,spark,conn,store,**kw):
        from types import SimpleNamespace
        phase = self.phase
        query = SimpleNamespace(id="query-fixed",runId="run-"+str(self.starts),isActive=True)
        query.error = None
        query.stop = lambda:setattr(query,"isActive",False)
        query.exception = lambda:query.error
        self.query = query
        self.callback = self.callback_factory(backend=kw["backend"],lock_factory=kw["lock_factory"],
            connection_factory=kw["connection_factory"],store=store,stage_batch_size=1)
        if self.unplanned:
            query.error = "UNPLANNED query failure"; query.isActive = False
            return query
        if self.case["fault_point"] != 3 and phase=="expected_fault":
            self.dispatch([],0)
        if self.offset:
            self.dispatch([0] if self.case["fault_point"]==3 else [0,1],
                0 if self.case["fault_point"]==3 else 1)
        return query
    def dispatch(self,offsets,batch):
        try:
            self.callback(WiringFrame(offsets),batch)
        except self.runner.PlannedFault as exc:
            self.query.error = str(exc);self.query.isActive = False
    def publish(self,backend,df,**kw):
        batch = str(kw["batch_id"])
        self.raw[batch] = [{"offset":off,"key_bytes":b"k","value_bytes":b"v"} for off in df.offsets]
        return {"version":"v"+batch}
    def raw_callback(self,**kw):
        def callback(df,batch):
            receipt = self.publish(kw["backend"],df,batch_id=batch)
            existing = [row for row in self.tables["batch_ledger"] if row["batch_id"]==batch]
            if existing:
                return {"raw":receipt,"sink":{"status":"skipped"}}
            progress = self.tables["progress"][0]; progress["commit_seq"] += 1
            progress["next_offset"] = max(df.offsets)+1 if df.offsets else progress["next_offset"]
            self.tables["received_records"].extend({"offset":off} for off in df.offsets)
            self.tables["batch_ledger"].append({"batch_id":batch,"empty":not df.offsets,
                "hi":max(df.offsets) if df.offsets else None,"commit_seq":progress["commit_seq"]})
            return {"raw":receipt,"sink":{"status":"committed"}}
        return callback
    def stage(self,conn,store,*,batch_id,records):
        row = {"batch_id":batch_id,**records[0]}
        if row not in self.tables["stage_batch"]:
            self.tables["stage_batch"].append(row)
        return {"status":"staged","count":1}
    def snapshot(self,conn,store):
        return self.copy(self.tables)
    def physical_checkpoint(self,case):
        commits = {str(row["batch_id"]):"commit" for row in self.tables["batch_ledger"]}
        offsets = dict(commits)
        if self.phase == "expected_fault":
            offsets["1"] = "offset"
            commits.pop("1",None)
        identity={"run_generation":case["generation"],"query_name":case["query_name"],
            "topic":case["topic"],"start_offset":0,"serving_schema_oid":42,"checkpoint_generation":case["generation"]}
        public={"manifest_identity":dict(identity),"checkpoint_identity":dict(identity),
            "spark_metadata_present":True,"checkpoint_last_batch":max(map(int,commits)) if commits else None,
            "checkpoint_offsets_batch0_present":"0" in offsets}
        return {"public":public,"query_id":"query-fixed","logs":{"offsets":offsets,"commits":commits}}
    def write_json(self,path,value):
        self.documents[path] = self.copy(value)
    def read_json(self,path):
        return self.copy(self.documents[path])
    def write_error(self,path,value):
        self.events.append(("error.preserved",self.phase))
        self.documents[path] = value
    def finalize(self,conn,store,**kw):
        progress = self.tables["progress"][0]
        if progress["status"] == "finalized":
            return {"status":"already"}
        progress["status"] = "finalized"
        return {"status":"finalized"}
    def commit_refused(self,*args,**kwargs):
        assert self.tables["progress"][0]["status"] == "finalized"
        raise ValueError("finalized generation rejects a new batch")
    def raw_readback(self,spark,backend,*,physical_partition,**kw):
        return {"version":"v"+physical_partition,"rows":self.copy(self.raw[physical_partition])}
    def raw_versions_match(self,receipts,versions):
        return all(versions[key]==value["version"] for key,value in receipts.items())
    def audit(self,**kw):
        assert kw["post_finalize_refused"] is True
        assert kw["end_offset_exclusive"] == 2
        assert len(kw["raw_records"]) == len(kw["received_records"]) == 2
        return {"status":"PASS_REFERENCE_SNAPSHOT_ONLY"}


def worker_packet(runner):
    return {"_authority":{"scope":runner.SCOPE},"pg":pg_contract(),
        "owner_tokens":{str(i):"00000000-0000-4000-8000-00000000000"+str(i) for i in [1,2,3]}}


@pytest.mark.parametrize("fault_point",[1,2])
def test_wiring_real_worker_planned_fault_reap_then_resume(runner,fault_point):
    io = WorkerWiringIO(runner)
    case = runner._case_ids()[fault_point-1]
    packet = worker_packet(runner)
    first = runner.real_worker(packet,case,"expected_fault",provider=io)
    assert first["batch_id"] == 1
    assert first["planned_fault"] is True and first["gateway_reaped"] is True
    assert ("wait",20) in io.events
    resumed = runner.real_worker(packet,case,"planned_resume",provider=io)
    assert resumed["post_finalize_refused"] is True
    assert resumed["same_query_id"] is True and resumed["different_run_id"] is True
    names = [event[0] for event in io.events]
    assert names.count("create_stream_store") == names.count("create_checkpoint_files") == 1
    assert names.count("start_kafka_query") == 2
    assert names.count("run_interval_producer") == 1
    assert names.index("start_kafka_query") < names.index("run_interval_producer")
    assert names.index("create_stream_store") < names.index("create_checkpoint_files") < names.index("start_kafka_query")
    first_wait = io.events.index(("wait",20))
    second_spark = io.events.index(("spark.start","planned_resume"))
    assert first_wait < second_spark
    assert names.index("commit_stream_batch") < names.index("audit_stream_snapshot")
    if fault_point == 1:
        assert names.count("stage_stream_records") == 2
        marker = io.documents[case["work"]+"/fault-marker.json"]
        assert marker["executor_retry_observed"] is False
    else:
        assert resumed["ledger_skipped"] is True and resumed["counts_delta"] == 0


def test_wiring_real_worker_livequery_broker_handoff_before_second_send(runner):
    io = WorkerWiringIO(runner)
    case = runner._case_ids()[2]
    def handoff(marker):
        assert marker["next_offset"] == 1 and marker["query_alive"] is True
        assert marker["physical"]["logs"]["commits"] == {"0":"commit"}
        io.events.append(("parent.broker_handoff",marker["query_id"]))
    result = runner.real_worker(worker_packet(runner),case,"broker_restart",provider=io,handoff=handoff)
    assert result["next_offset"] == 2 and io.starts == 1
    assert io.events.count(("send",0,2))==1
    assert io.events.index(("journal.ack",0)) < io.events.index(("parent.broker_handoff","query-fixed")) < io.events.index(("sdk.send",1))
    assert result["query_id"] == "query-fixed"


def test_wiring_real_worker_unplanned_error_reaps_without_new_start(runner):
    io = WorkerWiringIO(runner,unplanned=True)
    with pytest.raises(runner.Hold):
        runner.real_worker(worker_packet(runner),runner._case_ids()[0],"expected_fault",provider=io)
    assert io.starts == 1 and ("wait",20) in io.events
    assert not any(event[0]=="send" for event in io.events)
    assert not any(event == ("spark.start","planned_resume") for event in io.events)


@pytest.fixture
def native_wiring_admission(runner,memory_preparation,monkeypatch):
    import copy,hashlib,io,json,stat
    from types import SimpleNamespace
    packet,_ = memory_preparation
    packet["execution_allowed"] = True
    monkeypatch.setattr(runner.sys,"orig_argv",list(packet["parent_argv"]))
    packet["outputs"]["preflight_log"] = packet["outputs"]["runtime_log"]+"-preflight"
    packet["owner_tokens"] = worker_packet(runner)["owner_tokens"]
    packet["pg"].update(inspect_argv=["/double/docker","inspect","--type","container","--format",runner.PG_INSPECT_FORMAT,"elp-stage0-postgres-1"],
        baseline={"container_id":"fixed-container","restart_count":0,"started_at":"fixed-start"})
    guard_source = b'def calculate_execution_budget(**kwargs):\n    return {"cap_bytes":5368709120,"observed":kwargs}\n'
    packet["pins"].update({packet["resource_guard"]:hashlib.sha256(guard_source).hexdigest(),"/double/docker":"d"*64})
    decision = {key:copy.deepcopy(packet[key]) for key in ["systemd_launcher","command","worker_argv","phase_authority","outputs","caps"]}
    decision.update(allow=True,scope=runner.SCOPE,decision_path=runner.FINAL_DECISION,packet_sha256="1"*64)
    events,files,fd_map = [],{},{}
    next_fd = [100000]
    def allocate(mode=stat.S_IFREG):
        next_fd[0] += 1;fd_map[next_fd[0]] = (next_fd[0],mode)
        return next_fd[0]
    class TextFile(io.StringIO):
        def __init__(self,path):
            super().__init__(); self.path,self.fd = path,allocate()
        def fileno(self): return self.fd
        def close(self): self.flush()
    class BinaryFile(io.BytesIO):
        def __init__(self,path):
            super().__init__(); self.path,self.fd = path,allocate()
        def fileno(self): return self.fd
        def close(self): self.flush()
    stdout = TextFile(packet["stdout"]);files[packet["stdout"]] = stdout
    original_open,original_stat = Path.open,Path.stat
    def owned_path(name):
        return name in packet["outputs"].values() or any(name.startswith(c["work"]+"/") or name==c["work"] for c in packet["cases"])
    def open_double(path,mode="r",*args,**kwargs):
        name = str(path)
        if owned_path(name):
            if "x" in mode and name in files: raise FileExistsError(name)
            events.append(("file.open",name,mode))
            result = BinaryFile(name) if "b" in mode else TextFile(name)
            files[name] = result
            return result
        return original_open(path,mode,*args,**kwargs)
    def stat_double(path,*args,**kwargs):
        name = str(path)
        if owned_path(name):
            if name not in files: raise FileNotFoundError(2,"double absent",name)
            return SimpleNamespace(st_dev=1,st_ino=files[name].fd,st_mode=stat.S_IFREG,
                st_nlink=1,st_uid=runner.os.getuid())
        return original_stat(path,*args,**kwargs)
    monkeypatch.setattr(Path,"open",open_double)
    monkeypatch.setattr(Path,"stat",stat_double)
    def text_double(path,*args,**kwargs):
        name = str(path)
        if name==runner.INPUT:return "a,b,c,d,e,f,g,h,i\n"*3
        if name=="/proc/meminfo":return "MemTotal: 16000000 kB\nMemAvailable: 12000000 kB\n"
        values = {"memory.max":"5368709120","memory.swap.max":"0","memory.oom.group":"1"}
        if name.startswith("/sys/fs/cgroup/"):return values[Path(name).name]
        if name in files:
            value = files[name].getvalue()
            return value.decode() if isinstance(value,bytes) else value
        raise AssertionError("허용되지 않은 실제 파일 읽기: "+name)
    monkeypatch.setattr(Path,"read_text",text_double)
    def bytes_double(path):
        if str(path) in files:
            value = files[str(path)].getvalue()
            return value if isinstance(value,bytes) else value.encode()
        assert str(path)==packet["resource_guard"]
        return guard_source
    monkeypatch.setattr(Path,"read_bytes",bytes_double)
    monkeypatch.setattr(Path,"iterdir",lambda path:iter(()) if str(path)=="/proc" else (_ for _ in () ))
    monkeypatch.setattr(runner,"self_cgroup",lambda *args:packet["cgroup"]["path"])
    monkeypatch.setattr(runner.os,"getpid",lambda:1000)
    def identity(pid):
        return {"pid":pid,"ppid":1000,"startticks":pid*10,"cgroup":packet["cgroup"]["path"],
            "argv":[arg.encode() for arg in packet["parent_argv"]] if pid==1000 else [b"docker"]}
    monkeypatch.setattr(runner,"process_identity",identity)
    def fstat(fd):
        inode,mode = (stdout.fd,stat.S_IFREG) if fd in [1,2] else fd_map[fd]
        return SimpleNamespace(st_dev=1,st_ino=inode,st_mode=mode)
    original_fstat = runner.os.fstat
    monkeypatch.setattr(runner.os,"fstat",lambda fd:fstat(fd) if fd in fd_map or fd in [1,2] else original_fstat(fd))
    original_fsync, original_write = runner.os.fsync,runner.os.write
    monkeypatch.setattr(runner.os,"fsync",lambda fd:events.append(("fsync",fd)) if fd in fd_map else original_fsync(fd))
    monkeypatch.setattr(runner.os,"write",lambda fd,data:len(data) if fd in fd_map else original_write(fd,data))
    def read_json(path):
        if str(path)==runner.FINAL_PACKET:return packet
        if str(path)==runner.FINAL_DECISION:return decision
        return json.loads(files[str(path)].getvalue())
    monkeypatch.setattr(runner,"read_json",read_json)
    def sha(path):
        name = str(path)
        if name==runner.INPUT:return runner.INPUT_SHA256
        if name==runner.FINAL_PACKET:return "1"*64
        if name==runner.FINAL_DECISION:return "2"*64
        if name in files:return hashlib.sha256(files[name].getvalue().encode()).hexdigest()
        return packet["pins"][name]
    monkeypatch.setattr(runner,"sha256",sha)
    observed = {"Id":"fixed-container","RestartCount":0,"State":{"StartedAt":"fixed-start","Running":True,"OOMKilled":False}}
    inspect_proc = ProcessDouble(events);inspect_proc.stdout=io.BytesIO(json.dumps(observed).encode())
    monkeypatch.setattr(runner.subprocess,"Popen",lambda argv,**kwargs:inspect_proc)
    class Socket:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def bind(self,address):events.append(("port.bind",address))
    monkeypatch.setattr(runner.socket,"socket",Socket)
    provider = runner.NativeProvider()
    provider._wiring_allocate = allocate
    provider._wiring_identity = identity
    monkeypatch.setattr(provider,"read_settings",lambda path:{"POSTGRES_PASSWORD":"test-only-password"})
    class Connection:
        def execute(self,statement,*args):
            events.append(("pg.catalog" if "pg_namespace" in statement else "pg.session",))
            return self
        def fetchall(self):return []
        def close(self):events.append(("pg.close",))
        def __enter__(self):return self
        def __exit__(self,*args):self.close()
    monkeypatch.setattr(provider,"connect",lambda values:Connection())
    # 실행/claim을 대체하지 않는다. 파일·process·socket·settings/PG만 double이다.
    yield runner,packet,provider,events,files


@pytest.fixture
def native_wiring_launch(native_wiring_admission,monkeypatch):
    import json,stat
    runner,packet,provider,events,files = native_wiring_admission
    identities,worker_ios = {},{}
    identity_base = provider._wiring_identity
    monkeypatch.setattr(runner,"process_identity",lambda pid:identities.get(pid,identity_base(pid)))
    allocate = provider._wiring_allocate
    monkeypatch.setattr(runner.os,"pipe",lambda:(allocate(stat.S_IFIFO),allocate(stat.S_IFIFO)))
    original_close = runner.os.close
    monkeypatch.setattr(runner.os,"close",lambda fd:events.append(("fd.close",fd)) if fd>=100000 else original_close(fd))
    monkeypatch.setattr(Path,"mkdir",lambda path,*args,**kwargs:events.append(("mkdir",str(path))))
    monkeypatch.setattr(provider,"monotonic",lambda:1)
    clock = [1800000000000000]
    def tick():clock[0]+=1;return clock[0]
    monkeypatch.setattr(provider,"clock_us",tick)
    class ReadySocket:
        def __enter__(self):return self
        def __exit__(self,*args):pass
    monkeypatch.setattr(runner.socket,"create_connection",lambda *args,**kwargs:ReadySocket())
    monkeypatch.setattr(provider,"confirm_reaped",lambda identity:events.append(("gateway.confirm_reaped",identity["pid"])))
    monkeypatch.setattr(provider,"confirm_alive",lambda identity:events.append(("gateway.confirm_alive",identity["pid"])))
    def launch(argv,*,env,cwd,log,pass_fds=()):
        for case in packet["cases"]:
            index = case["fault_point"]
            for name,expected in packet["commands"][str(index)].items():
                if argv!=expected:continue
                proc = ProcessDouble(events);proc.pid=200000+len(identities)
                if name=="start":
                    events.append(("broker.start",index))
                    identities[proc.pid] = dict(identity_base(proc.pid),argv=[b"java",b"kafka.Kafka",(case["work"]+"/broker.properties").encode()])
                else:
                    events.append(("cli",index,name));identities[proc.pid]=identity_base(proc.pid)
                    if name=="format":
                        with Path(case["work"]+"/broker-data/meta.properties").open("xb") as meta:
                            meta.write(("cluster.id="+packet["cluster_ids"][str(index)]+"\nnode.id=1\n").encode())
                    elif name=="topic_describe":
                        log.write(b"PartitionCount: 1 LogAppendTime retention.ms=-1 retention.bytes=-1")
                return proc
        index,phase = int(argv[-3]),argv[-1]
        events.append(("worker.launch",index,phase))
        assert set(env).isdisjoint({"POSTGRES_PASSWORD","PGPASSWORD"})
        assert len(pass_fds)==3
        proc = ProcessDouble(events);proc.pid=300000+len(identities)
        identities[proc.pid] = dict(identity_base(proc.pid),argv=[arg.encode() for arg in argv])
        if index!=3:
            io = worker_ios.setdefault(index,WorkerWiringIO(runner));io.events=events
            result = runner.real_worker(worker_packet(runner),packet["cases"][index-1],phase,provider=io)
            with Path(runner.phase_paths(packet["cases"][index-1],phase)["result"]).open("x") as stream:
                json.dump(result,stream)
        return proc
    monkeypatch.setattr(provider,"launch",launch)
    boundary = runner.NativeBoundary(provider=provider)
    assert boundary.preflight(packet) is True
    yield runner,packet,provider,boundary,events,files


def test_wiring_native_parent_launches_real_worker_then_reaps_before_resume(native_wiring_launch):
    runner,packet,provider,boundary,events,files = native_wiring_launch
    case = packet["cases"][0]
    failed = runner.worker_phase(packet,case,"expected_fault",boundary=boundary)
    assert failed["worker_reaped"] is True and failed["batch_id"]==1
    resumed = runner.worker_phase(packet,case,"planned_resume",boundary=boundary)
    assert resumed["worker_reaped"] is True and resumed["post_finalize_refused"] is True
    first_wait = events.index(("wait",90))
    assert first_wait < events.index(("worker.launch",1,"planned_resume"))
    assert events.count(("cli",1,"format")) == events.count(("cli",1,"topic_create")) == 1
    assert events.count(("broker.start",1)) == 1
    assert [event for event in events if event[0]=="worker.launch"] == [
        ("worker.launch",1,"expected_fault"),("worker.launch",1,"planned_resume")]


def test_wiring_native_parent_case3_retains_data_and_restarts_once(native_wiring_launch,monkeypatch):
    import json
    runner,packet,provider,boundary,events,files = native_wiring_launch
    case = packet["cases"][2]
    marker = {"kind":"first_commit","next_offset":1,"query_alive":True,"query_id":"query-fixed",
        "checkpoint_guard":"resume","producer_ack":{"acks":1,"ack_offsets":[0],"end":None},
        "gateway":{"pid":500000,"ppid":1000,"startticks":10,"cgroup":packet["cgroup"]["path"]}}
    wire = bytearray((json.dumps(marker)+"\n").encode())
    monkeypatch.setattr(runner.select,"select",lambda reads,writes,errors,timeout:(reads,[],[]))
    monkeypatch.setattr(runner.os,"read",lambda fd,n:bytes([wire.pop(0)]))
    original_write = runner.os.write
    def write(fd,data):
        value = json.loads(data)
        if value.get("kind")=="broker_ready":events.append(("pipe.broker_ready",value))
        return original_write(fd,data)
    monkeypatch.setattr(runner.os,"write",write)
    first = boundary.execute_phase(case,"broker_restart")
    old,identity = boundary.brokers[3]
    restart = boundary.restart_broker(case,first)
    assert restart["restart_count"]==1 and old.returncode==0
    assert boundary.brokers[3][1] != identity
    assert events.count(("cli",3,"format")) == events.count(("cli",3,"topic_create")) == 1
    assert events.count(("broker.start",3))==2
    assert len(provider.storage_proofs)==1
    assert events.index(("wait",30)) < max(i for i,event in enumerate(events) if event==("broker.start",3))
    assert len([event for event in events if event[0]=="pipe.broker_ready"])==1
    with pytest.raises(runner.Hold):boundary.restart_broker(case,first)
    assert events.count(("broker.start",3))==2



@pytest.fixture
def wiring_entry_context(native_wiring_admission,monkeypatch):
    import stat
    runner,packet,provider,events,files = native_wiring_admission
    case,phase = packet["cases"][0],"expected_fault"
    parent = runner.public_identity(provider._wiring_identity(1000))
    authority = runner.factory_authority(packet,runner.FINAL_PACKET,runner.FINAL_DECISION)
    with Path(packet["outputs"]["runtime_log"]).open("x") as runtime:
        runtime_fd = runtime.fileno()
    read_fd,write_fd = provider._wiring_allocate(stat.S_IFIFO),provider._wiring_allocate(stat.S_IFIFO)
    root = dict(authority,parent=parent)
    claim = dict(root,phase_case="1:expected_fault",runtime_fd=runtime_fd,
        runtime_identity=runner.fd_identity(runtime_fd),pipe_read=read_fd,pipe_write=write_fd,
        pipe_read_identity=runner.fd_identity(read_fd),pipe_write_identity=runner.fd_identity(write_fd))
    runner.exclusive_json(packet["outputs"]["claim"],root)
    runner.exclusive_json(runner.phase_paths(case,phase)["claim"],claim)
    monkeypatch.setattr(runner.os,"getppid",lambda:1000)
    monkeypatch.setattr(runner.os,"environ",dict(runner.os.environ))
    monkeypatch.setenv("S5_RECOVERY_RUNTIME_FD",str(runtime_fd))
    monkeypatch.setenv("S5_RECOVERY_READ_FD",str(read_fd))
    monkeypatch.setenv("S5_RECOVERY_WRITE_FD",str(write_fd))
    monkeypatch.setattr(runner.sys,"path",list(runner.sys.path))
    monkeypatch.setattr(runner.sys,"pycache_prefix",runner.sys.pycache_prefix)
    monkeypatch.setattr(runner.os,"dup",lambda fd:runtime_fd)
    monkeypatch.setattr(runner.os,"fdopen",lambda fd,*args,**kwargs:runtime)
    io = WorkerWiringIO(runner)
    env = {"S5_RECOVERY_RUNTIME_FD":str(runtime_fd),"S5_RECOVERY_READ_FD":str(read_fd),"S5_RECOVERY_WRITE_FD":str(write_fd)}
    yield runner,packet,io,claim,files,env


def test_wiring_worker_entry_valid_claim_reaches_real_worker(wiring_entry_context):
    runner,packet,io,claim,files,env = wiring_entry_context
    case,phase = packet["cases"][0],"expected_fault"
    result = runner.worker_entry(runner.FINAL_PACKET,runner.FINAL_DECISION,
        packet["worker_argv"]["1:expected_fault"],provider=io)
    assert result["planned_fault"] is True and result["batch_id"] == 1
    assert result["gateway_reaped"] is True
    names = [event[0] for event in io.events]
    assert "create_stream_store" in names and "start_kafka_query" in names
    assert runner.phase_paths(case,phase)["result"] in io.documents



class SingleJournalWiringIO(WorkerWiringIO):
    def __init__(self,runner,tmp_path,monkeypatch,hold):
        super().__init__(runner)
        from ingest import stream_controller,stream_manifest,stream_checkpoint_io,stream_checkpoint
        from ingest.fault_identity import input_fingerprint
        from types import SimpleNamespace
        import json
        self.controller,self.manifest,self.ckpt = stream_controller,stream_manifest,stream_checkpoint_io
        self.real_guard,self.fingerprint = stream_checkpoint.evaluate_checkpoint_start,input_fingerprint
        self.directory,self.path = tmp_path / "generation",tmp_path / "fixture-only-producer.jsonl"
        self.dtos,self.bounds = runner.NativeProvider().fixture({})
        self.hold,self.controller_open,self.writer,self.producer = hold,False,None,None
        self.controller_calls,self.writer_ids,self.producer_ids,self.guard_decisions = 0,[],[],[]
        self.journal_open_path = None
        owner = self
        original_create = stream_controller.create_producer_manifest
        def create(*args,**kwargs):
            writer = original_create(*args,**kwargs)
            self.writer = writer;self.writer_ids.append(id(writer))
            self.events.append(("writer.create",id(writer)))
            return writer
        monkeypatch.setattr(stream_controller,"create_producer_manifest",create)
        real_fsync = runner.os.fsync
        def fsync(fd):
            result = real_fsync(fd)
            if self.writer is not None and not self.writer._stream.closed and fd==self.writer._stream.fileno():
                row = json.loads(self.path.read_text().splitlines()[-1])
                self.events.append(("journal.fsync",row["kind"],row.get("seq")))
            return result
        monkeypatch.setattr(runner.os,"fsync",fsync)
        def guard(**kwargs):
            self.events.append(("checkpoint.guard",kwargs["ledger_last_batch"],kwargs["checkpoint_last_batch"]))
            result = self.real_guard(**kwargs)
            self.guard_decisions.append(result)
            return result
        monkeypatch.setattr(stream_checkpoint,"evaluate_checkpoint_start",guard)
        self.guard = guard
        class Properties(dict):
            def setProperty(self,key,value):self[key]=value
        class Producer:
            def __init__(self,props):
                self.closed=False;owner.producer=self;owner.producer_ids.append(id(self))
                owner.events.append(("producer.create",id(self)))
            def send(self,record):
                topic,partition,key,value = record
                seq = owner.offset
                owner.events.append(("sdk.send",seq,id(self)))
                assert not self.closed
                def get(timeout,unit):
                    owner.offset=seq+1
                    owner.dispatch([seq],seq)
                    return SimpleNamespace(topic=lambda:topic,partition=lambda:partition,offset=lambda:seq)
                return SimpleNamespace(get=get)
            def close(self,timeout):
                assert not self.closed;self.closed=True
                owner.events.append(("producer.close",id(self)))
        self.jvm = SimpleNamespace(java=SimpleNamespace(util=SimpleNamespace(Properties=Properties,
            concurrent=SimpleNamespace(TimeUnit=SimpleNamespace(MILLISECONDS="milliseconds"))),
            time=SimpleNamespace(Duration=SimpleNamespace(ofMillis=lambda n:n))),
            org=SimpleNamespace(apache=SimpleNamespace(kafka=SimpleNamespace(clients=SimpleNamespace(
                producer=SimpleNamespace(KafkaProducer=Producer,ProducerRecord=lambda *args:args))))))
    def fixture(self,packet):return self.dtos,self.bounds
    def start_spark(self,*args):
        spark,gateway,proc = super().start_spark(*args)
        gateway.jvm=self.jvm
        return spark,gateway,proc
    def api(self,name):
        if name=="input_fingerprint":return self.fingerprint
        if name=="create_checkpoint_files":
            def create(path,**kwargs):
                return self.ckpt.create_checkpoint_files(str(self.directory),**kwargs)
            return create
        if name=="observe_checkpoint_files":return self.ckpt.observe_checkpoint_files
        if name=="evaluate_checkpoint_start":return self.guard
        if name=="run_interval_producer":
            def controller(jvm,**kwargs):
                self.controller_calls+=1
                assert self.controller_calls==1
                assert len(kwargs["rows"])==len(kwargs["selected_events"])==2
                assert kwargs["header"]["source_range"]["selected_count"]==2
                self.journal_open_path=kwargs["manifest_path"]
                self.controller_options=kwargs
                self.controller_open=True
                try:
                    return self.controller.run_interval_producer(jvm,**dict(kwargs,manifest_path=self.path))
                finally:self.controller_open=False
            return controller
        if name=="read_producer_manifest":
            def read(path):
                assert path==self.journal_open_path
                return self.manifest.read_producer_manifest(self.path)
            return read
        return super().api(name)
    def raw_callback(self,**kwargs):
        original = super().raw_callback(**kwargs)
        def callback(df,batch):
            import json
            result = original(df,batch)
            root=self.directory / "checkpoint"
            for name in ["offsets","commits"]:(root/name).mkdir(exist_ok=True)
            (root/"metadata").write_text(json.dumps({"id":"query-fixed"}))
            topic=kwargs["store"].topic
            (root/"offsets"/str(batch)).write_text('v1\n{"batchWatermarkMs":0,"batchTimestampMs":0,"conf":{}}\n'+json.dumps({topic:{"0":self.tables["progress"][0]["next_offset"]}}))
            (root/"commits"/str(batch)).write_text('v1\n{"nextBatchWatermarkMs":0}')
            self.tables["progress"][0]["start_intent_us"]=1
            return result
        return callback
    def physical_checkpoint(self,case):
        # 실제 public observe 및 파일 parser가 합성 bytes를 읽는다. Spark 출력 아님.
        if self.hold and self.offset==1:
            import json
            marker=self.directory/"checkpoint/_elp_generation.json"
            bad=json.loads(marker.read_text());bad["serving_schema_oid"]+=1
            marker.write_text(json.dumps(bad))
        return self.runner.NativeProvider.physical_checkpoint(self,dict(case,generation_dir=str(self.directory)))
    def capture(self,jvm,**kwargs):
        label=kwargs["captured_by"]
        if label=="S5-RRUN-producer-end":
            assert self.producer.closed
            self.events.append(("admin.capture",label))
            self.events.append(("admin.close",label))
        return super().capture(jvm,**kwargs)


@pytest.mark.parametrize("hold",[False,True],ids=["complete","hook_hold"])
def test_wiring_case3_real_manifest_controller_single_journal(runner,monkeypatch,tmp_path,hold):
    import json,hashlib
    from ingest.stream_checkpoint import CheckpointHoldError
    io=SingleJournalWiringIO(runner,tmp_path,monkeypatch,hold)
    records=[]
    case=dict(runner._case_ids()[2],generation_dir=str(io.directory))
    def handoff(marker):
        assert io.controller_open and not io.producer.closed and not io.writer._stream.closed
        assert io.offset==marker["next_offset"]==1 and marker["query_alive"] is True
        assert io.guard_decisions and io.guard_decisions[-1]=="resume"
        rows=[json.loads(line) for line in io.path.read_text().splitlines()]
        assert [row["kind"] for row in rows]==["header","attempt","ack"]
        assert rows[-1]["seq"]==0 and rows[-1]["offset"]==0
        assert ("journal.fsync","ack",0) in io.events
        io.events.append(("broker.handoff",marker["query_id"]))
    if hold:
        with pytest.raises((runner.Hold,CheckpointHoldError)):
            runner.real_worker(worker_packet(runner),case,"broker_restart",provider=io,handoff=handoff,record=records.append)
    else:
        result=runner.real_worker(worker_packet(runner),case,"broker_restart",provider=io,handoff=handoff,record=records.append)
        assert result["next_offset"]==2
    assert io.controller_calls==len(io.writer_ids)==len(io.producer_ids)==1
    assert io.producer.closed and io.writer._stream.closed
    assert len([event for event in io.events if event[0]=="producer.close"])==1
    rows=[json.loads(line) for line in io.path.read_text().splitlines()]
    header=rows[0];source=header["source_range"]
    assert header["t0_us"]==min(d["original_us"] for d in io.dtos)
    assert header["T0_us"]==io.clock_us()-1200000000
    assert source["selected_count"]==source["partitions"][0]["rows"]==2
    assert source["time_range_original_us"]==io.bounds
    assert source["selected_ids_sha256"]==hashlib.sha256("\n".join(sorted(d["event_id"] for d in io.dtos)).encode()).hexdigest()
    assert len({d["event_id"] for d in io.dtos})==2
    assert source["bronze_run_id"].startswith("synthetic-fixture-") # fixture_only descriptor
    sends=[event for event in io.events if event[0]=="sdk.send"]
    assert len(sends)==(1 if hold else 2)
    assert all(event[2]==io.producer_ids[0] for event in sends)
    assert len([row for row in rows if row["kind"]=="end"])==(0 if hold else 1)
    if hold:
        assert not any(event[0]=="broker.handoff" for event in io.events)
        assert not any(event[0]=="admin.capture" for event in io.events)
        assert [row["kind"] for row in rows].count("ack")==1
        assert [row["kind"] for row in rows]==["header","attempt","ack"]
        assert any(row.get("stage")=="case3:hook_HOLD" and row["error_type"]=="CheckpointHoldError" for row in records)
    else:
        assert [row["kind"] for row in rows]==["header","attempt","ack","attempt","ack","end"]
        assert [row["offset"] for row in rows if row["kind"]=="ack"]==[0,1]
        assert io.events.index(("journal.fsync","ack",0)) < io.events.index(("broker.handoff","query-fixed")) < io.events.index(sends[1])
        assert io.events.index(("producer.close",io.producer_ids[0])) < io.events.index(("admin.capture","S5-RRUN-producer-end")) < io.events.index(("admin.close","S5-RRUN-producer-end")) < io.events.index(("journal.fsync","end",None))
        assert io.manifest.read_producer_manifest(io.path)["end"]["end_offset_exclusive"]==2
    proof={"proof":"case3_single_journal_fixture_only","hold":hold,
        "controller_calls":io.controller_calls,"writer_instances":len(io.writer_ids),
        "producer_instances":len(io.producer_ids),"t0_us":header["t0_us"],"T0_us":header["T0_us"],
        "selected_count":source["selected_count"],"selected_ids_sha256":source["selected_ids_sha256"],
        "ack_offsets":[row["offset"] for row in rows if row["kind"]=="ack"],
        "end_records":len([row for row in rows if row["kind"]=="end"]),
        "journal_path":str(io.path),"checkpoint_fixture":str(io.directory),
        "trace":[event for event in io.events if event[0] in {"writer.create","producer.create",
            "journal.fsync","sdk.send","checkpoint.guard","broker.handoff","producer.close",
            "admin.capture","admin.close"}],
        "hold_errors":[row for row in records if row.get("stage")=="case3:hook_HOLD"],"native_execution":False}
    print(json.dumps(proof,ensure_ascii=False,sort_keys=True))

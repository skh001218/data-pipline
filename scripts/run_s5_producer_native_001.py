"""합성 두 행의 native producer와 유한 Spark batch 전용 실행 경계.

import와 prepare-check는 프로세스, 소켓, JVM 또는 출력 파일을 만들지 않는다.
실제 실행 권한은 최종 packet과 별도 새 결정에만 있다.
"""
import argparse
import csv
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shlex
import socket
import subprocess
import sys
import threading
import time

SCOPE = "synthetic-producer-sdk-batch-001"
FINAL_PACKET = "/home/skh/.hermes/profiles/ub370-ube0c/outputs/stage2-run/kickoff/S5-PRODUCER-native-001-packet.json"
TIMEOUTS = dict(cli_seconds=20, broker_ready_seconds=30, worker_seconds=90,
                gateway_wait_seconds=20, broker_wait_seconds=30)
OUTPUT_KEYS = ("work", "claim", "result", "runtime_log", "broker_log", "worker_log",
               "worker_result", "cli_log")
CSV_HEADER = ["event_time", "event_type", "product_id", "category_id", "category_code",
              "brand", "price", "user_id", "user_session"]
FIXTURE_ROWS = [
    ["2019-10-01 00:00:00 UTC", "view", "7", "001", "", "", "0001.20", "사용자", "세션"],
    ["2019-10-01 00:00:01 UTC", "purchase", "7", "   ", "", "", "", "사용자", "세션"],
]


class Hold(RuntimeError):
    """권한·관측·소유권이 불확실하면 증거를 남기고 중단한다."""


def require(condition, message):
    if not condition:
        raise Hold(message)


def sha256(path):
    with Path(path).open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return digest


def _pairs(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON key")
    return result


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=_pairs,
                      parse_constant=lambda value: (_ for _ in ()).throw(Hold("JSON constant")))


def exclusive_json(path, value):
    with Path(path).open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(value, ensure_ascii=True, allow_nan=False) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def canonical_path(value, *, allow_leaf_symlink=False):
    require(type(value) is str and value.startswith("/") and "\x00" not in value,
            "absolute path required")
    path = Path(value)
    require(str(path) == value and ".." not in path.parts, "noncanonical path")
    for parent in (path, *path.parents):
        require(not parent.is_symlink() or allow_leaf_symlink, "symlink path forbidden")
    require(".env" not in path.parts and ".git" not in path.parts, "forbidden path")
    return path


def check_pins(packet, *, complete=False):
    pins = packet.get("pins")
    require(type(pins) is dict and bool(pins), "missing pins")
    for name, digest in pins.items():
        runtime_file = name == packet.get("python") or any(name.startswith(packet.get(key, "/NONEXISTENT") + "/")
            for key in ("spark_python_root", "java_home", "broker_home"))
        path = canonical_path(name, allow_leaf_symlink=runtime_file)
        require(type(digest) is str and re.fullmatch(r"[0-9a-f]{64}", digest), "invalid pin")
        require(path.is_file() and sha256(path) == digest, "file pin mismatch: " + name)
    if complete:
        required = {packet["input"], packet["broker_config"], packet["runner"],
                    packet["python"], packet["resource_guard"], *packet["connector_jars"]}
        required.add(str(Path(packet["java_home"]) / "bin/java"))
        required.add(str(Path(packet["python"]).resolve(strict=True)))
        required.update(str(p) for p in Path(packet["java_home"]).rglob("*") if p.is_file())
        required.update(str(p) for p in Path(packet["source_root"]).rglob("*.py"))
        required.update(str(p) for folder in ("bin", "libs")
                        for p in (Path(packet["broker_home"]) / folder).rglob("*") if p.is_file())
        # Spark와 Py4J의 설치 파일도 최종 packet에 묶는다. 설치나 탐색 import는 없다.
        site = Path(packet["spark_python_root"])
        for package in ("pyspark", "py4j"):
            required.update(str(p) for p in (site / package).rglob("*")
                            if p.is_file() and "__pycache__" not in p.parts)
        require(required <= pins.keys(), "incomplete source/runtime pins")


def expected_commands(packet):
    home = Path(packet["broker_home"]) / "bin"
    base = [str(home / "kafka-topics.sh"), "--bootstrap-server", "127.0.0.1:19094"]
    return {
        "format": [str(home / "kafka-storage.sh"), "format", "--standalone", "-t",
                   packet["cluster_id"], "-c", packet["broker_config"]],
        "start": [str(home / "kafka-server-start.sh"), packet["broker_config"]],
        "topic_create": base + ["--create", "--topic", packet["topic"], "--partitions", "1",
                                "--replication-factor", "1", "--config", "message.timestamp.type=LogAppendTime",
                                "--config", "retention.ms=-1", "--config", "retention.bytes=-1"],
        "topic_describe": base + ["--describe", "--topic", packet["topic"]],
    }


def prepare_check(packet_path):
    """JSON·파일·합성 CSV와 명령 구조만 검사하며 출력은 만들지 않는다."""
    canonical_path(str(packet_path))
    packet = read_json(packet_path)
    require(packet.get("scope") == SCOPE, "wrong scope")
    require(type(packet.get("execution_enabled")) is bool, "execution_enabled must be bool")
    gen = packet.get("generation")
    require(type(gen) is str and re.fullmatch(r"pnative001_[0-9a-f]{32}", gen), "wrong generation")
    require(packet.get("topic") == "shop.events.replay." + gen, "wrong topic")
    require(packet.get("bootstrap_servers") == "127.0.0.1:19094" and packet.get("ports") == [19094, 19095], "wrong loopback endpoints")
    require(packet.get("timeouts") == TIMEOUTS, "wrong timeouts")
    require(type(packet.get("joint_cap")) is int and 0 < packet["joint_cap"] <= 5 * 1024**3, "joint cap")
    require(packet.get("budget_inputs") == dict(pg_connections=0, work_mem_bytes=0,
            maintenance_work_mem_bytes=0, separate_service_caps=[]), "explicit pg0 budget required")
    for key in (*OUTPUT_KEYS, "input", "runner", "python", "broker_config", "broker_home", "java_home", "resource_guard", "source_root", "decision_path"):
        canonical_path(packet[key], allow_leaf_symlink=key == "python")
    for name in packet["connector_jars"]:
        canonical_path(name)
    require(len(packet["connector_jars"]) == 4 and len(set(packet["connector_jars"])) == 4, "four connector jars required")
    require(packet.get("input_records") == 2, "two input records required")
    check_pins(packet)
    rows = list(csv.reader(io.StringIO(Path(packet["input"]).read_text(encoding="utf-8")), strict=True))
    require(rows == [CSV_HEADER, *FIXTURE_ROWS], "exact synthetic CSV required")
    props = {}
    for line in Path(packet["broker_config"]).read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            key, value = line.split("=", 1)
            require(key not in props, "duplicate broker property")
            props[key] = value
    required = {"process.roles": "broker,controller", "node.id": "1",
                "controller.quorum.bootstrap.servers": "127.0.0.1:19095",
                "listeners": "PLAINTEXT://127.0.0.1:19094,CONTROLLER://127.0.0.1:19095",
                "advertised.listeners": "PLAINTEXT://127.0.0.1:19094",
                "log.dirs": packet["work"] + "/broker-data", "auto.create.topics.enable": "false",
                "num.partitions": "1", "log.message.timestamp.type": "LogAppendTime",
                "log.retention.ms": "-1", "log.retention.bytes": "-1",
                "offsets.topic.replication.factor": "1", "transaction.state.log.replication.factor": "1",
                "transaction.state.log.min.isr": "1", "controller.listener.names": "CONTROLLER",
                "inter.broker.listener.name": "PLAINTEXT",
                "listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"}
    require(props == required, "broker configuration differs")
    replay = packet["replay"]
    require(replay["mode"] == "interval" and replay["num"] == 3 and replay["den"] == 1, "replay ratio")
    for key, val in dict(request_timeout_ms=5000, delivery_timeout_ms=10000, ack_timeout_ms=15000,
                         close_timeout_ms=5000, api_timeout_ms=10000, capture_timeout_ms=15000).items():
        require(replay.get(key) == val, "replay timeout differs")
    commands = expected_commands(packet)
    if "commands" in packet:
        require(packet["commands"] == commands, "command structure mismatch")
    return dict(status="PREPARED_ONLY", execution_enabled=packet["execution_enabled"],
                fixture_only=True, input_records=2, commands=commands)


def validate_authority(packet_path, decision_path, argv):
    """실제 driver argv와 전체 launcher 결정을 각각 별도로 결속한다."""
    prepare_check(packet_path)
    p = read_json(packet_path)
    require(str(packet_path) == FINAL_PACKET and p.get("final_packet") == FINAL_PACKET,
            "final packet path required")
    require(p["execution_enabled"] is True and p.get("fixture_only") is True, "execution disabled")
    require(str(decision_path) == p["decision_path"], "decision path binding mismatch")
    canonical_path(str(decision_path))
    decision = read_json(decision_path)
    require(decision.get("allow") is True, "decision denied")
    require(decision.get("scope") == SCOPE, "old decision scope")
    require(decision.get("packet_sha256") == sha256(packet_path), "wrong packet hash")
    require(argv == p.get("driver_argv"), "driver argv mismatch")
    driver = [p["python"], "-I", "-B", p["runner"], "--packet", FINAL_PACKET,
              "--decision", p["decision_path"]]
    require(p["driver_argv"] == driver, "invalid driver command")
    launcher = ["systemd-run", "--user", "--scope", "--unit=" + p["unit"], "-p",
                "MemoryMax=" + str(p["joint_cap"]), "-p", "MemorySwapMax=0", "-p", "OOMPolicy=kill", *driver]
    require(p.get("argv") == launcher and decision.get("argv") == launcher, "launcher argv mismatch")
    require(p.get("exact_command") == "set -C; " + shlex.join(launcher) + " > " + shlex.quote(p["native_py_stdout"]) + " 2>&1", "exact command mismatch")
    if "decision_path" in decision:
        require(decision["decision_path"] == str(decision_path), "decision self binding")
    require(p.get("commands") == expected_commands(p), "commands not bound")
    require(p.get("worker_argv") == driver + ["--worker"], "worker argv not bound")
    check_pins(p, complete=True)
    return p


def check_destinations(packet):
    paths = [canonical_path(packet[k]) for k in OUTPUT_KEYS]
    paths.append(canonical_path(packet.get("gateway_log", packet["work"] + "/gateway.log")))
    require(len(set(paths)) == len(paths), "output path collision")
    for path in paths:
        require(not path.exists() and not path.is_symlink(), "destination already exists: " + str(path))
    # launcher가 이미 소유한 stdout만 예외이며 parent는 열거나 변경하지 않는다.
    require(canonical_path(packet["native_py_stdout"]) not in paths, "stdout/output collision")
    inputs = {canonical_path(packet[key], allow_leaf_symlink=key == "python")
              for key in ("input", "runner", "python", "broker_config", "resource_guard")}
    for path in paths:
        require(path not in inputs and not any(path in source.parents for source in inputs), "output overlaps input")
    for path in paths:
        require(path.parent.is_dir() or Path(packet["work"]) in path.parents,
                "missing output parent")


def self_cgroup(pid="self"):
    lines = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
    require(len(lines) == 1 and lines[0].startswith("0::/"), "unified cgroup required")
    return lines[0][3:]


def check_cgroup(packet, cgroup_root=None):
    current = self_cgroup()
    require(current == packet.get("cgroup_path") and current.endswith("/" + packet["unit"] + ".scope"), "cgroup binding mismatch")
    root = Path(cgroup_root) if cgroup_root is not None else Path("/sys/fs/cgroup") / current.lstrip("/")
    observed = {name: (root / name).read_text().strip() for name in ("memory.max", "memory.swap.max", "memory.oom.group")}
    require(observed == {"memory.max": str(packet["joint_cap"]), "memory.swap.max": "0", "memory.oom.group": "1"}, "cgroup limits mismatch")
    return observed


def resource_guard(packet, meminfo_path="/proc/meminfo"):
    path = packet["resource_guard"]
    source_bytes = Path(path).read_bytes()
    require(packet["pins"].get(path) == hashlib.sha256(source_bytes).hexdigest(), "resource guard pin mismatch")
    spec = importlib.util.spec_from_file_location("_pnative_budget", path)
    module = importlib.util.module_from_spec(spec)
    # pin 검사한 바이트 자체를 실행해 동일 mtime/size의 오래된 pyc를 배제한다.
    exec(compile(source_bytes, path, "exec"), module.__dict__)
    memory = {}
    for line in Path(meminfo_path).read_text(encoding="ascii").splitlines():
        match = re.fullmatch(r"(MemTotal|MemAvailable):\s+([0-9]+)\s+kB", line)
        if match:
            require(match[1] not in memory, "duplicate memory observation")
            memory[match[1]] = int(match[2]) * 1024
    require(memory.keys() == {"MemTotal", "MemAvailable"}, "missing memory observation")
    budget = module.calculate_execution_budget(mem_available_bytes=memory["MemAvailable"],
        mem_total_bytes=memory["MemTotal"], pg_connections=0, work_mem_bytes=0,
        maintenance_work_mem_bytes=0, separate_service_caps=[], installation_only=False)
    require(budget["cap_bytes"] >= packet["joint_cap"], "admission below joint cap")
    return budget


def process_identity(pid):
    require(type(pid) is int and pid > 0, "real positive owned PID required")
    raw = Path(f"/proc/{pid}/stat").read_text()
    fields = raw[raw.rfind(")") + 2:].split()
    return dict(pid=pid, startticks=int(fields[19]), ppid=int(fields[1]), cgroup=self_cgroup(pid),
                argv=Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")[:-1])


def public_identity(identity):
    return {k: v for k, v in identity.items() if k != "argv"}


def wait_owned(proc, *, timeout, stage, record):
    record(dict(stage=stage + ":before_wait", pid=proc.pid, reaped=False))
    try:
        code = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        record(dict(stage=stage + ":timeout", pid=proc.pid, reaped=False, status="HOLD"))
        return False
    record(dict(stage=stage + ":after_wait", pid=proc.pid, exit=code, reaped=True))
    return True


def teardown_native(spark, gateway, gateway_proc, *, timeout, record):
    """정상일 때만 stop→shutdown→stdin close→wait, 불명 상태는 보존한다."""
    try:
        record(dict(stage="spark:before_stop"))
        spark.stop()
        record(dict(stage="spark:stopped"))
        gateway.shutdown()
        record(dict(stage="gateway:shutdown", pid=gateway_proc.pid))
        gateway_proc.stdin.close()
        record(dict(stage="gateway:stdin_closed", pid=gateway_proc.pid))
        return wait_owned(gateway_proc, timeout=timeout, stage="gateway", record=record)
    except BaseException as exc:
        record(dict(stage="gateway:unknown", status="HOLD", error_type=type(exc).__name__))
        return False


def stop_owned_broker(proc, *, identity, worker_reaped, gateway_reaped, timeout, record):
    if not worker_reaped or not gateway_reaped:
        record(dict(stage="broker:preserved", status="HOLD", pid=proc.pid, reaped=False))
        return False
    try:
        now = process_identity(proc.pid)
        require(now == identity and now["ppid"] == os.getpid(), "broker ownership unknown")
        record(dict(stage="broker:before_terminate", **public_identity(now), reaped=False))
        proc.terminate()
        if not wait_owned(proc, timeout=timeout, stage="broker", record=record):
            return False
        # 회수 완료와 정상 종료는 별개다. 관측 exit를 그대로 보존한다.
        code = proc.returncode
        clean_exit = type(code) is int and code in (0, 143, -15)
        record(dict(stage="broker:exit_checked", pid=proc.pid, exit=code, reaped=True,
                    status="CLEAN_EXIT" if clean_exit else "HOLD"))
        return clean_exit
    except (OSError, Hold) as exc:
        record(dict(stage="broker:unknown", pid=proc.pid, status="HOLD", error_type=type(exc).__name__))
        return False


def read_bounded_batch(spark, *, topic, bootstrap_servers, start, end):
    require(type(start) is int and type(end) is int and start >= 0 and end - start == 2, "invalid frozen offsets")
    reader = spark.read.format("kafka")
    options = {"kafka.bootstrap.servers": bootstrap_servers, "assign": json.dumps({topic: [0]}),
               "startingOffsets": json.dumps({topic: {"0": start}}),
               "endingOffsets": json.dumps({topic: {"0": end}}), "failOnDataLoss": "true",
               "kafka.allow.auto.create.topics": "false", "kafka.request.timeout.ms": "5000",
               "kafka.default.api.timeout.ms": "10000", "kafka.retries": "0",
               "fetchOffset.numRetries": "1", "fetchOffset.retryIntervalMs": "100",
               "kafkaConsumer.pollTimeoutMs": "5000"}
    for key, value in options.items():
        reader = reader.option(key, value)
    batch = reader.load()
    require(batch.isStreaming is False, "batch must be static")
    return batch.collect()


def compare_readback(rows, *, topic, start, end, expected, manifest):
    require(type(start) is int and type(end) is int and end - start == 2 and len(rows) == len(expected) == 2, "readback count/range mismatch")
    require(manifest["attempts"] == manifest["acks"] == 2 and manifest["errors"] == manifest["unacked"] == 0, "manifest counters mismatch")
    require(manifest["header"]["start_offset"] == start and manifest["header"]["topic"] == topic,
            "manifest start/topic mismatch")
    require(manifest["ack_offsets"] == list(range(start, end)) and manifest["end"]["end_offset_exclusive"] == end, "manifest offsets mismatch")
    found = {}
    for row in rows:
        data = row.asDict() if hasattr(row, "asDict") else row
        require(data["topic"] == topic and type(data["partition"]) is int and data["partition"] == 0,
                "readback topic/partition mismatch")
        offset = data["offset"]
        require(type(offset) is int and start <= offset < end and offset not in found, "readback offset mismatch")
        require(type(data["timestampType"]) is int and data["timestampType"] == 1, "expected LogAppendTime")
        require(isinstance(data["key"], (bytes, bytearray, memoryview)) and isinstance(data["value"], (bytes, bytearray, memoryview)), "readback byte containers")
        pair = bytes(data["key"]), bytes(data["value"])
        require(pair == expected[offset - start], "readback byte mismatch")
        found[offset] = dict(offset=offset, key_sha256=hashlib.sha256(pair[0]).hexdigest(),
                             value_sha256=hashlib.sha256(pair[1]).hexdigest(),
                             key_length=len(pair[0]), value_length=len(pair[1]))
    require(set(found) == set(range(start, end)), "incomplete readback offsets")
    return dict(count=2, records=[found[i] for i in range(start, end)])


def minimal_env(packet):
    work = packet["work"]
    return {"JAVA_HOME": packet["java_home"], "PATH": packet["java_home"] + "/bin:/usr/bin:/bin",
            "HOME": work + "/home", "TMPDIR": work + "/tmp", "LANG": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1", "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
            "SPARK_LOCAL_IP": "127.0.0.1", "SPARK_LOCAL_DIRS": work + "/spark-local",
            "SPARK_LOG_DIR": work + "/spark-log", "LOG_DIR": work + "/kafka-log",
            "JAVA_TOOL_OPTIONS": "-Djava.io.tmpdir=" + work + "/tmp -Duser.timezone=UTC",
            "PYSPARK_PYTHON": packet["python"], "PYSPARK_DRIVER_PYTHON": packet["python"],
            "PYSPARK_SUBMIT_ARGS": "pyspark-shell", "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m"}


def wait_until_us(target_us, *, clock_us, monotonic_ns=time.monotonic_ns, sleep=time.sleep, max_wait_us=10_000_000):
    require(type(target_us) is int, "integer deadline required")
    deadline = monotonic_ns() + max_wait_us * 1000
    while True:
        remaining = target_us - clock_us()
        if remaining <= 0:
            return
        require(monotonic_ns() < deadline, "schedule wait exceeded bound")
        sleep(min(remaining, 50_000) / 1_000_000)


def _fixture(packet):
    from ingest.identity import source_event_id
    from ingest.stream_bronze import iter_bronze_replay_rows
    from ingest.stream_wire import _utc_us, _ORIGINAL_TIME
    digest = sha256(packet["input"])
    originals = [_utc_us(r[0], _ORIGINAL_TIME, fractional=False) for r in FIXTURE_ROWS]
    bounds = [min(originals), max(originals) + 1]
    raw = []
    with Path(packet["input"]).open(encoding="utf-8", newline="") as stream:
        csv_rows = list(csv.reader(stream, strict=True))
    require(csv_rows == [CSV_HEADER, *FIXTURE_ROWS], "worker fixture changed")
    for i, row in enumerate(csv_rows[1:], 1):
        raw.append(dict(zip(CSV_HEADER, row), source_file_id=digest, source_record_no=i,
                        source_event_id=source_event_id(digest, i), event_date=row[0][:10]))
    dtos = list(iter_bronze_replay_rows(raw, source_file_id=digest, time_range_original_us=bounds))
    return digest, bounds, dtos


def native_worker(packet, record):
    """실 source root의 controller·Admin·disk journal만 쓰는 유한 작업."""
    # -B는 쓰기만 막으므로 기존 source __pycache__를 읽지 않을 별도 경로를 쓴다.
    sys.pycache_prefix = packet["work"] + "/tmp/pycache"
    sys.path.insert(0, packet["source_root"])
    from ingest.fault_identity import input_fingerprint
    from ingest.stream_admin import capture_replay_end
    from ingest.stream_controller import run_interval_producer
    from ingest.stream_manifest import read_producer_manifest
    from ingest.stream_replay import encode_replay_record
    from pyspark import SparkConf, SparkContext
    import pyspark.java_gateway as gateway_module
    from pyspark.sql import SparkSession
    import pyspark
    import py4j
    site = Path(packet["spark_python_root"]).resolve(strict=True)
    require(Path(pyspark.__file__).resolve().parent == site / "pyspark"
            and Path(py4j.__file__).resolve().parent == site / "py4j", "unpinned Spark/Py4J installation")
    require(SparkContext._gateway is None and SparkContext._active_spark_context is None, "existing gateway forbidden")
    conf = SparkConf().setAll([
        ("spark.master", "local[1]"), ("spark.app.name", packet["generation"]),
        ("spark.driver.memory", "512m"), ("spark.executor.memory", "512m"),
        ("spark.ui.enabled", "false"), ("spark.driver.host", "127.0.0.1"),
        ("spark.driver.bindAddress", "127.0.0.1"), ("spark.sql.session.timeZone", "UTC"),
        ("spark.jars", ",".join(packet["connector_jars"])),
        ("spark.driver.extraClassPath", ":".join(packet["connector_jars"])),
        ("spark.task.maxFailures", "1"), ("spark.stage.maxConsecutiveAttempts", "1"),
        ("spark.stage.maxAttempts", "1"), ("spark.sql.shuffle.partitions", "1")])
    gateway_path = packet.get("gateway_log", packet["work"] + "/gateway.log")
    with Path(gateway_path).open("xb", buffering=0) as gateway_log:
        record(dict(stage="gateway:before_launch"))
        original_popen = gateway_module.Popen
        def owned_gateway_popen(*args, **kwargs):
            proc = original_popen(*args, **kwargs)
            identity = process_identity(proc.pid)
            record(dict(stage="gateway:spawned", **public_identity(identity), argv=list(args[0]), reaped=False))
            return proc
        gateway_module.Popen = owned_gateway_popen
        try:
            gateway = gateway_module.launch_gateway(conf, popen_kwargs=dict(stdout=gateway_log, stderr=gateway_log))
        finally:
            gateway_module.Popen = original_popen
        proc = gateway.proc
        require(proc is not None, "must own new gateway")
        identity = process_identity(proc.pid)
        record(dict(stage="gateway:launched", **public_identity(identity), reaped=False))
        SparkContext._gateway, SparkContext._jvm = gateway, gateway.jvm
        spark = SparkSession.builder.config(conf=conf).getOrCreate()
        require(spark.sparkContext.master == "local[1]" and len(spark.streams.active) == 0, "unexpected Spark state")
        require(gateway.jvm.org.apache.kafka.common.utils.AppInfoParser.getVersion() == "3.9.2", "wrong Kafka client")
        clock = lambda: time.time_ns() // 1000
        T0 = clock() + 2_000_000
        def capture():
            return capture_replay_end(gateway.jvm, bootstrap_servers=packet["bootstrap_servers"],
                run_generation=packet["generation"], captured_by="S5-PNATIVE-owned-admin", clock_us=clock,
                **{k: packet["replay"][k] for k in ("request_timeout_ms", "api_timeout_ms", "capture_timeout_ms", "close_timeout_ms")})
        start = capture()["end_offset_exclusive"]
        require(start == 0, "new topic must start at zero")
        digest, bounds, dtos = _fixture(packet)
        selected = [dict(source_event_id=d["event_id"], original_us=d["original_us"]) for d in dtos]
        part = "event_date=2019-10-01"
        version = "synthetic-fixture-" + packet["generation"]
        manifest_rows = [["bronze_real", part, version, Path(packet["input"]).name, digest]]
        source_range = dict(source_file_id=digest, bronze_run_id=version, dataset="bronze_real",
            partitions=[dict(partition=part, version=version, rows=2)],
            input_fingerprint=input_fingerprint(manifest_rows), time_range_original_us=bounds,
            order="original_us,source_event_id", selected_count=2,
            selected_ids_sha256=hashlib.sha256("\n".join(sorted(d["event_id"] for d in dtos)).encode()).hexdigest())
        header = dict(kind="header", version=1, run_generation=packet["generation"], topic=packet["topic"],
            partition=0, start_offset=start, mode="interval", T0_us=T0, t0_us=bounds[0], num=3, den=1,
            source_range=source_range, fault_config={})
        sent_clocks = []
        def sent_clock():
            observed = clock()
            sent_clocks.append(observed)
            return observed
        manifest_path = packet["work"] + "/producer.jsonl"
        summary = run_interval_producer(gateway.jvm, manifest_path=manifest_path, header=header,
            manifest_rows=manifest_rows, selected_events=selected, rows=dtos,
            replay_batch_id=packet["generation"],
            attempt_metadata=lambda seq: dict(event_id=dtos[seq]["event_id"], fault_kind="none"),
            wait_until_us=lambda target: wait_until_us(target, clock_us=clock), clock_us=sent_clock,
            producer_options=dict(bootstrap_servers=packet["bootstrap_servers"],
                **{k: packet["replay"][k] for k in ("request_timeout_ms", "delivery_timeout_ms", "ack_timeout_ms", "close_timeout_ms")}),
            capture_end=capture)
        disk = read_producer_manifest(manifest_path)
        require(summary["manifest"] == disk and len(sent_clocks) == 2, "disk manifest/clocks mismatch")
        end = disk["end"]["end_offset_exclusive"]
        require(summary["sender"] == dict(attempt_count=2, ack_count=2, last_ack_offset=start + 1), "sender ACK counters mismatch")
        expected = [encode_replay_record(**dto, run_generation=packet["generation"], T0_us=T0,
            t0_us=bounds[0], num=3, den=1, replay_batch_id=packet["generation"], sent_at_us=sent)
            for dto, sent in zip(dtos, sent_clocks, strict=True)]
        rows = read_bounded_batch(spark, topic=packet["topic"], bootstrap_servers=packet["bootstrap_servers"], start=start, end=end)
        compared = compare_readback(rows, topic=packet["topic"], start=start, end=end, expected=expected, manifest=disk)
        require(len(spark.streams.active) == 0, "active queries forbidden")
        reaped = teardown_native(spark, gateway, proc, timeout=20, record=record)
        require(reaped and proc.returncode == 0, "gateway reaping/exit unknown")
        return dict(status="WORKER_BATCH_VERIFIED", gateway_reaped=True, gateway=public_identity(identity),
                    fixture_only=True, sent_at_us=sent_clocks, readback=compared,
                    manifest_sha256=sha256(manifest_path), manifest=disk)


def reject_duplicates(packet):
    """서비스 제어 없이 관련 native 프로세스 존재만 읽고 거부한다."""
    own = {os.getpid(), os.getppid()}
    for path in Path("/proc").iterdir():
        if not path.name.isdecimal() or int(path.name) in own:
            continue
        try:
            command = (path / "cmdline").read_bytes()
        except FileNotFoundError:
            continue
        except PermissionError as exc:
            raise Hold("cannot establish native exclusivity") from exc
        require(not any(token in command for token in (b"run_s5_producer_native_001.py", b"kafka.Kafka", b"org.apache.spark.deploy.SparkSubmit")), "related native process already exists")


def check_ports():
    held = []
    try:
        for port in (19094, 19095):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            held.append(sock)
            sock.bind(("127.0.0.1", port))
    finally:
        for sock in held:
            sock.close()


def ready_gate(proc, record):
    deadline = time.monotonic_ns() + 30_000_000_000
    while time.monotonic_ns() < deadline:
        code = proc.poll()
        if code is not None:
            record(dict(stage="broker:early_exit", pid=proc.pid, exit=code, reaped=True))
            raise Hold("broker exited before readiness")
        try:
            with socket.create_connection(("127.0.0.1", 19094), timeout=0.2):
                record(dict(stage="broker:tcp_ready", pid=proc.pid))
                return
        except OSError:
            time.sleep(0.1)
    raise Hold("broker TCP readiness timeout")


def confirm_gateway_reaped(packet, result):
    """worker의 wait 사실을 disk 로그 및 PID 재사용 여부와 대조한다."""
    identity = result["gateway"]
    require(type(identity["pid"]) is int and identity["pid"] > 0
            and type(identity["startticks"]) is int and identity["startticks"] > 0, "gateway identity missing")
    events = []
    with Path(packet["runtime_log"]).open(encoding="utf-8") as stream:
        for line in stream:
            require(line.endswith("\n"), "partial runtime event")
            events.append(json.loads(line, object_pairs_hook=_pairs))
    require(any(e.get("stage") == "gateway:after_wait" and e.get("pid") == identity["pid"]
                and e.get("startticks") == identity["startticks"] and e.get("reaped") is True
                and e.get("exit") == 0 for e in events), "gateway reap evidence missing")
    try:
        current = process_identity(identity["pid"])
    except FileNotFoundError:
        return
    require(current["startticks"] != identity["startticks"], "owned gateway still exists")


def run_parent(packet, packet_path, decision_path):
    check_destinations(packet)
    check_cgroup(packet)
    budget = resource_guard(packet)
    reject_duplicates(packet)
    check_ports()
    identity = process_identity(os.getpid())
    exclusive_json(packet["claim"], dict(**public_identity(identity), scope=SCOPE,
        packet_sha256=sha256(packet_path), decision_sha256=sha256(decision_path),
        driver_argv=packet["driver_argv"], argv=packet["argv"]))
    Path(packet["work"]).mkdir(exist_ok=False)
    for directory in ("home", "tmp", "spark-local", "spark-log", "kafka-log"):
        (Path(packet["work"]) / directory).mkdir(exist_ok=False)
    with Path(packet["runtime_log"]).open("x", buffering=1) as runtime:
        identities = {identity["pid"]: public_identity(identity)}
        def record(value):
            if "pid" in value:
                cached = identities.get(value["pid"], {})
                if "startticks" in value:
                    identities[value["pid"]] = {k: value[k] for k in ("pid", "startticks", "ppid", "cgroup") if k in value}
                value = dict(cached, **value)
            runtime.write(json.dumps(dict(at_us=time.time_ns() // 1000, **value), ensure_ascii=True) + "\n")
            runtime.flush()
            os.fsync(runtime.fileno())
        record(dict(stage="parent:claimed", **public_identity(identity), budget=budget, reaped=False))
        env = minimal_env(packet)
        processes = []
        try:
            with Path(packet["cli_log"]).open("xb", buffering=0) as cli_log, Path(packet["broker_log"]).open("xb", buffering=0) as broker_log, Path(packet["worker_log"]).open("xb", buffering=0) as worker_log:
                def launch(argv, log, stage, extra_env=None, pass_fds=()):
                    record(dict(stage=stage + ":before_launch", argv=argv))
                    proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                        env=env if extra_env is None else extra_env, cwd=packet["work"], pass_fds=pass_fds)
                    owned = process_identity(proc.pid)
                    processes.append((proc, owned))
                    record(dict(stage=stage + ":launched", **public_identity(owned), argv=argv, reaped=False))
                    return proc, owned
                def cli(name):
                    proc, _ = launch(packet["commands"][name], cli_log, name)
                    require(wait_owned(proc, timeout=20, stage=name, record=record), "CLI timeout: " + name)
                    require(proc.returncode == 0, "CLI failed: " + name)
                cli("format")
                broker, broker_identity = launch(packet["commands"]["start"], broker_log, "broker")
                ready_gate(broker, record)
                running_identity = process_identity(broker.pid)
                require(all(running_identity[k] == broker_identity[k] for k in ("pid", "startticks", "ppid", "cgroup")), "broker identity changed")
                require(b"kafka.Kafka" in running_identity["argv"]
                        and packet["broker_config"].encode() in running_identity["argv"], "broker config command not owned")
                broker_identity = running_identity
                record(dict(stage="broker:ownership_verified", **public_identity(broker_identity),
                            config=packet["broker_config"], reaped=False))
                cli("topic_create")
                cli("topic_describe")
                worker_env = dict(env, PNATIVE_RUNTIME_FD=str(runtime.fileno()))
                worker, _ = launch(packet["worker_argv"], worker_log, "worker", worker_env, (runtime.fileno(),))
                require(wait_owned(worker, timeout=90, stage="worker", record=record), "worker timeout; owned processes preserved")
                require(worker.returncode == 0, "worker failed; broker preserved")
                result = read_json(packet["worker_result"])
                require(result.get("gateway_reaped") is True and result.get("status") == "WORKER_BATCH_VERIFIED", "gateway completion unknown")
                confirm_gateway_reaped(packet, result)
                require(stop_owned_broker(broker, identity=broker_identity, worker_reaped=True,
                    gateway_reaped=True, timeout=30, record=record), "broker shutdown unknown")
                result["status"] = "PASS_NATIVE_PRODUCER_BATCH_ONLY"
                result["scope"] = SCOPE
                result["broker_reaped"] = True
                exclusive_json(packet["result"], result)
                record(dict(stage="parent:complete", status=result["status"], pid=os.getpid()))
                return result
        except BaseException as exc:
            held = dict(status="HOLD", error_type=type(exc).__name__, stage="parent", fixture_only=True,
                        processes=[public_identity(i) for _, i in processes])
            try:
                for proc, owned in processes:
                    code = proc.poll()
                    record(dict(stage="owned:hold_observation", **public_identity(owned),
                                exit=code, reaped=code is not None, status="HOLD"))
                record(held)
                exclusive_json(packet["result"], held)
            except BaseException:
                pass
            raise


def worker_entry(packet_path, decision_path, actual_argv):
    packet = read_json(packet_path)
    require(actual_argv == packet.get("worker_argv"), "worker command mismatch")
    packet = validate_authority(packet_path, decision_path, packet["driver_argv"])
    check_cgroup(packet)
    claim = read_json(packet["claim"])
    parent = process_identity(os.getppid())
    require(claim["pid"] == parent["pid"] and claim["startticks"] == parent["startticks"]
            and claim["cgroup"] == parent["cgroup"] == self_cgroup(), "parent claim identity mismatch")
    require(claim["packet_sha256"] == sha256(packet_path) and claim["decision_sha256"] == sha256(decision_path)
            and claim["driver_argv"] == packet["driver_argv"] and claim["argv"] == packet["argv"], "parent claim authority mismatch")
    require([a.decode() for a in parent["argv"]] == packet["driver_argv"], "parent command mismatch")
    fd = int(os.environ["PNATIVE_RUNTIME_FD"])
    require(os.fstat(fd).st_ino == Path(packet["runtime_log"]).stat().st_ino
            and os.fstat(fd).st_dev == Path(packet["runtime_log"]).stat().st_dev, "runtime handle not owned")
    for name in (packet["worker_result"], packet.get("gateway_log", packet["work"] + "/gateway.log"), packet["work"] + "/producer.jsonl"):
        require(not Path(name).exists() and not Path(name).is_symlink(), "worker destination exists")
    # 외부 환경의 gateway 토큰과 클라우드 자격 증명은 새 JVM에 전달하지 않는다.
    os.environ.clear()
    os.environ.update(minimal_env(packet))
    with os.fdopen(os.dup(fd), "w", buffering=1) as runtime:
        identities = {}
        gateway_unknown = False
        def record(value):
            nonlocal gateway_unknown
            if value.get("stage") == "gateway:spawned":
                gateway_unknown = True
            if value.get("stage") == "gateway:after_wait" and value.get("reaped") is True:
                gateway_unknown = False
            if "pid" in value:
                cached = identities.get(value["pid"], {})
                if "startticks" in value:
                    identities[value["pid"]] = {k: value[k] for k in ("pid", "startticks", "ppid", "cgroup") if k in value}
                value = dict(cached, **value)
            runtime.write(json.dumps(dict(at_us=time.time_ns() // 1000, **value)) + "\n")
            runtime.flush()
            os.fsync(runtime.fileno())
        record(dict(stage="worker:entered", **public_identity(process_identity(os.getpid())), reaped=False))
        try:
            result = native_worker(packet, record)
            exclusive_json(packet["worker_result"], result)
        except BaseException as exc:
            record(dict(stage="worker:HOLD", status="HOLD", error_type=type(exc).__name__))
            exclusive_json(packet["worker_result"], dict(status="HOLD", error_type=type(exc).__name__, gateway_reaped=False))
            if gateway_unknown:
                # parent의 90초 wait만 만료시킨다. 열린 stdin과 살아 있는 JVM은 보존한다.
                record(dict(stage="worker:preserved", status="HOLD", pid=os.getpid(), reaped=False))
                threading.Event().wait()
            raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--packet", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare-check", action="store_true")
    mode.add_argument("--decision")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        if args.prepare_check:
            require(not args.worker, "worker requires authority")
            print(json.dumps(prepare_check(args.packet), ensure_ascii=True))
            return 0
        actual = list(sys.orig_argv)
        if args.worker:
            worker_entry(args.packet, args.decision, actual)
        else:
            packet = validate_authority(args.packet, args.decision, actual)
            run_parent(packet, args.packet, args.decision)
        return 0
    except BaseException as exc:
        # 환경·인증 토큰·원문 예외 메시지는 출력하지 않는다.
        print(json.dumps(dict(status="HOLD", error_type=type(exc).__name__)), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

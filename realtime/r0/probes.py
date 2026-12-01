"""Run bounded probes against the existing local R0 Compose project."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
import re
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


PROJECT = "elp-rt-78ef44"
BROKER = "kafka:9092"
SCHEMA = Path(__file__).resolve().parents[1] / "events.avsc"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def command(*args, input_text=None, timeout=25):
    result = subprocess.run(
        args, input=input_text, capture_output=True, text=True, timeout=timeout, check=False
    )
    if result.returncode:
        raise RuntimeError(f"{args[0:3]} exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout.strip()


def container(service):
    name = f"{PROJECT}-{service}-1"
    template = '{{index .Config.Labels "com.docker.compose.project"}} {{.State.Running}}'
    require(command("docker", "inspect", "-f", template, name) == f"{PROJECT} true", name)
    return name


def endpoint(service, port):
    binding = command("docker", "port", container(service), f"{port}/tcp")
    require(re.fullmatch(r"127\.0\.0\.1:[0-9]+", binding), f"Expected loopback: {binding}")
    return f"http://{binding}"


def request(url, *, method="GET", data=None, expected=200, content_type="application/json"):
    try:
        with urlopen(
            Request(url, data=data, headers={"Content-Type": content_type}, method=method),
            timeout=10,
        ) as response:
            status, body = response.status, response.read().decode()
    except HTTPError as error:
        status, body = error.code, error.read().decode()
    require(status == expected, f"{method} {url}: expected HTTP {expected}, got {status}: {body}")
    return body


def json_request(url, payload=None, *, method=None, expected=200):
    method = method or ("POST" if payload is not None else "GET")
    data = json.dumps(payload).encode() if payload is not None else None
    return json.loads(request(url, method=method, data=data, expected=expected) or "{}")


def wait_for(label, observe, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = observe()
        if result:
            return result
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {label}")


def run_name():
    return f"r0_{uuid4().hex[:12]}"


def kafka(tool, *args, input_text=None):
    return command(
        "docker", "exec", "-i", "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m",
        container("kafka"), f"/opt/kafka/bin/kafka-{tool}.sh", "--bootstrap-server",
        BROKER, *args, input_text=input_text,
    )


def create_topic(topic):
    kafka("topics", "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")


def produce(topic, records):
    kafka("console-producer", "--topic", topic, "--producer-property", "acks=all",
          "--producer-property", "delivery.timeout.ms=10000", "--producer-property",
          "request.timeout.ms=5000", input_text="\n".join(records) + "\n")


def test_kafka(topic):
    records = ["r0-kafka-a", "r0-kafka-b", "r0-kafka-c"]
    create_topic(topic)
    produce(topic, records)
    actual = kafka("console-consumer", "--topic", topic, "--from-beginning",
                   "--max-messages", str(len(records)), "--timeout-ms", "8000").splitlines()
    require(actual == records, f"Kafka records: {actual!r}")
    offsets = kafka("get-offsets", "--topic", topic, "--time", "latest")
    require(offsets == f"{topic}:0:{len(records)}", f"Kafka end offset: {offsets!r}")
    print(f"Kafka PASS topic={topic} records={actual} end_offset={len(records)}", flush=True)


def test_registry(subject):
    base = endpoint("registry", 8081)
    config = json_request(f"{base}/config")
    require(config["compatibilityLevel"] == "FULL", f"Registry config: {config!r}")
    schemas = f"{base}/subjects/{subject}/versions"
    original = json.loads(SCHEMA.read_text(encoding="utf-8"))
    added = deepcopy(original)
    added["fields"].append({"name": "r0_optional", "type": "string", "default": ""})
    removed = deepcopy(added)
    removed["fields"] = [field for field in removed["fields"] if field["name"] != "event_id"]
    changed = deepcopy(added)
    next(field for field in changed["fields"] if field["name"] == "event_id")["type"] = "long"

    def register(schema, status=200):
        return json_request(schemas, {"schema": json.dumps(schema)}, expected=status)

    first, second = register(original), register(added)
    require(first["id"] != second["id"], f"Unexpected schema IDs: {first}, {second}")
    errors = [register(variant, 409)["error_code"] for variant in (removed, changed)]
    versions = json_request(schemas)
    require(errors == [409, 409] and versions == [1, 2], f"{errors=}, {versions=}")
    print(f"Registry PASS FULL ids={first['id']},{second['id']} versions={versions} "
          f"required_removal={errors[0]} type_change={errors[1]}", flush=True)


def clickhouse(sql):
    base = endpoint("clickhouse", 8123)
    return request(f"{base}/?user=rt_local", method="POST", data=sql.encode()).strip()


def create_clickhouse_table(table):
    clickhouse(f"CREATE TABLE rt.{table} AS rt.window_revisions")


def clickhouse_final(table):
    return clickhouse(f"SELECT revision, result FROM rt.{table} FINAL FORMAT TSV")


def test_clickhouse(table):
    create_clickhouse_table(table)
    for revision, result in [(1, "initial"), (2, "new"), (2, "new"), (1, "initial")]:
        clickhouse(f"INSERT INTO rt.{table} VALUES "
                   f"('events_1m',0,60000,'view',{revision},'{result}','provisional',0,'r0')")
    final = clickhouse_final(table)
    require(final == "2\tnew", f"ClickHouse FINAL rows: {final!r}")
    print(f"ClickHouse PASS table=rt.{table} revisions=[1,2,2,1] FINAL={final!r}", flush=True)


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    run = run_name()
    test_kafka(run)
    test_registry(run)
    test_clickhouse(run)


if __name__ == "__main__":
    main()

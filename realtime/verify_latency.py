# /// script
# dependencies = ["confluent-kafka==2.10.1"]
# ///
"""Measure AC-R09 from app JSONL append to all four ClickHouse purchase marts.

Run once per profile against a dedicated, already running Compose stack and
fresh Flink job starting at the current raw offset. Use only this probe as
input. Each profile appends current-time purchases, then polls for the first
provisional publication containing the entire batch. All timings are
conservative batch-final observations for individual purchases. Missing marts
at the observation deadline are right-censored.
"""

import argparse
from dataclasses import dataclass, field
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.request import ProxyHandler, build_opener, install_opener
from uuid import uuid4

if __package__:
    from .window_oracle import MINUTE, RawRecord, aggregate, classify
else:
    from window_oracle import MINUTE, RawRecord, aggregate, classify


METRICS = ("events_1m", "revenue_1m", "active_users_5m", "top_products_5m")
WINDOW = 5 * MINUTE
OBSERVATION_S = 15
MAX_SAMPLES = 8


@dataclass
class Sample:
    event_id: str
    source_ms: int
    payload: bytes
    raw: RawRecord | None = None
    query_ms: dict[str, int] = field(default_factory=dict)


def now_ms():
    return time.time_ns() // 1_000_000


def nearest_rank_p95(values):
    ordered = sorted(values)
    if not ordered:
        return None
    rank = (95 * len(ordered) + 99) // 100
    return ordered[rank - 1]


def elapsed(start, end):
    if end < start:
        raise ValueError(f"timestamps out of order: {start} > {end}")
    return end - start


def summarize(samples, requested, last_absent_poll_started_ms):
    rows = []
    stages = ("source_to_kafka_ms", "kafka_to_all_marts_ms", "source_to_all_marts_ms",
              *(f"source_to_{metric}_ms" for metric in METRICS))
    for sample in samples:
        raw = sample.raw
        row = dict(event_id=sample.event_id, source_ms=sample.source_ms,
                   kafka_log_append_ms=None, kafka_offset=None, clickhouse_response_ms={},
                   missing_marts=[metric for metric in METRICS if metric not in sample.query_ms],
                   right_censored_at_ms=None,
                   **dict.fromkeys(stages))
        if raw is None and sample.query_ms:
            raise ValueError("ClickHouse observations require a matching raw Kafka record")
        if raw is not None:
            row.update(kafka_log_append_ms=raw.received_at, kafka_offset=raw.offset,
                       source_to_kafka_ms=elapsed(sample.source_ms, raw.received_at))
            for metric in METRICS:
                if metric in sample.query_ms:
                    response = sample.query_ms[metric]
                    elapsed(raw.received_at, response)
                    row["clickhouse_response_ms"][metric] = response
                    row[f"source_to_{metric}_ms"] = elapsed(sample.source_ms, response)
            if not row["missing_marts"]:
                final_response = max(sample.query_ms[metric] for metric in METRICS)
                row["kafka_to_all_marts_ms"] = elapsed(raw.received_at, final_response)
                row["source_to_all_marts_ms"] = elapsed(sample.source_ms, final_response)
            elif last_absent_poll_started_ms is not None:
                elapsed(raw.received_at, last_absent_poll_started_ms)
                row["right_censored_at_ms"] = last_absent_poll_started_ms
        rows.append(row)

    summaries = {}
    for stage in stages:
        values = [row[stage] for row in rows if row[stage] is not None]
        summaries[stage] = {
            "observed": len(values), "requested": requested,
            "p95_upper_approx_ms": nearest_rank_p95(values) if len(values) == requested else None,
        }
    return rows, summaries


def expected_marts(samples):
    if not samples or any(sample.raw is None for sample in samples):
        raise ValueError("all sampled purchases need matching raw Kafka records")
    decisions = classify(sorted((sample.raw for sample in samples), key=lambda raw: raw.offset))
    if any(item.classification != "accepted" for item in decisions):
        raise ValueError("purchase records did not pass the independent window oracle")
    rows = aggregate(item.accepted for item in decisions)
    expected = {row["metric"]: row for row in rows}
    if len(rows) != len(METRICS) or set(expected) != set(METRICS):
        raise ValueError("expected all four purchase marts")
    return expected


def observe_marts(expected, rows, check_rows):
    """Recognize only the exact revision and contents expected for each mart."""
    observed = {}
    for row in rows:
        metric = row["metric"]
        target = expected.get(metric)
        if (target is None or int(row["window_start"]) != target["window_start"]
                or row["dimension"] != target["dimension"]):
            continue
        if int(row["revision"]) < target["revision"]:
            continue
        if metric in observed:
            raise ValueError(f"duplicate row for {metric}")
        check_rows([target], [row])
        observed[metric] = row
    return observed


def choose_window(current_ms, count, spacing_s):
    """Use the current minute if the profile can finish appending within it."""
    end = (current_ms // MINUTE + 1) * MINUTE
    if end - current_ms < (count - 1) * spacing_s * 1000 + 5000:
        return end, end + MINUTE
    return current_ms, end


def append_purchase(log, run_id, index, purchase_end):
    event_id = sha256(f"{run_id}:{index}".encode()).hexdigest()
    timestamp = now_ms()
    if not purchase_end - MINUTE <= timestamp < purchase_end:
        raise ValueError("source clock moved outside the scheduled purchase window")
    payload = json.dumps(dict(
        event_id=event_id, event_ts=timestamp, original_event_ts=timestamp,
        event_type="purchase", data_origin="replay", user_id=f"{run_id}:{index}",
        user_session=run_id, product_id=1 + index % 3, category_id=1,
        category_code="latency.probe", brand=None, price="3.50",
    ), separators=(",", ":")).encode()
    line = payload + b"\n"
    if log.write(line) != len(line):
        raise OSError("short JSONL write")
    return Sample(event_id, timestamp, payload)


def collect_raw(consumer, sent, append_time_type):
    for _ in range(MAX_SAMPLES + 2):
        message = consumer.poll(0)
        if message is None:
            return
        if message.error():
            raise RuntimeError(str(message.error()))
        payload = message.value()
        sample = sent.get(payload)
        if sample is None or sample.raw is not None or message.partition() != 0:
            raise ValueError(f"unexpected or duplicate raw record at offset {message.offset()}")
        timestamp_type, timestamp = message.timestamp()
        if timestamp_type != append_time_type:
            raise ValueError("raw message lacks Kafka LogAppendTime")
        elapsed(sample.source_ms, timestamp)
        elapsed(timestamp, now_ms())
        sample.raw = RawRecord(payload, message.offset(), timestamp)


def inspect_service(project, service, field):
    prefix = '{{.State.Running}} {{index .Config.Labels "com.docker.compose.project"}} '
    result = subprocess.check_output(
        ["docker", "--host", "unix:///var/run/docker.sock", "inspect", "--type", "container",
         "--format", prefix + field, f"{project}-{service}-1"],
        text=True, timeout=5,
    )
    running, label, value = result.strip().split(" ", 2)
    if running != "true" or label != project:
        raise ValueError(f"{service} must be running in {project}")
    return value


def local_port(project, service, internal):
    field = '{{json (index .NetworkSettings.Ports "' + internal + '")}}'
    bindings = json.loads(inspect_service(project, service, field))
    if not bindings or len(bindings) != 1 or bindings[0]["HostIp"] != "127.0.0.1":
        raise ValueError(f"{service} requires one IPv4 loopback port binding")
    return int(bindings[0]["HostPort"])


def test_stack(project, http_json):
    if local_port(project, "kafka", "9094/tcp") != 19094:
        raise ValueError("expected Kafka on the Compose loopback port 19094")
    if local_port(project, "clickhouse", "8123/tcp") != 18123:
        raise ValueError("expected ClickHouse on the Compose loopback port 18123")
    field = '{{range .Mounts}}{{if eq .Destination "/input"}}{{.Type}} {{.Source}}{{end}}{{end}}'
    mount = inspect_service(project, "fluent-bit", field)
    kind, _, directory = mount.partition(" ")
    path = Path(directory)
    if kind != "bind" or not path.is_absolute() or not path.is_dir():
        raise ValueError("Fluent Bit /input must bind an existing local app log directory")
    port = local_port(project, "jobmanager", "8081/tcp")
    jobs = http_json(f"http://127.0.0.1:{port}/jobs/overview")["jobs"]
    running = [job["name"] for job in jobs if job["state"] == "RUNNING"]
    if running != ["elp realtime events"]:
        raise ValueError("expected one running realtime job in the dedicated Compose project")
    return path


def run_profile(args, log, consumer, verifier, append_time_type, run_id):
    deadline = time.monotonic() + args.timeout
    spacing = {"normal": 0.25, "sparse": 1, "burst": 0}[args.profile]
    start, window_end = choose_window(now_ms(), args.samples, spacing)
    if (start - now_ms()) / 1000 + (args.samples - 1) * spacing + OBSERVATION_S + 4 > args.timeout:
        raise ValueError("timeout cannot cover the scheduled appends and observation")
    while now_ms() < start and time.monotonic() < deadline:
        time.sleep(min(1, max(0, (start - now_ms()) / 1000)))

    samples = []
    sent = {}
    expected = None
    observed = {}
    last_poll = None
    last_poll_started = None
    next_query = 0
    next_write = time.monotonic()
    cutoff = None

    while time.monotonic() < deadline:
        if len(samples) < args.samples and time.monotonic() >= next_write:
            count = args.samples if args.profile == "burst" else 1
            for _ in range(count):
                sample = append_purchase(log, run_id, len(samples), window_end)
                samples.append(sample)
                sent[sample.payload] = sample
            next_write = time.monotonic() + spacing
            if len(samples) == args.samples:
                cutoff = time.monotonic() + OBSERVATION_S

        collect_raw(consumer, sent, append_time_type)
        if cutoff is not None:
            if expected is None and all(sample.raw is not None for sample in samples):
                expected = expected_marts(samples)
            poll_due = min(next_query, cutoff)
            if expected is not None and time.monotonic() >= poll_due:
                query_started = now_ms()
                actual = verifier.query_marts(samples[0].source_ms // WINDOW * WINDOW)
                response = now_ms()
                elapsed(query_started, response)
                if last_poll is not None:
                    elapsed(last_poll, query_started)
                last_poll = response
                last_poll_started = query_started

                for metric, row in observe_marts(expected, actual, verifier.check_rows).items():
                    observed.setdefault(metric, row)
                    for sample in samples:
                        elapsed(sample.raw.received_at, response)
                        sample.query_ms.setdefault(metric, response)
                next_query = time.monotonic() + args.poll_interval
            if (time.monotonic() >= cutoff
                    or all(len(sample.query_ms) == len(METRICS) for sample in samples)):
                break

        time.sleep(min(0.1, max(0, deadline - time.monotonic())))

    rows, summaries = summarize(samples, args.samples, last_poll_started)
    complete = len(samples) == args.samples and all(not row["missing_marts"] for row in rows)
    if complete:
        status = "observed"
    elif cutoff is not None and time.monotonic() >= cutoff and last_poll is not None:
        status = "right_censored"
    else:
        status = "incomplete"
    return {
        "profile": args.profile, "status": status, "run_id": run_id, "log_file": log.name,
        "requested_samples": args.samples, "metrics": METRICS, "purchase_window_end_ms": window_end,
        "visibility": "conservative batch-final provisional visibility",
        "observation_after_last_append_s": OBSERVATION_S,
        "poll_interval_s": args.poll_interval, "last_successful_poll_ms": last_poll,
        "flink_emission_ms": None,
        "flink_emission_reason": "No per-revision emission timestamp is available from Flink metrics.",
        "expected_marts": {} if expected is None else expected,
        "observed_marts": observed,
        "samples": rows, "summary": summaries,
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Run with uv run --no-project realtime/verify_latency.py --profile PROFILE.",
    )
    parser.add_argument("--project", default="elp-rt-latency-local")
    parser.add_argument("--profile", choices=("normal", "sparse", "burst"), required=True)
    parser.add_argument("--samples", type=int, default=5, help="purchase rows per profile, default 5")
    parser.add_argument("--poll-interval", type=float, default=0.5, metavar="SECONDS")
    parser.add_argument("--timeout", type=int, default=45, metavar="SECONDS")
    args = parser.parse_args()
    if not re.fullmatch(r"elp-rt-latency-[a-z0-9]+(?:-[a-z0-9]+)*", args.project):
        parser.error("use a dedicated elp-rt-latency-* Compose project")
    if not 2 <= args.samples <= MAX_SAMPLES:
        parser.error(f"--samples must be between 2 and {MAX_SAMPLES}")
    if not 0.25 <= args.poll_interval <= 2 or not 20 <= args.timeout <= 60:
        parser.error("--poll-interval must be 0.25 to 2 seconds and --timeout 20 to 60 seconds")

    import verify_stream
    from confluent_kafka import TIMESTAMP_LOG_APPEND_TIME

    install_opener(build_opener(ProxyHandler({})))
    try:
        log_dir = test_stack(args.project, verify_stream.http_json)
        run_id = uuid4().hex
        fd = os.open(log_dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            broker = "127.0.0.1:19094"
            offset = verify_stream.broker_watermark(broker, verify_stream.RAW)
            consumer = verify_stream.consumer_at(broker, verify_stream.RAW, offset)
            try:
                with (log_dir / f"latency-{run_id}.jsonl").open("xb", buffering=0) as log:
                    report = run_profile(args, log, consumer, verify_stream, TIMESTAMP_LOG_APPEND_TIME, run_id)
            finally:
                consumer.close()
        finally:
            os.close(fd)
    except (AssertionError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(f"AC-R09 probe error: {error}", file=sys.stderr)
        return 1

    print(json.dumps(report, indent=2))
    return 1 if report["status"] == "incomplete" else 0


if __name__ == "__main__":
    sys.exit(main())

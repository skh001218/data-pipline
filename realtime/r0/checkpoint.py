"""Verify a Flink checkpoint, Kafka replay, and an isolated Iceberg table."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess

from probes import (
    clickhouse_final,
    command,
    container,
    create_clickhouse_table,
    create_topic,
    endpoint,
    json_request,
    produce,
    require,
    run_name,
    wait_for,
)


ENTRY_CLASS = "elp.r0.CheckpointProbe"
FLINK_UID = "9999:9999"
FIRST_BATCH = ["a,1", "b,2"]
REPLAY_BATCH = ["c,3", "d,3", "e,2"]
INITIAL_IDS = ["a", "b"]
EXPECTED_IDS = ["a", "b", "c", "d", "e"]


def install_reader(jobmanager, run, jar):
    target = f"/tmp/{run}"
    with jar.open("rb") as source:
        subprocess.run(
            ["docker", "exec", "-i", "--user", FLINK_UID, jobmanager, "sh", "-ec",
             'umask 077; mkdir "$1"; cat > "$1/probe.jar"', "sh", target],
            stdin=source, timeout=25, check=True,
        )
    return f"{target}/probe.jar"


def read_iceberg(jobmanager, remote_jar, run):
    output = command(
        "docker", "exec", "--user", FLINK_UID, jobmanager, "java", "-Xmx96m",
        "-cp", f"{remote_jar}:/opt/flink/lib/*", ENTRY_CLASS, run, "read",
    )
    marker, = (line.removeprefix("R0_ROWS=") for line in output.splitlines()
               if line.startswith("R0_ROWS="))
    return marker.split(",") if marker else []


def writer_counts(taskmanager, run):
    marker = f"R0_CLICKHOUSE={run}/"
    output = command("docker", "logs", "--tail", "1200", taskmanager)
    return Counter(line.removeprefix(marker) for line in output.splitlines()
                   if line.startswith(marker))


def state(url, expected):
    actual = json_request(url)["state"]
    if actual == expected:
        return True
    if actual in {"FAILED", "FINISHED", "CANCELED", "SUSPENDED"}:
        details = json_request(f"{url}/exceptions")
        raise RuntimeError(f"Flink job is {actual}, expected {expected}: {details}")
    return False


def cancel(url):
    actual = json_request(url)["state"]
    if actual not in {"FAILED", "FINISHED", "CANCELED", "SUSPENDED"}:
        json_request(f"{url}?mode=cancel", method="PATCH", expected=202)
        wait_for("job CANCELED", lambda: state(url, "CANCELED"))


def checkpoint(url, expected_root):
    stats_url = f"{url}/checkpoints"
    trigger = json_request(stats_url, {"checkpointType": "FULL"}, expected=202)["request-id"]

    def completed():
        result = json_request(f"{stats_url}/{trigger}")
        if result["status"]["id"] != "COMPLETED":
            return False
        require(not (result["operation"] or {}).get("failure-cause"), str(result))
        return json_request(stats_url)["latest"].get("completed")

    result = wait_for("completed checkpoint", completed)
    path = result.get("external_path")
    require(path and expected_root in path, f"Unexpected checkpoint path: {result}")
    print(f"Flink checkpoint id={result['id']} path={path}", flush=True)
    return path


def run_probe(jar):
    run = run_name()
    jm, tm = container("jobmanager"), container("taskmanager")
    base = endpoint("jobmanager", 8081)
    require(json_request(f"{base}/overview")["slots-available"] > 0, "No free Flink slot")
    create_topic(run)
    create_clickhouse_table(run)
    remote_jar = install_reader(jm, run, jar)
    upload = command("curl", "--silent", "--show-error", "--fail-with-body",
                     "--max-time", "40", "--form", f"jarfile=@{jar};type=application/java-archive",
                     f"{base}/jars/upload", timeout=45)
    jar_id = Path(json.loads(upload)["filename"]).name
    print(f"Flink probe run={run} topic={run} clickhouse=rt.{run}", flush=True)
    jobs = []

    def submit(restore=None):
        body = {"entryClass": ENTRY_CLASS, "programArgsList": [run]}
        if restore:
            body.update(savepointPath=restore, restoreMode="NO_CLAIM")
        job_id = json_request(f"{base}/jars/{jar_id}/run", body)["jobid"]
        job = f"{base}/jobs/{job_id}"
        jobs.append(job)
        print(f"Flink job={job_id} restore={restore}", flush=True)
        wait_for("job RUNNING", lambda: state(job, "RUNNING"))
        return job

    try:
        first = submit()
        produce(run, FIRST_BATCH)
        wait_for("initial ClickHouse writes",
                 lambda: writer_counts(tm, run) == Counter(a=1, b=1))
        require(clickhouse_final(run) == "2\t2", "Wrong initial ClickHouse result")
        path = checkpoint(first, f"/r0/{run}/checkpoints/")
        wait_for("first Iceberg commit", lambda: read_iceberg(jm, remote_jar, run) == INITIAL_IDS)
        print(f"Iceberg committed before replay ids={INITIAL_IDS}", flush=True)

        produce(run, REPLAY_BATCH)
        wait_for("uncheckpointed ClickHouse writes",
                 lambda: writer_counts(tm, run) == Counter(a=1, b=1, c=1, d=1, e=1))
        before_restart = clickhouse_final(run)
        require(before_restart == "3\t3", f"Wrong pre-restart result: {before_restart!r}")
        cancel(first)
        before_restore = read_iceberg(jm, remote_jar, run)
        require(before_restore == INITIAL_IDS, f"Uncheckpointed rows visible: {before_restore}")
        print(f"Flink first job CANCELED; Iceberg ids={before_restore}; "
              f"ClickHouse FINAL={before_restart!r}", flush=True)

        restored = submit(path)
        replayed = Counter(a=1, b=1, c=2, d=2, e=2)
        wait_for("only uncheckpointed Kafka records replayed",
                 lambda: writer_counts(tm, run) == replayed)
        checkpoint(restored, f"/r0/{run}/checkpoints/")
        wait_for("restored Iceberg commit", lambda: read_iceberg(jm, remote_jar, run) == EXPECTED_IDS)
        cancel(restored)
        final_ids = read_iceberg(jm, remote_jar, run)
        final_result = clickhouse_final(run)
        require(final_ids == EXPECTED_IDS, f"Wrong final Iceberg IDs: {final_ids}")
        require(final_result == before_restart, f"ClickHouse changed after replay: {final_result!r}")
        print(f"Flink→Iceberg PASS ids={final_ids} rows={len(final_ids)} duplicates=0 missing=0",
              flush=True)
        print(f"Flink→ClickHouse PASS attempts={dict(replayed)} FINAL={final_result!r}", flush=True)
    finally:
        for job in reversed(jobs):
            cancel(job)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path, help="Path to the standalone R0 shaded jar")
    run_probe(parser.parse_args().jar.resolve(strict=True))


if __name__ == "__main__":
    main()

"""Local R5 Kafka → Flink → Iceberg → Airflow → silver and ClickHouse probe."""
import argparse
from base64 import b64decode, urlsafe_b64encode
from collections import Counter
from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import time
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from fixtures.realtime_r5 import build_manifest
from fixtures.realtime_r5.checker import evaluate
from ingest.realtime_close_store import CloseStore
from verify_stream import AUDIT, RAW, broker_watermark, consumer_at, http_json, observe, produce, read_messages


def inputs(wall, source_rows=()):
    manifest = build_manifest()
    # Shift all event times to a historical UTC day, preserving day/window
    # boundaries; map future cases relative to the actual Kafka append clock.
    day_ms = 86_400_000
    shift = (wall // day_ms - 8) * day_ms - 1_767_312_000_000
    theoretical = {e['offset']: e['classification'] for e in evaluate(manifest)['decisions']}
    # Mix bounded preserved REES46 rows with defect cases; shift only replay
    # event time so the exact raw bytes sent are still independently checked.
    raw = [json.dumps(dict(row, event_ts=shift + 1_767_312_000_000 - 15_000 + index),
                      separators=(',', ':')).encode() for index, row in enumerate(source_rows)]
    for row in manifest:
        try:
            value = json.loads(row['raw'])
        except ValueError:
            raw.append(row['raw'].encode())
            continue
        if isinstance(value.get('event_ts'), int):
            value['event_ts'] = (wall + 800_000 if theoretical[row['offset']] == 'future'
                                 else value['event_ts'] + shift)
        raw.append(json.dumps(value, separators=(',', ':')).encode())
    return raw


def cli(args, *cmd, check=True):
    result = subprocess.run(['docker', 'exec', '--user', '9999:9999', args.project+'-jobmanager-1', *cmd],
                            capture_output=True, text=True, timeout=35)
    if check and result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return result.stdout


def parse_rows(stdout, marker):
    return json.loads(next(line[len(marker):] for line in stdout.splitlines() if line.startswith(marker)))


def run(args):
    label = subprocess.check_output(['docker', 'inspect', '--format',
                                     '{{ index .Config.Labels "com.docker.compose.project" }}',
                                     args.project+'-jobmanager-1'], text=True, timeout=5).strip()
    if label != args.project:
        raise ValueError('Flink probe does not own the selected Compose project')
    running = http_json(args.flink + '/overview')
    if running['jobs-running'] or running['slots-available'] != 1:
        raise ValueError('probe requires exactly one free Flink slot and no jobs')
    run = 'probe-' + uuid4().hex[:12]
    warehouse = f'file:///opt/flink/rt-state/verification/{run}'
    opts = ['--group', run, '--checkpoint-ms', '2000', '--warehouse', warehouse, '--probe-output-suffix', run]
    admin = AdminClient({'bootstrap.servers': args.broker})
    audit_topic, dlq_topic, avro_topic = topics = [topic+'.'+run for topic in (AUDIT, 'shop.events.dlq', 'shop.events')]
    lower = broker_watermark(args.broker, RAW)
    if lower != 0:
        raise ValueError('probe requires an empty raw topic (use a fresh dedicated Compose project)')
    for active in admin.create_topics([NewTopic(t, 1, 1) for t in topics], request_timeout=8).values():
        active.result(10)
    opts.extend(['--start-offset', str(lower)])
    jid = None
    readers = []

    def submit(*restore):
        output = cli(args, 'flink', 'run', '-d', *restore, '-c', 'elp.realtime.RealtimeJob', args.jar, *opts)
        match = re.search(r'JobID ([0-9a-f]{32})', output)
        if not match:
            raise RuntimeError(f'invalid Flink submission: {output}')
        return match.group(1)

    def api(job, suffix=''):
        return http_json(f'{args.flink}/jobs/{job}{suffix}')

    def cancel(job):
        if job and api(job)['state'] not in ('CANCELED', 'FAILED', 'FINISHED'):
            cli(args, 'flink', 'cancel', job)
            observe(lambda: True if api(job)['state'] == 'CANCELED' else None, timeout=15)

    def inspect(type_, end):
        return cli(args, 'java', '-Xmx96m', '-cp', f'{args.jar}:/opt/flink/lib/*', 'elp.realtime.'+type_,
                   warehouse, str(lower), str(end))

    try:
        jid = submit()
        print(f'Flink job={jid}, isolated Iceberg warehouse={warehouse}', flush=True)
        observe(lambda: api(jid, '/checkpoints')['latest'].get('completed'), timeout=25)
        source_rows = [json.loads(line) for line in args.source_jsonl.read_text().splitlines()] if args.source_jsonl else []
        if args.source_jsonl and not 1 <= len(source_rows) <= 32:
            raise ValueError('expected a bounded replay containing 1–32 preserved source rows')
        records = inputs(time.time_ns() // 1_000_000, source_rows)
        print(f'Input contains {len(source_rows)} preserved source rows plus controlled defect cases.', flush=True)
        end = lower + len(records)
        for topic, offset in ((RAW, lower), (audit_topic, 0), (dlq_topic, 0)):
            readers.append(consumer_at(args.broker, topic, offset))
        producer = Producer({'bootstrap.servers': args.broker, 'enable.idempotence': True})
        produce(producer, records)
        raw_rows = read_messages(readers[0], len(records))
        expected = evaluate([dict(raw=msg.value().decode(), topic=RAW, partition=msg.partition(),
                                  offset=msg.offset(), received_at=msg.timestamp()[1])
                             for msg in raw_rows])
        classifications = sorted((json.loads(msg.value()) for msg in read_messages(readers[1], len(records))),
                                 key=lambda row: row['offset'])
        if classifications != expected['decisions']:
            raise AssertionError((classifications, expected['decisions']))
        flag_by_id = {r['event_id']: (r['late_1m'], r['late_5m']) for r in expected['decisions'] if 'late_1m' in r}
        assert (True, False) in flag_by_id.values(), 'fixture must exercise mixed window eligibility'
        rejected = sorted((json.loads(msg.value()) for msg in read_messages(readers[2], len(expected['dlq']))),
                          key=lambda row: row['offset'])
        if rejected != expected['dlq']:
            raise AssertionError((rejected, expected['dlq']))
        raw_by_offset = {r.offset(): r.value() for r in raw_rows}

        def observed_bronze():
            rows = parse_rows(inspect('BronzeArchive', end), 'BRONZE_ROWS=')
            return rows if len(rows) >= len(expected['bronze_ids']) else None

        bronze = observe(observed_bronze, timeout=25)
        if sorted(r['event_id'] for r in bronze) != sorted(expected['bronze_ids']):
            raise AssertionError('Iceberg bronze contains missing or duplicate event IDs')
        if any(b64decode(r['raw_b64']) != raw_by_offset[r['offset']] for r in bronze):
            raise AssertionError('Iceberg bronze did not preserve raw bytes')
        for row in bronze:
            normalized = json.loads(row['normalized_json'])
            assert (normalized['late_1m'], normalized['late_5m']) == flag_by_id[row['event_id']]
        dlq_archive = parse_rows(inspect('DlqArchive', end), 'DLQ_ARCHIVE=')
        expected_dlq = [dict({k:v for k,v in row.items() if k != 'raw_b64'},
                             raw_sha256=sha256(b64decode(row['raw_b64'])).hexdigest()) for row in rejected]
        assert dlq_archive == expected_dlq
        print(f'Iceberg bronze: {len(bronze)} IDs and original bytes match; Kafka/Iceberg DLQ={len(rejected)}', flush=True)
        cancel(jid)
        # The most recent periodic checkpoint may change while cancel is in
        # flight; Flink may delete the previous checkpoint even with retain on cancel.
        checkpoint = api(jid, '/checkpoints')['latest']['completed']['external_path']
        cli(args, 'test', '-f', checkpoint.removeprefix('file:') + '/_metadata')
        jid = submit('-s', checkpoint)
        observe(lambda: api(jid, '/checkpoints')['latest'].get('completed'), timeout=25)
        after = observed_bronze()
        if after != bronze:
            raise AssertionError('bronze changed after checkpoint recovery')
        print(f'Iceberg checkpoint restore: {checkpoint}; exact rows unchanged', flush=True)
        cancel(jid)
        jid = None
        verify_close(args, bronze, expected)
    finally:
        for reader in readers:
            reader.close()
        cancel(jid)


def _cache_snapshot(args):
    from redis import Redis

    container = args.project+'-redis-1'
    binding = subprocess.check_output(['docker', 'port', container, '6379/tcp'], text=True, timeout=5).strip()
    owner = subprocess.check_output(['docker', 'inspect', '--format',
                                    '{{ index .Config.Labels "com.docker.compose.project" }}', container],
                                    text=True, timeout=5).strip()
    if binding != '127.0.0.1:16379' or owner != args.project:
        raise ValueError('Redis loopback binding does not belong to the probe')
    with Redis(host='127.0.0.1', port=16379, socket_connect_timeout=3, socket_timeout=3,
               decode_responses=True) as client:
        return {key: json.loads(client.hget(key, 'row')) for key in client.scan_iter(match='rt:latest:*')}


def _check_cache(previous, actual, final_rows):
    def position(row):
        return int(row['window_start']), int(row['revision'])

    keys = set()
    desired = previous.copy()
    for row in final_rows:
        suffix = urlsafe_b64encode(row['dimension'].encode()).decode().rstrip('=')
        key = 'rt:latest:' + row['metric'] + (':' + suffix if suffix else '')
        keys.add(key)
        if key not in desired or position(row) > position(desired[key]):
            desired[key] = dict(row, result=json.dumps(row['result']))
    normal = lambda snapshot: {key: dict(row, result=json.loads(row['result'])) for key, row in snapshot.items()}
    assert normal(desired) == normal(actual), (desired, actual)
    return sum(key in previous and previous[key]['status'] == 'provisional' and desired[key]['status'] == 'final'
               and position(previous[key])[0] == position(desired[key])[0] for key in keys)


def verify_close(args, bronze, expected):
    import pyarrow.parquet as parquet

    store = CloseStore(args.clickhouse, user='rt_local')
    epoch = date(1970, 1, 1)
    dag_dir = args.state_dir / 'dags'
    dag_dir.mkdir(mode=0o700)
    dag_file = dag_dir / 'batch_daily_close_dag.py'
    dag_file.write_bytes(Path(__file__).with_name(dag_file.name).read_bytes())
    airflow_env = dict(os.environ, AIRFLOW_HOME=str(args.airflow_home),
                       AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f'sqlite:///{args.airflow_home}/airflow.db',
                       AIRFLOW__CORE__LOAD_EXAMPLES='False', AIRFLOW__CORE__DAGS_FOLDER=str(dag_dir),
                       ELP_R5_CLOSE_ROOT=str(args.state_dir),
                       ELP_R5_VERIFY_LOCAL_REDIS='1' if args.verify_final_cache else '0',
                       PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))
    previous_cache = _cache_snapshot(args) if args.verify_final_cache else {}
    all_finals = []
    silver_ids = Counter()
    days = sorted({epoch + timedelta(days=r['event_ts']//86_400_000) for r in bronze})
    for day in days:
        selected = [json.loads(r['normalized_json']) | {'classification': r['classification']}
                    for r in bronze if r['event_ts']//86_400_000 == (day-epoch).days]
        with (args.state_dir / f'{day}.bronze.json').open('x', encoding='utf-8') as export:
            json.dump(selected, export)
        when = f'{day + timedelta(days=1)}T01:00:00+00:00'
        cmd = [str(args.airflow), 'dags', 'test', 'batch_daily_close', when, '-f', str(dag_file)]

        def run_dag(label):
            path = args.state_dir / f'{day}.{label}.airflow.log'
            with path.open('x') as log:
                subprocess.run(cmd, env=airflow_env, stdout=log, stderr=subprocess.STDOUT,
                               check=True, timeout=90)
            if not any('DagRun Finished: dag_id=batch_daily_close' in line and 'state=success' in line
                       for line in path.read_text().splitlines()):
                raise AssertionError(f'no successful Airflow DAG run in {path}')

        run_dag('first')
        report = args.state_dir / f'{day}.differences.json'
        silver = args.state_dir / f'{day}.silver.parquet'
        counts = Counter(parquet.ParquetFile(silver).read(columns=['event_id'])['event_id'].to_pylist())
        assert counts == Counter(r['event_id'] for r in selected)
        silver_ids.update(counts)
        first_silver_hash = sha256(silver.read_bytes()).hexdigest()
        first_report = report.read_bytes()
        first_final = store.read_day(day)
        all_finals.extend(first_final)
        comparable = ('metric', 'window_start', 'window_end', 'dimension', 'result', 'status')
        sliced = [r for r in expected['final'] if r['window_start']//86_400_000 == (day-epoch).days]
        project = lambda rows: sorted([{k:r[k] for k in comparable} for r in rows],
                                      key=lambda r:(r['metric'],r['window_start'],r['dimension']))
        if project(first_final) != project(sliced):
            raise AssertionError('close output did not match independent final oracle')
        run_dag('retry')
        assert store.read_day(day) == first_final and report.read_bytes() == first_report
        assert sha256(silver.read_bytes()).hexdigest() == first_silver_hash
        differences = json.loads(first_report)['differences']
        expected_diff = [r for r in expected['differences'] if r['window_start']//86_400_000 == (day-epoch).days]
        keys = (*comparable[:4], 'provisional', 'final', 'late_ids')
        diff_key = lambda row: tuple(row[k] for k in comparable[:4])
        assert sorted([{k: r[k] for k in keys} for r in differences], key=diff_key) == sorted(
            [{k: r[k] for k in keys} for r in expected_diff], key=diff_key)
        print(f'Airflow close {day}: silver={sum(counts.values())}, final={len(first_final)}, '
              f'late differences={len(differences)}; retry unchanged', flush=True)
    assert silver_ids == Counter(expected['bronze_ids'])
    if args.verify_final_cache:
        final_cache = _cache_snapshot(args)
        promoted = _check_cache(previous_cache, final_cache, all_finals)
        assert promoted, 'the probe did not exercise an actual provisional-to-final cache update'
        assert len(days) >= 2 and any(row['window_start']//86_400_000 == (days[-1]-epoch).days
                                      for row in final_cache.values())
        # Re-run the oldest date after a later date has advanced the latest cache.
        when = f'{days[0] + timedelta(days=1)}T01:00:00+00:00'
        with (args.state_dir / f'{days[0]}.older-retry.airflow.log').open('x') as log:
            subprocess.run([str(args.airflow), 'dags', 'test', 'batch_daily_close', when, '-f', str(dag_file)],
                           env=airflow_env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=90)
        assert _cache_snapshot(args) == final_cache
        print(f'R5 Redis final PASS: {promoted} same-window promotions; older date retry did not regress latest values.',
              flush=True)
    print(f'AC-B14 PASS: {sum(silver_ids.values())} physical silver event IDs, zero missing or duplicate.', flush=True)
    print('AC-R08 PASS: ClickHouse final values and full late difference report match the independent oracle.', flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project', required=True)
    p.add_argument('--flink', default='http://127.0.0.1:28082')
    p.add_argument('--broker', default='127.0.0.1:19094')
    p.add_argument('--clickhouse', default='http://127.0.0.1:18123')
    p.add_argument('--jar', default='/jobs/target/realtime-0.1.0.jar')
    p.add_argument('--state-dir', required=True, type=Path, help='new directory for immutable local close evidence')
    p.add_argument('--airflow', required=True, type=Path)
    p.add_argument('--airflow-home', required=True, type=Path)
    p.add_argument('--b5-lock-helper', required=True, type=Path)
    p.add_argument('--source-jsonl', type=Path, help='bounded REES46 replay mixed with controlled defects')
    p.add_argument('--verify-final-cache', action='store_true')
    args = p.parse_args()
    if (not re.fullmatch('elp-rt-r56-[a-z0-9-]+', args.project) or args.broker != '127.0.0.1:19094'
            or args.flink != 'http://127.0.0.1:28082' or args.clickhouse != 'http://127.0.0.1:18123'):
        p.error('requires the dedicated R56 loopback stack with standard ports')
    args.state_dir = args.state_dir.absolute()
    args.airflow_home = args.airflow_home.absolute()
    candidate = args.b5_lock_helper.read_bytes()
    if sha256(candidate).hexdigest() != '683611233b5c5cd9f6cd1cd9e3425854dda6453b660e20e229036e3c288df651':
        p.error('B5 lock helper does not match the handoff hash')
    args.state_dir.mkdir(mode=0o700)
    (args.state_dir / 'refresh_overlap.py').write_bytes(candidate)
    run(args)


if __name__ == '__main__':
    main()

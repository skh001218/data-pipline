"""Run the isolated Kafka/Flink/ClickHouse R2–R4 acceptance fixture."""

import argparse
from base64 import urlsafe_b64encode
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import time
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from window_oracle import RawRecord, aggregate, classify

RAW = 'shop.events.raw'
AUDIT = 'shop.events.classified'
FAULTS = ('baseline', 'before-write', 'after-write', 'after-checkpoint')


def observe(fn, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = fn()
        if val is not None:
            return val
        time.sleep(.15)
    raise TimeoutError(f'observation expired: {fn.__name__}')


def http_json(url):
    with urlopen(url, timeout=3) as response:
        return json.load(response)


def compatible_upgrade(registry):
    path = registry + '/subjects/shop.events-value/versions'
    original = json.loads(http_json(path + '/1')['schema'])
    compatible = dict(original, fields=[*original['fields'], {'name': 'probe_optional', 'type': 'string', 'default': ''}])
    rejected = dict(original, fields=[f for f in original['fields'] if f['name'] != 'event_id'])

    def register(schema):
        request = Request(path, data=json.dumps({'schema': json.dumps(schema)}).encode(),
                          headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'})
        with urlopen(request, timeout=5) as response:
            return json.load(response)['id']

    schema_id = register(compatible)
    try:
        register(rejected)
    except HTTPError as exc:
        if exc.code != 409:
            raise
    else:
        raise AssertionError('Registry allowed removal of required event_id')
    print(f'  actual Registry subject accepted defaulted addition (id={schema_id}) and rejected required removal (409)', flush=True)
    return compatible


def broker_watermark(broker, topic):
    with_consumer = Consumer({'bootstrap.servers': broker, 'group.id': 'probe-watermark-' + uuid4().hex})
    try:
        return with_consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=5)[1]
    finally:
        with_consumer.close()


def consumer_at(broker, topic, offset):
    consumer = Consumer({'bootstrap.servers': broker, 'group.id': 'probe-read-' + uuid4().hex,
                         'isolation.level': 'read_committed', 'enable.auto.commit': False})
    consumer.assign([TopicPartition(topic, 0, offset)])
    return consumer


def read_messages(consumer, count):
    records = []
    deadline = time.monotonic() + 35
    while len(records) < count and time.monotonic() < deadline:
        msg = consumer.poll(.3)
        if msg is not None:
            if msg.error():
                raise RuntimeError(str(msg.error()))
            records.append(msg)
    if len(records) != count:
        raise AssertionError(f'expected {count} committed records, received {len(records)}')
    if consumer.poll(.75) is not None:
        raise AssertionError('unexpected additional Kafka output')
    return records


def produce(producer, records):
    errors = []

    def delivered(error, _record):
        errors.append(error)

    for record in records:
        producer.produce(RAW, value=record, partition=0, on_delivery=delivered)
    if producer.flush(10) or len(errors) != len(records) or any(error is not None for error in errors):
        raise AssertionError('test input lacks successful Kafka delivery')


def fixture(run, base, wall, source=()):
    def event(n, t, kind='view', user='same', item=1, price='3.50'):
        return json.dumps(dict(event_id=sha256(f'{run}:{n}'.encode()).hexdigest(), event_ts=t,
                               original_event_ts=t, event_type=kind, user_id=user, user_session='probe',
                               product_id=item, category_id=7, category_code='test.category', brand=None,
                               price=price, data_origin='replay')).encode()
    purchase = event(1, base + 2_000, 'purchase', item=11)
    real_sample = [json.dumps(dict(row, event_ts=base+1_000+index*100)).encode()
                   for index, row in enumerate(source)]
    return [*real_sample, event(0, base+1_000), purchase, event(2, base+3_000, 'purchase', item=12, price='999.00'), purchase,
            event(11, base+4_100, 'purchase', item=13), event(12, base+4_200, 'purchase', item=13),
            b'{broken-json', event(5, wall+600_000), event(6, base+215_000),
            # Watermark is past the 1m deadline but not the 5m deadline for ID 7.
            event(7, base+4_000, 'purchase', user='other', item=11), event(8, base+470_000),
            event(9, base+5_000), event(10, base+410_000)], event(4, base+411_000)


def clickhouse(query):
    req = Request('http://127.0.0.1:18123/?' + urlencode({'user': 'rt_local'}), data=query.encode())
    with urlopen(req, timeout=3) as response:
        return [json.loads(line) for line in response]


def query_marts(base, *, span=300_000):
    return clickhouse('SELECT * FROM rt.window_revisions FINAL '
                      f'WHERE window_start >= {base} AND window_start < {base + span} '
                      'ORDER BY metric, window_start, dimension FORMAT JSONEachRow')


def check_cache(project, snapshots):
    newest = {}
    for row in sorted(snapshots, key=lambda row: int(row['window_start'])):
        newest[row['metric'], row['dimension']] = row
    for row in newest.values():
        suffix = urlsafe_b64encode(row['dimension'].encode()).decode().rstrip('=')
        key = 'rt:latest:' + row['metric'] + (':' + suffix if suffix else '')
        value = subprocess.check_output(['docker', 'exec', f'{project}-redis-1', 'redis-cli', '--raw',
                                         'HGET', key, 'row'], text=True, timeout=5)
        cached = json.loads(value)
        window = int(cached['window_start'])
        if (window, int(cached['revision'])) < (int(row['window_start']), int(row['revision'])):
            raise AssertionError(f'Redis served an older revision for {key}')
        matches = [item for item in clickhouse('SELECT * FROM rt.window_revisions FINAL '
                                              f'WHERE window_start={window} FORMAT JSONEachRow')
                   if (item['metric'], item['dimension']) == (row['metric'], row['dimension'])]
        check_rows(matches, [cached])


def measure_closed_window_latency(producer, audit, avro, valid_record):
    from recovery_assertions import QueryTarget, queryable_latency

    template = json.loads(valid_record)
    started = time.time_ns() // 1_000_000
    window = started // 60_000 * 60_000
    t = dict(template, event_id=sha256(uuid4().bytes).hexdigest(), event_type='view', event_ts=started)
    produce(producer, [json.dumps(t).encode()])
    audited = json.loads(read_messages(audit, 1)[0].value())
    if audited['classification'] != 'accepted' or audited['event_id'] != t['event_id']:
        raise AssertionError('wall-clock latency sample was not accepted')
    read_messages(avro, 1)
    target_offset = audited['offset']
    # Historical baseline only: the next event deliberately advances the watermark.
    # For first provisional visibility without a follow-up event use verify_latency.py.
    ready = window + 90_000
    delay = max(0, (ready - time.time_ns() // 1_000_000) / 1000)
    time.sleep(delay)
    now = time.time_ns() // 1_000_000
    g = dict(t, event_id=sha256(uuid4().bytes).hexdigest(), event_ts=now)
    # Advance watermark using a real wall-clock event, not a synthetic future timestamp.
    produce(producer, [json.dumps(g).encode()])

    observations = []
    def queried():
        rows = clickhouse('SELECT * FROM rt.window_revisions FINAL '
                          f"WHERE metric='events_1m' AND dimension='view' AND window_start={window} FORMAT JSONEachRow")
        observations.append((time.time_ns() // 1_000_000, rows))
        return rows if any(int(row['revision']) >= target_offset for row in rows) else None

    observe(queried, timeout=10)
    result = queryable_latency({'wall-clock-view': QueryTarget(started, ('events_1m', window, 'view'), target_offset)}, observations)
    print(f'  AC-R09: event-to-ClickHouse query latency {result["samples_ms"]}; one sample, not a production p95', flush=True)


def check_rows(expected, actual):
    def normalized(rows):
        return sorted((row['metric'], int(row['window_start']), row['dimension'], int(row['window_end']),
                       int(row['revision']), json.loads(row['result']), row['status'], int(row['updated_at']),
                       row['job_version']) for row in rows)
    # Every case is compared to its exact offsets/append times, not just a row count.
    if normalized(expected) != normalized(actual):
        raise AssertionError(f'marts differ from oracle: expected={expected!r}, actual={actual!r}')


def run_case(args, index, point):
    run = f'probe-{uuid4().hex[:12]}'
    wall = time.time_ns() // 1_000_000
    # Use non-overlapping, deterministic five-minute boundaries without deleting test data.
    # Keep replay event time distinct from wall time so future checks remain meaningful.
    base = wall // 300_000 * 300_000 - (90 - index * 5) * 300_000 - int(run[-3:], 16) * 1_200_000
    broker = args.broker
    output_topics = {topic: f'{topic}.{run}' for topic in (AUDIT, 'shop.events.dlq', 'shop.events')}
    admin = AdminClient({'bootstrap.servers': broker})
    pending = admin.create_topics([NewTopic(topic, 1, 1) for topic in output_topics.values()], request_timeout=8)
    for future in pending.values():
        future.result(10)
    offsets = {RAW: broker_watermark(broker, RAW)}
    raw = consumer_at(broker, RAW, offsets[RAW])
    output = consumer_at(broker, output_topics[AUDIT], 0)
    dlq = consumer_at(broker, output_topics['shop.events.dlq'], 0)
    avro = consumer_at(broker, output_topics['shop.events'], 0)
    producer = Producer({'bootstrap.servers': broker, 'enable.idempotence': True})
    warehouse = f'file:///opt/flink/rt-state/verification/{run}/warehouse'
    command = ['docker', 'exec', '--user', '9999:9999', f'{args.project}-jobmanager-1', 'flink', 'run', '-d', '-c',
               'elp.realtime.RealtimeJob', args.jar, '--group', run, '--checkpoint-ms', '2000',
               '--start-offset', str(offsets[RAW]), '--warehouse', warehouse, '--probe-output-suffix', run]
    if point != 'baseline':
        command += ['--fault-mode', point, '--probe-run', run]
    jid = None
    try:
        start = subprocess.run(command, capture_output=True, text=True, timeout=40)
        match = re.search(r'JobID ([0-9a-f]{32})', start.stdout)
        if start.returncode or match is None:
            raise RuntimeError(f'Flink submission failed ({start.returncode}): {start.stderr}\n{start.stdout}')
        jid = match.group(1)
        print(f'{point}: Flink {jid}', flush=True)
        jobs = args.flink + '/jobs/' + jid
        observe(lambda: True if http_json(jobs + '/checkpoints')['counts']['completed'] else None)
        reader_schema = compatible_upgrade(args.registry) if point == 'baseline' else None
        records, repair = fixture(run, base, wall, args.source_rows)
        sent_ms = time.time_ns() // 1_000_000
        produce(producer, records)
        input_messages = read_messages(raw, len(records))
        input_rows = [RawRecord(msg.value(), msg.offset(), msg.timestamp()[1]) for msg in input_messages]
        decisions = classify(input_rows)
        result = [json.loads(msg.value()) for msg in read_messages(output, len(records))]
        actual_audit = sorted(result, key=lambda row: row['offset'])
        expected_audit = [d.audit() for d in decisions]
        if actual_audit != expected_audit:
            raise AssertionError(f'audit differs: actual={actual_audit!r}, expected={expected_audit!r}')
        mixed_id = sha256(f'{run}:7'.encode()).hexdigest()
        mixed = next(row for row in actual_audit if row['event_id'] == mixed_id)
        assert (mixed['late_1m'], mixed['late_5m']) == (True, False), mixed
        rejected = [json.loads(msg.value()) for msg in read_messages(dlq, 2)]
        from base64 import b64decode, b64encode
        chosen = {record.offset: record.payload for record in input_rows}
        if {x['classification'] for x in rejected} != {'malformed', 'future'} or any(
                not x['reason'] or x['topic'] != RAW or x['partition'] != 0
                or b64decode(x['raw_b64']) != chosen[x['offset']] for x in rejected):
            raise AssertionError('DLQ lost original bytes, position or reason')
        def archived():
            inspected = subprocess.run(['docker', 'exec', '--user', '9999:9999', f'{args.project}-jobmanager-1',
                                        'java', '-Xmx96m', '-cp', f'{args.jar}:/opt/flink/lib/*',
                                        'elp.realtime.DlqArchive', warehouse,
                                        str(offsets[RAW]), str(offsets[RAW] + len(records))], check=True,
                                       capture_output=True, text=True, timeout=18)
            marker = next(line for line in inspected.stdout.splitlines() if line.startswith('DLQ_ARCHIVE='))
            recovered = json.loads(marker.split('=', 1)[1])
            return recovered if recovered else None
        durable_dlq = observe(archived, timeout=25)
        expected_dlq = sorted((dict({k: v for k, v in row.items() if k != 'raw_b64'},
                                   raw_sha256=sha256(b64decode(row['raw_b64'])).hexdigest()) for row in rejected),
                              key=lambda row: row['offset'])
        if durable_dlq != expected_dlq:
            raise AssertionError(f'Iceberg DLQ differs from Kafka DLQ: {durable_dlq!r}')
        span = 600_000 if args.include_open_windows else 300_000
        retained = [d.retained for d in decisions if d.retained is not None]
        expected_marts = aggregate(event for event in retained if event.event_ts < base + span)

        def ready_marts():
            rows = query_marts(base, span=span)
            revisions = {(r['metric'], int(r['window_start']), r['dimension']): int(r['revision']) for r in rows}
            return rows if all(revisions.get((r['metric'], r['window_start'], r['dimension']), -1)
                               >= r['revision'] for r in expected_marts) else None

        actual = observe(ready_marts, timeout=12)
        checked_ms = time.time_ns() // 1_000_000
        check_rows(expected_marts, actual)
        check_cache(args.project, actual)
        top = next(r for r in actual if r['metric'] == 'top_products_5m' and int(r['window_start']) == base)
        ranks = [r for r in json.loads(top['result'])['products'] if r['product_id'] in (11, 12, 13)]
        assert [(r['product_id'], r['purchase_count']) for r in ranks] == [(11, 2), (13, 2), (12, 1)]
        print(f'  D29 mixed ID={mixed_id}: 1m late, 5m accepted; D30 count/tie ranks={ranks}', flush=True)
        if point != 'baseline':
            marker = f'/opt/flink/rt-state/probes/{run}-{point}'
            evidence = subprocess.run(['docker', 'exec', f'{args.project}-jobmanager-1', 'cat', marker],
                                      check=True, capture_output=True, text=True, timeout=10).stdout.strip()
            observe(lambda: True if http_json(jobs)['state'] == 'RUNNING' else None)
            exceptions = http_json(jobs + '/exceptions')
            if f'intentional recovery probe: {point}' not in json.dumps(exceptions):
                raise AssertionError('Flink API did not record the injected failure')
            print(f'  observed fault: {evidence}', flush=True)
        expected_avro = {d.event_id for d in decisions if d.retained is not None and not d.retained.late_5m}
        encoded = read_messages(avro, len(expected_avro))
        import io
        import struct
        from fastavro import schemaless_reader
        event_ids = set()
        for msg in encoded:
            payload = msg.value()
            magic, schema_id = struct.unpack('>BI', payload[:5])
            if magic != 0:
                raise AssertionError('invalid Confluent framing')
            writer = json.loads(http_json(f'{args.registry}/schemas/ids/{schema_id}')['schema'])
            row = schemaless_reader(io.BytesIO(payload[5:]), writer, reader_schema)
            if reader_schema and row.get('probe_optional') != '':
                raise AssertionError('compatible Avro reader did not apply the registered field default')
            if 'user_id' in row or 'user_session' in row or msg.key().decode() != row['user_key']:
                raise AssertionError('identifiers were not protected')
            event_ids.add(row['event_id'])
        if len(encoded) != len(event_ids) or event_ids != expected_avro:
            raise AssertionError('accepted Avro IDs differ')
        if point == 'baseline':
            from dlq_reprocess import reprocess
            envelope = next(x for x in rejected if x['classification'] == 'malformed')
            envelope['raw_b64'] = b64encode(repair).decode()
            lines = [json.dumps(envelope).encode()]
            for _ in range(2):
                counts = reprocess(lines, lambda: producer, report=print)
                if counts.restored != 1 or counts.failed:
                    raise AssertionError(f'DLQ replay failed: {counts}')
            repair_audit = sorted((json.loads(msg.value()) for msg in read_messages(output, 2)), key=lambda row: row['offset'])
            if [r['classification'] for r in repair_audit] != ['accepted', 'duplicate']:
                raise AssertionError(f'DLQ repair was lost or duplicated: {repair_audit}')
            if len(read_messages(avro, 1)) != 1:
                raise AssertionError('DLQ recovery did not produce exactly one normalized record')
            if args.measure_latency:
                measure_closed_window_latency(producer, output, avro, repair)
        print(f'  audit={dict(Counter(d.classification for d in decisions))} marts={len(actual)} '
              f'burst_to_verified_query_ms={checked_ms-sent_ms} '
              f'historical_fixture_event_to_verified_query_ms={checked_ms-(base+1_000)}', flush=True)
        return [(r['metric'], int(r['window_start'])-base, r['dimension'], json.loads(r['result'])) for r in actual]
    finally:
        for c in (raw, output, dlq, avro):
            c.close()
        if jid:
            print(f'  stopping probe job {jid}', flush=True)
            if http_json(f'{args.flink}/jobs/{jid}')['state'] not in ('FAILED', 'FINISHED', 'CANCELED'):
                subprocess.run(['docker', 'exec', '--user', '9999:9999', f'{args.project}-jobmanager-1', 'flink', 'cancel', jid],
                               check=True, timeout=30, capture_output=True, text=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', required=True)
    parser.add_argument('--broker', default='127.0.0.1:19094')
    parser.add_argument('--flink', default='http://127.0.0.1:28082')
    parser.add_argument('--registry', default='http://127.0.0.1:28081')
    parser.add_argument('--jar', default='/jobs/target/realtime-0.1.0.jar')
    parser.add_argument('--baseline-only', action='store_true')
    parser.add_argument('--measure-latency', action='store_true', help='historical closed-window control (not first provisional visibility)')
    parser.add_argument('--include-open-windows', action='store_true', help='also require populated windows that never cross their event-time closing watermark')
    parser.add_argument('--source-jsonl', type=Path, help='mix up to 32 real app-log rows into every fault fixture')
    args = parser.parse_args()
    if (not re.fullmatch('elp-rt-[a-z0-9-]+', args.project) or not args.broker.startswith('127.0.0.1:')
            or any(not url.startswith('http://127.0.0.1:') for url in (args.flink, args.registry))):
        parser.error('requires a dedicated elp-rt-* test project and local ports')
    prefix = subprocess.check_output(['docker', 'inspect', '--format', '{{ index .Config.Labels "com.docker.compose.project" }}',
                                      f'{args.project}-jobmanager-1'], text=True, timeout=5).strip()
    if prefix != args.project or http_json(args.flink + '/overview')['jobs-running']:
        parser.error('requires the dedicated Compose project with no running jobs')
    args.source_rows = []
    if args.source_jsonl:
        from itertools import islice
        with args.source_jsonl.open('rb') as lines:
            args.source_rows = [json.loads(line) for line in islice(lines, 32)]
        if not args.source_rows or any(row.get('data_origin') != 'replay' for row in args.source_rows):
            parser.error('--source-jsonl must be a nonempty REES46 replay')
        print(f'Mixing {len(args.source_rows)} replayed REES46 rows into the fault fixture', flush=True)
    reference = run_case(args, 0, 'baseline')
    if not args.baseline_only:
        for index, point in enumerate(FAULTS[1:], 1):
            if run_case(args, index, point) != reference:
                raise AssertionError(f'{point}: recovered marts differ from no-fault result')
        print('RECOVERY PASS: all three Flink restart results match the no-fault replay')


if __name__ == '__main__':
    main()

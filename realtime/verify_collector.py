"""AC-R01: compare actual REES46 line bytes to broker records across collector restart."""

import argparse
from collections import Counter
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from ingest.realtime_replay import replay, sample_rows


def consume_until(consumer, expected, deadline):
    actual = Counter()
    while time.monotonic() < deadline:
        msg = consumer.poll(0.25)
        if msg is None:
            if actual == expected:
                return sum(actual.values())
            continue
        if msg.error():
            raise RuntimeError(str(msg.error()))
        actual[msg.value()] += 1
        if actual[msg.value()] > expected[msg.value()]:
            raise AssertionError(f'unexpected or duplicated raw record at offset {msg.offset()}')
    raise AssertionError(f'timed out with {sum((expected - actual).values())} missing raw records')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    parser.add_argument('--project', required=True)
    parser.add_argument('--broker', default='127.0.0.1:19094')
    parser.add_argument('--abrupt', action='store_true', help='SIGKILL Fluent Bit with the ack endpoint stopped')
    args = parser.parse_args()
    if not args.project.startswith('elp-rt-') or not args.broker.startswith('127.0.0.1:'):
        parser.error('requires an isolated elp-rt-* Compose project and loopback broker')
    from confluent_kafka import Consumer, TopicPartition

    log_dir = Path(os.environ['RT_LOG_DIR'])
    if not log_dir.is_dir():
        parser.error('RT_LOG_DIR must name the existing isolated log bind mount')
    config = Path(__file__).with_name('compose.yaml')
    compose = ['docker', 'compose', '-p', args.project, '-f', str(config)]
    def docker(*parts):
        return subprocess.run(compose + list(parts), check=True, timeout=40, capture_output=True, text=True).stdout

    rows = sample_rows(args.archive, 64)
    if len(rows) != 64:
        raise ValueError('archive does not contain 64 sample rows')
    run = uuid4().hex
    c = Consumer({'bootstrap.servers': args.broker, 'group.id': 'elp-collector-' + run,
                  'enable.auto.commit': False, 'auto.offset.reset': 'error'})
    try:
        topic = TopicPartition('shop.events.raw', 0)
        _, beginning = c.get_watermark_offsets(topic, timeout=10)
        c.assign([TopicPartition(topic.topic, topic.partition, beginning)])
        a, b = (log_dir / f'{run}-{i}.jsonl' for i in (1, 2))
        replay(rows[:32], a, speed=120, duration=15)
        actual_a = consume_until(c, Counter(a.read_bytes().splitlines()), time.monotonic() + 20)
        if args.abrupt:
            docker('stop', '--timeout', '5', 'collector-ack')
            try:
                replay(rows[32:], b, speed=120, duration=15)
                deadline = time.monotonic() + 12
                while 'failed to flush chunk' not in docker('logs', '--no-color', '--since', '35s', 'fluent-bit'):
                    if time.monotonic() >= deadline:
                        raise AssertionError('no queued disk chunk observed while the endpoint was stopped')
                    time.sleep(.25)
                _, during = c.get_watermark_offsets(topic, timeout=10)
                if during != beginning + 32:
                    raise AssertionError('unacknowledged batch unexpectedly reached Kafka')
                docker('kill', '--signal', 'SIGKILL', 'fluent-bit')
            finally:
                docker('start', 'collector-ack', 'fluent-bit')
        else:
            docker('restart', '--timeout', '30', 'fluent-bit')
            replay(rows[32:], b, speed=120, duration=15)
        actual_b = consume_until(c, Counter(b.read_bytes().splitlines()), time.monotonic() + 20)
        _, end = c.get_watermark_offsets(topic, timeout=10)
        if end - beginning != 64:
            raise AssertionError(f'expected 64 broker offsets, observed {end - beginning}')
        print(f'AC-R01 PASS (abrupt={args.abrupt}): before restart {actual_a}/32; after restart {actual_b}/32; raw Kafka offsets [{beginning}, {end})')
    finally:
        c.close()


if __name__ == '__main__':
    main()

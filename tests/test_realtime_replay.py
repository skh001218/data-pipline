"""Offline checks for the R1 replay file and its raw Kafka collector wiring."""

import csv
import hashlib
import io
import json
from pathlib import Path
from zipfile import ZipFile

import pytest

from ingest.realtime_replay import replay, sample_rows


HEADER = (
    'event_time', 'event_type', 'product_id', 'category_id', 'category_code',
    'brand', 'price', 'user_id', 'user_session',
)
ROW = (
    '2019-10-01 00:00:00 UTC', 'view', '123', '9007199254740993',
    '', '', '1234567890.10', '0007', 'session',
)
WIRE_KEYS = {
    'event_id', 'original_event_ts', 'event_ts', 'event_type', 'user_id',
    'user_session', 'product_id', 'category_id', 'category_code', 'brand',
    'price', 'data_origin',
}


def write_archive(path, rows, *, header=HEADER, extra_member=False):
    content = io.StringIO(newline='')
    writer = csv.writer(content)
    writer.writerow(header)
    writer.writerows(rows)
    with ZipFile(path, 'w') as archive:
        archive.writestr('2019-Oct.csv', content.getvalue())
        if extra_member:
            archive.writestr('second.csv', content.getvalue())
    return path


def test_replay_jsonl_contract_order_pacing_and_source_identity(tmp_path):
    archive = write_archive(tmp_path / 'source.zip', [
        ('2019-10-01 00:00:01 UTC', 'purchase', *ROW[2:]),
        (*ROW[:4], 'electronics.audio', '한글\n브랜드', *ROW[6:]),
        (ROW[0], 'cart', *ROW[2:]),
        ('2019-10-01 00:00:03 UTC', 'remove_from_cart', *ROW[2:]),
        ('2019-10-01 00:00:02 UTC', 'cart', *ROW[2:]),
    ])
    output = tmp_path / 'events.jsonl'
    rows = sample_rows(archive, 4)
    archive_sha = hashlib.sha256(archive.read_bytes()).hexdigest()
    expected_ids = [
        hashlib.sha256(f'{archive_sha}:{number}'.encode()).hexdigest()
        for number in (2, 3, 1, 4)
    ]
    assert [row['event_id'] for row in rows] == expected_ids
    assert [row['event_id'] for row in sample_rows(archive, 100)] == [
        *expected_ids[:3], hashlib.sha256(f'{archive_sha}:5'.encode()).hexdigest(),
        expected_ids[3],
    ]

    now = 0.0
    delays = []
    visible_lines = []

    def advance_clock(delay):
        nonlocal now
        visible_lines.append(output.read_bytes().count(b'\n'))
        delays.append(delay)
        now += delay

    assert replay(
        rows, output, speed=3, duration=1, now_ns=lambda: 1_800_000_000_000_999_999,
        monotonic=lambda: now, sleep=advance_clock,
    ) == 4
    assert visible_lines == [2, 3]
    assert delays == pytest.approx([0.333333, 0.666667])
    data = output.read_bytes()
    assert data.count(b'\n') == 4 and data.endswith(b'\n')
    events = [json.loads(line) for line in data.splitlines()]
    assert [event['original_event_ts'] for event in events] == [
        1_569_888_000_000, 1_569_888_000_000, 1_569_888_001_000, 1_569_888_003_000,
    ]
    assert [event['event_ts'] for event in events] == [
        1_800_000_000_000, 1_800_000_000_000, 1_800_000_000_334, 1_800_000_001_000,
    ]
    assert [event['event_type'] for event in events] == ['view', 'cart', 'purchase', 'remove_from_cart']
    assert [event['event_id'] for event in events] == expected_ids
    for event in events:
        assert event.keys() == WIRE_KEYS
        assert event['data_origin'] == 'replay'
        assert event['price'] == '1234567890.10'
        assert (event['user_id'], event['user_session']) == ('0007', 'session')
        assert (event['product_id'], event['category_id']) == (123, 9_007_199_254_740_993)
    assert (events[0]['category_code'], events[0]['brand']) == ('electronics.audio', '한글\n브랜드')
    assert (events[1]['category_code'], events[1]['brand']) == (None, None)

    with pytest.raises(FileExistsError):
        replay(rows, output, speed=60, duration=1)
    assert output.read_bytes() == data


def test_duration_cap_is_checked_before_creating_output(tmp_path):
    archive = write_archive(tmp_path / 'source.zip', [ROW, ('2019-10-01 00:00:02 UTC', *ROW[1:])])
    output = tmp_path / 'events.jsonl'
    with pytest.raises(ValueError, match='exceeds bounded duration'):
        replay(sample_rows(archive, 2), output, speed=1, duration=1)
    assert not output.exists()


@pytest.mark.parametrize('limit', [0, 100_001, True, 1.5])
def test_sample_limit_rejected_before_opening_archive(tmp_path, limit):
    with pytest.raises(ValueError, match='sample limit'):
        sample_rows(tmp_path / 'missing.zip', limit)


@pytest.mark.parametrize(
    ('rows', 'options', 'error'),
    [
        ([], {}, 'empty replay sample'),
        ([ROW], {'header': HEADER[:-1]}, 'unexpected REES46 CSV header'),
        ([ROW], {'extra_member': True}, 'expected one CSV member'),
        ([ROW[:-1]], {}, 'invalid CSV width at record 1'),
        ([(*ROW[:6], 'NaN', *ROW[7:])], {}, 'invalid REES46 event at record 1'),
        ([(*ROW[:6], '1.001', *ROW[7:])], {}, 'invalid REES46 event at record 1'),
    ],
)
def test_invalid_samples_fail_with_context(tmp_path, rows, options, error):
    archive = write_archive(tmp_path / 'source.zip', rows, **options)
    with pytest.raises(ValueError, match=error):
        sample_rows(archive, 1)


def test_collector_keeps_input_as_raw_kafka_value():
    config = Path(__file__).resolve().parents[1] / 'realtime' / 'fluent-bit.conf'
    sections = {}
    for line in config.read_text(encoding='utf-8').splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        if line.startswith('['):
            section = sections.setdefault(line[1:-1].lower(), {})
        else:
            key, value = line.split(maxsplit=1)
            section[key.lower()] = value
    tail, delivery = sections['input'], sections['output']
    assert tail['name'] == 'tail' and tail['path'].endswith('/*.jsonl')
    assert 'parser' not in tail and 'multiline.parser' not in tail
    assert tail['skip_empty_lines'].lower() == 'off'
    assert tail['tag'] == delivery['match']
    assert delivery['name'] == 'http' and delivery['host'] == 'collector-ack'
    assert delivery['format'] == 'msgpack' and delivery['retry_limit'] == 'no_limits'
    assert tail['storage.type'] == 'filesystem' and tail['db'].startswith('/state/')

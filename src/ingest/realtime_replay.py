"""Write a bounded REES46 CSV archive sample as paced application JSON Lines."""

import argparse
import csv
import hashlib
import io
import json
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zipfile import ZipFile

from ingest.identity import source_event_id
from ingest.stream_replay import replay_event_us

_HEADER = ('event_time', 'event_type', 'product_id', 'category_id', 'category_code',
           'brand', 'price', 'user_id', 'user_session')
_TYPES = {'view', 'cart', 'remove_from_cart', 'purchase'}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def sample_rows(path: Path, limit: int):
    """Read the first logical CSV records and return them in event-time order."""
    if type(limit) is not int or not 1 <= limit <= 100_000:
        raise ValueError('sample limit must be between 1 and 100000')
    # Hash and read the same open archive; logical record numbers exclude the header.
    with path.open('rb') as raw:
        digest = hashlib.file_digest(raw, 'sha256').hexdigest()
        raw.seek(0)
        with ZipFile(raw) as archive:
            members = [item for item in archive.infolist() if not item.is_dir()]
            if len(members) != 1:
                raise ValueError('expected one CSV member in REES46 archive')
            with archive.open(members[0]) as blob, io.TextIOWrapper(blob, encoding='utf-8', newline='') as handle:
                reader = csv.reader(handle, strict=True)
                if tuple(next(reader, ())) != _HEADER:
                    raise ValueError('unexpected REES46 CSV header')
                rows = []
                for number, values in enumerate(reader, 1):
                    if len(values) != len(_HEADER):
                        raise ValueError(f'invalid CSV width at record {number}')
                    row = dict(zip(_HEADER, values, strict=True))
                    rows.append(_event(row, digest, number))
                    if number == limit:
                        break
    if not rows:
        raise ValueError('empty replay sample')
    # Sort only the selected sample, not the entire archive. Equal timestamps
    # retain the original logical order and IDs do not depend on playback speed.
    return sorted(rows, key=lambda row: row['original_event_ts'])


def _event(row, digest, number):
    at = datetime.strptime(row['event_time'], '%Y-%m-%d %H:%M:%S UTC').replace(tzinfo=UTC)
    try:
        original_price = Decimal(row['price'])
        price = original_price.quantize(Decimal('0.01'))
    except InvalidOperation as exc:
        raise ValueError(f'invalid price at record {number}') from exc
    if (not price.is_finite() or abs(price) >= 10**10 or price != original_price
            or row['event_type'] not in _TYPES or not row['user_id'] or not row['user_session']):
        raise ValueError(f'invalid REES46 event at record {number}')
    ids = {key: int(row[key]) for key in ('product_id', 'category_id')}
    if any(not 0 <= value < 2**63 for value in ids.values()):
        raise ValueError(f'invalid numeric ID at record {number}')
    return {
        'event_id': source_event_id(digest, number),
        'original_event_ts': (at - _EPOCH) // timedelta(milliseconds=1),
        'event_type': row['event_type'],
        'user_id': row['user_id'],
        'user_session': row['user_session'],
        **ids,
        'category_code': row['category_code'] or None,
        'brand': row['brand'] or None,
        'price': format(price, 'f'),
        'data_origin': 'replay',
    }


def replay(rows, output: Path, *, speed: int, duration: int, now_ns=time.time_ns,
           monotonic=time.monotonic, sleep=time.sleep):
    """Write a fresh JSONL file, pacing the sorted sample with a monotonic clock."""
    if type(speed) is not int or speed < 1 or type(duration) is not int or not 1 <= duration <= 120:
        raise ValueError('speed must be positive and duration must be 1–120 seconds')
    if not rows:
        raise ValueError('empty replay sample')
    first = rows[0]['original_event_ts']
    origin_us = now_ns() // 1000
    targets = [
        replay_event_us(T0_us=origin_us, t0_us=first * 1000,
                        original_us=row['original_event_ts'] * 1000, num=speed, den=1)
        for row in rows
    ]
    if max(targets) - origin_us > duration * 1_000_000:
        raise ValueError('replay exceeds bounded duration; use a faster speed or a smaller sample')
    start = monotonic()
    # Exclusive creation protects existing log files. Line buffering exposes each record to Tail.
    with output.open('x', encoding='utf-8', newline='\n', buffering=1) as handle:
        for target, row in zip(targets, rows, strict=True):
            delay = start + (target - origin_us) / 1_000_000 - monotonic()
            if delay > 0:
                sleep(delay)
            handle.write(json.dumps(dict(row, event_ts=target // 1000), separators=(',', ':')) + '\n')
    return len(targets)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--limit', type=int, required=True)
    parser.add_argument('--speed', type=int, default=60)
    parser.add_argument('--duration', type=int, default=30)
    args = parser.parse_args()
    if args.output.suffix != '.jsonl':
        parser.error('output filename must end with .jsonl')
    rows = sample_rows(args.archive, args.limit)
    count = replay(rows, args.output, speed=args.speed, duration=args.duration)
    print(f'wrote {count} events')


if __name__ == '__main__':
    main()

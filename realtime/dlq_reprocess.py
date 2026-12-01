"""Replay edited DLQ JSON Lines into shop.events.raw.

To repair a record, replace raw_b64 with the standard Base64 of the complete
corrected raw bytes. Keep the original topic, partition and offset. Preserve
event_id in the corrected payload so the stream job can deduplicate it.

An identical payload at the same source position is counted as a duplicate
within one input file. Conflicting payloads at one position, invalid envelopes
and oversized payloads reject the entire file before publishing. Different
source positions and separate invocations are deduplicated by the stream job's
event_id policy. A Kafka acknowledgment counts as restored to the raw topic.
Failed includes records blocked by input validation and records without a
confirmed delivery. Replay stops when delivery is uncertain.
"""

import argparse
import base64
import json
import sys
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from pathlib import Path

RAW_TOPIC = "shop.events.raw"
DEFAULT_BOOTSTRAP = "127.0.0.1:19094"
# Reserve space under Kafka's default 1,000,000-byte producer request limit.
DEFAULT_MAX_RAW_BYTES = 999_000
DELIVERY_TIMEOUT_SECONDS = 10


@dataclass
class ReplayCounts:
    restored: int = 0
    failed: int = 0
    duplicates: int = 0


def _unique_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("duplicate JSON field")
        fields[key] = value
    return fields


def _invalid_constant(_value):
    raise ValueError("invalid JSON constant")


def _decode(line: bytes, max_raw_bytes: int) -> tuple[tuple[str, int, int], bytes]:
    record = json.loads(
        line.decode("utf-8"), object_pairs_hook=_unique_fields, parse_constant=_invalid_constant
    )
    if not isinstance(record, dict):
        raise ValueError("expected a DLQ JSON object")
    topic, partition, offset = (record.get(field) for field in ("topic", "partition", "offset"))
    if (
        not isinstance(topic, str) or not topic.strip()
        or type(partition) is not int or not 0 <= partition < 2**31
        or type(offset) is not int or not 0 <= offset < 2**63
    ):
        raise ValueError("invalid original Kafka topic, partition or offset")
    encoded = record.get("raw_b64")
    if not isinstance(encoded, str):
        raise ValueError("raw_b64 must be a Base64 string")
    if len(encoded) > 4 * ((max_raw_bytes + 2) // 3):
        raise ValueError(f"raw payload exceeds {max_raw_bytes} bytes")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except ValueError as exc:
        raise ValueError("invalid raw_b64") from exc
    if base64.b64encode(raw).decode("ascii") != encoded:
        raise ValueError("raw_b64 must use canonical Base64")
    if len(raw) > max_raw_bytes:
        raise ValueError(f"raw payload exceeds {max_raw_bytes} bytes")
    return (topic, partition, offset), raw


def reprocess(
    lines: Iterable[bytes],
    make_producer: Callable,
    *,
    max_raw_bytes: int = DEFAULT_MAX_RAW_BYTES,
    report: Callable[[str], None],
) -> ReplayCounts:
    """Validate the full file, then count each unique position by delivery result."""
    if max_raw_bytes < 1:
        raise ValueError("max_raw_bytes must be positive")
    counts = ReplayCounts()
    records = {}
    for number, line in enumerate(lines, 1):
        try:
            position, raw = _decode(line, max_raw_bytes)
            if position in records:
                if records[position] != raw:
                    raise ValueError(f"conflicting payload for original position {position!r}")
                counts.duplicates += 1
            else:
                records[position] = raw
        except (ValueError, RecursionError) as exc:
            counts.failed += 1
            report(f"line {number}: {exc}")
    if counts.failed:
        counts.failed += len(records)
        report("input validation failed; no records were published")
        return counts
    if not records:
        return counts

    try:
        producer = make_producer()
    except Exception as exc:
        counts.failed = len(records)
        report(f"could not initialize Kafka producer: {exc}")
        return counts

    for index, (position, raw) in enumerate(records.items()):
        delivery = []

        def on_delivery(error, _message, result=delivery):
            result.append(error)

        try:
            producer.produce(RAW_TOPIC, value=raw, on_delivery=on_delivery)
            pending = producer.flush(DELIVERY_TIMEOUT_SECONDS + 2)
            if pending != 0 or len(delivery) != 1:
                raise RuntimeError("Kafka delivery was not confirmed")
        except Exception as exc:
            counts.failed += len(records) - index
            report(f"{position!r}: replay stopped: {exc}")
            break
        if delivery[0] is None:
            counts.restored += 1
        else:
            counts.failed += 1
            report(f"{position!r}: Kafka delivery failed: {delivery[0]}")
    return counts


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("input", type=Path, help="DLQ envelopes in JSON Lines format")
    parser.add_argument("--bootstrap-server", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--max-raw-bytes", type=int, default=DEFAULT_MAX_RAW_BYTES)
    args = parser.parse_args(argv)
    if args.max_raw_bytes < 1:
        parser.error("--max-raw-bytes must be positive")

    def make_producer():
        from confluent_kafka import Producer

        return Producer({
            "bootstrap.servers": args.bootstrap_server,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": DELIVERY_TIMEOUT_SECONDS * 1000,
            "message.max.bytes": args.max_raw_bytes + 1000,
        })

    def report(message):
        print(message, file=sys.stderr)

    try:
        with args.input.open("rb") as lines:
            counts = reprocess(lines, make_producer, max_raw_bytes=args.max_raw_bytes, report=report)
    except OSError as exc:
        report(f"could not read DLQ input: {exc}")
        return 1
    print(json.dumps(asdict(counts)))
    return int(counts.failed > 0)


if __name__ == "__main__":
    raise SystemExit(main())

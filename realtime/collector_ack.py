"""Acknowledge Fluent Bit's durable chunk only after Kafka acknowledges every line."""

from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from typing import cast

RAW_TOPIC = 'shop.events.raw'
MAX_LINE_BYTES = 999_000
MAX_REQUEST_BYTES = 8 * 1024 * 1024


def decode_chunk(data: bytes) -> list[bytes]:
    from msgpack import Unpacker

    # Fluent Bit emits a sequence of [timestamp or metadata, map] records.
    # Keep string payloads as bytes so non-UTF-8 lines still reach the DLQ.
    records = Unpacker(raw=True, max_buffer_size=MAX_REQUEST_BYTES)
    records.feed(data)
    payloads = []
    completed = 0
    for record in records:
        if (not isinstance(record, list) or len(record) != 2 or not isinstance(record[1], dict)
                or not isinstance(record[1].get(b'log'), bytes)):
            raise ValueError('missing raw log string')
        raw = record[1][b'log']
        if len(raw) > MAX_LINE_BYTES:
            raise ValueError('raw line exceeds Kafka input size limit')
        payloads.append(raw)
        completed = records.tell()
    if not payloads or completed != len(data):
        raise ValueError('empty or incomplete Fluent Bit MessagePack chunk')
    return payloads


def publish_chunk(producer, payloads: list[bytes]) -> bool:
    deliveries = []

    def delivered(error, _message):
        deliveries.append(error)

    try:
        for raw in payloads:
            producer.produce(RAW_TOPIC, value=raw, partition=0, on_delivery=delivered)
            producer.poll(0)
    except BufferError:
        # A partial send must retry the whole durable chunk. Flink deduplicates event IDs.
        producer.flush(9)
        return False
    return (producer.flush(9) == 0 and len(deliveries) == len(payloads)
            and all(error is None for error in deliveries))


class KafkaHttpServer(HTTPServer):
    def __init__(self, producer):
        self.producer = producer
        super().__init__(('0.0.0.0', 8080), Handler)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Never log payloads or arbitrary request data.
        pass

    def reply(self, code):
        self.send_response(code)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_GET(self):
        self.reply(200 if self.path == '/healthz' else 404)

    def do_POST(self):
        if self.path != '/chunks':
            return self.reply(404)
        self.connection.settimeout(3)
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= MAX_REQUEST_BYTES:
                raise ValueError('invalid request size')
            chunk = self.rfile.read(size)
            if len(chunk) != size:
                raise ValueError('short Fluent Bit request')
            payloads = decode_chunk(chunk)
        except (ValueError, OSError, RecursionError):
            # 503 retains the input for diagnosis and retry instead of letting the collector discard it.
            print('collector chunk rejected; verify raw line and HTTP limits', flush=True)
            return self.reply(503)
        try:
            confirmed = publish_chunk(cast(KafkaHttpServer, self.server).producer, payloads)
        except Exception:
            confirmed = False
        if not confirmed:
            print('Kafka delivery unconfirmed; Fluent Bit must retry the chunk', flush=True)
        return self.reply(200 if confirmed else 503)


def main():
    from confluent_kafka import Producer

    producer = Producer({'bootstrap.servers': os.environ.get('KAFKA_BROKER', 'kafka:9092'),
                         'enable.idempotence': True, 'acks': 'all', 'message.timeout.ms': 8_000,
                         'socket.timeout.ms': 5_000, 'queue.buffering.max.kbytes': 8192})
    with KafkaHttpServer(producer) as server:
        server.serve_forever(poll_interval=.25)


if __name__ == '__main__':
    main()

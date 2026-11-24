"""Read one exclusive replay end offset through a caller-injected Kafka JVM.

This observation does not establish producer termination or a PASS verdict.
The controller supplies this function as capture_end after sender close succeeds.
No JVM, clock, configuration source or connection is created at import time.
"""

import re

from ingest.stream_producer import _INT_MAX, _LONG_MAX, _integer


def capture_replay_end(jvm, *, bootstrap_servers, run_generation,
                       request_timeout_ms, api_timeout_ms, capture_timeout_ms,
                       close_timeout_ms, captured_by, clock_us) -> dict:
    """Observe partition zero once; close only the Admin created by this call.

    Native SDK execution requires separate caller authorization. All time and
    SDK access are injected; validation precedes Properties, Admin and clock use.
    """
    if not isinstance(bootstrap_servers, str):
        raise ValueError("invalid bootstrap_servers")
    match = re.fullmatch(r"127\.0\.0\.1:([0-9]{1,5})", bootstrap_servers)
    if match is None or not 1 <= int(match[1]) <= 65535:
        raise ValueError("bootstrap_servers must be a single explicit loopback")
    if (not isinstance(run_generation, str)
            or re.fullmatch(r"[A-Za-z0-9_-]+", run_generation) is None):
        raise ValueError("invalid run_generation")
    topic = "shop.events.replay." + run_generation
    if len(topic) > 249:
        raise ValueError("topic exceeds Kafka name limit")
    _integer(request_timeout_ms, 1, _INT_MAX, "request_timeout_ms")
    _integer(api_timeout_ms, 1, _INT_MAX, "api_timeout_ms")
    _integer(capture_timeout_ms, 1, _LONG_MAX, "capture_timeout_ms")
    _integer(close_timeout_ms, 1, _LONG_MAX, "close_timeout_ms")
    if api_timeout_ms < request_timeout_ms:
        raise ValueError("api_timeout_ms must cover request_timeout_ms")
    if not isinstance(captured_by, str) or not captured_by:
        raise ValueError("captured_by must be a nonempty string")
    if not callable(clock_us):
        raise ValueError("clock_us must be callable")

    properties = jvm.java.util.Properties()
    for name, value in {
        "bootstrap.servers": bootstrap_servers,
        "request.timeout.ms": str(request_timeout_ms),
        "default.api.timeout.ms": str(api_timeout_ms),
        "retries": "0",
    }.items():
        properties.setProperty(name, value)
    admin_api = jvm.org.apache.kafka.clients.admin
    admin = admin_api.AdminClient.create(properties)
    primary_error = None
    try:
        tp = jvm.org.apache.kafka.common.TopicPartition(topic, 0)
        offsets = jvm.java.util.HashMap()
        offsets.put(tp, admin_api.OffsetSpec.latest())
        observed = admin.listOffsets(offsets).all().get(
            capture_timeout_ms, jvm.java.util.concurrent.TimeUnit.MILLISECONDS)
        _integer(observed.size(), 1, 1, "end observation map size")
        info = observed.get(tp)
        if info is None:
            raise ValueError("end observation missing requested topic partition")
        end_offset = info.offset()
        _integer(end_offset, 0, _LONG_MAX, "end_offset_exclusive")
        captured_at = clock_us()
        _integer(captured_at, 0, _LONG_MAX, "captured_at_us")
        return dict(end_offset_exclusive=end_offset, captured_by=captured_by,
                    captured_at_us=captured_at)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        # A close failure blocks end recording, but cannot replace a primary error.
        try:
            admin.close(jvm.java.time.Duration.ofMillis(close_timeout_ms))
        except BaseException:
            if primary_error is None:
                raise

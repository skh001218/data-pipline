"""Connect normal finite interval replay to a caller-owned producer journal.

All clocks, identities, SDK access and end observations are supplied by callers.
A completed journal records observations; it does not certify a PASS verdict.
"""

import copy
import re

from ingest.stream_manifest import create_producer_manifest, read_producer_manifest
from ingest.stream_producer import _INT_MAX, _LONG_MAX, _integer, send_prepared_replay
from ingest.stream_schedule import iter_interval_replay


_PRODUCER_KEYS = frozenset((
    "bootstrap_servers", "request_timeout_ms", "delivery_timeout_ms",
    "ack_timeout_ms", "close_timeout_ms",
))
_END_KEYS = frozenset(("end_offset_exclusive", "captured_by", "captured_at_us"))


def run_interval_producer(jvm, *, manifest_path, header, manifest_rows,
                          selected_events, rows, replay_batch_id,
                          attempt_metadata, wait_until_us, clock_us,
                          producer_options, capture_end):
    """Persist metadata before sending; capture end only after sender success.

    Sender success includes its producer.close returning normally. This is the
    sole basis for producer_stopped=True, not an independent broker observation.
    Exceptions propagate without retries or an inferred end; the existing writer
    context manager closes our journal without replacing a primary exception.
    """
    header = copy.deepcopy(header)
    if (type(header) is not dict or header.get("mode") != "interval"
            or type(header.get("fault_config")) is not dict
            or header["fault_config"] != {}):
        raise ValueError("only normal interval replay is supported")
    if type(producer_options) is not dict or producer_options.keys() != _PRODUCER_KEYS:
        raise ValueError("producer_options must contain exactly the required keys")
    if not callable(capture_end):
        raise ValueError("capture_end must be callable")
    # Reject common sender configuration before creating any durable journal.
    options = producer_options.copy()
    servers = options["bootstrap_servers"]
    if not isinstance(servers, str):
        raise ValueError("invalid bootstrap_servers")
    match = re.fullmatch(r"127\.0\.0\.1:([0-9]{1,5})", servers)
    if match is None or not 1 <= int(match[1]) <= 65535:
        raise ValueError("bootstrap_servers must be a single explicit loopback")
    for name in ("request_timeout_ms", "delivery_timeout_ms"):
        _integer(options[name], 1, _INT_MAX, name)
    for name in ("ack_timeout_ms", "close_timeout_ms"):
        _integer(options[name], 1, _LONG_MAX, name)
    if options["delivery_timeout_ms"] < options["request_timeout_ms"]:
        raise ValueError("delivery_timeout_ms must cover request_timeout_ms")

    prepared = iter_interval_replay(
        rows, run_generation=header["run_generation"], T0_us=header["T0_us"],
        t0_us=header["t0_us"], num=header["num"], den=header["den"],
        replay_batch_id=replay_batch_id, wait_until_us=wait_until_us,
        clock_us=clock_us)
    with create_producer_manifest(
            manifest_path, header=header, manifest_rows=manifest_rows,
            selected_events=selected_events, attempt_metadata=attempt_metadata) as writer:
        sender_summary = send_prepared_replay(
            jvm, run_generation=header["run_generation"],
            start_offset=header["start_offset"], records=prepared,
            on_event=writer.on_event, **options)
        observed = capture_end()
        if type(observed) is not dict or observed.keys() != _END_KEYS:
            raise ValueError("capture_end must return the exact end observation dict")
        writer.record_end(**observed, producer_stopped=True)
    manifest_summary = read_producer_manifest(manifest_path)
    return dict(sender=sender_summary, manifest=manifest_summary)

"""Compare the mart rows and query observations collected by the R4 runner.

Use ClickHouse FINAL query rows with metric included (the named views omit it).
The caller owns fault injection, polling, and timestamps from a common UTC clock.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
import json


FAULT_POINTS = (
    "before_checkpoint",
    "after_sink_before_checkpoint",
    "after_checkpoint",
)
LATENCY_TARGET_MS = 10_000

MartKey = tuple[str, int, str]
MartRow = Mapping[str, object]


@dataclass(frozen=True)
class QueryTarget:
    event_ts_ms: int
    key: MartKey
    revision: int


def _uint(value: object) -> int:
    # ClickHouse JSON quotes UInt64 values by default.
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError("expected a UInt64")
    return value


def _key(row: MartRow) -> MartKey:
    metric, dimension = row["metric"], row["dimension"]
    if not isinstance(metric, str) or not isinstance(dimension, str):
        raise ValueError("metric and dimension must be strings")
    return metric, _uint(row["window_start"]), dimension


def _unique_rows(
    label: str, rows: Iterable[MartRow]
) -> dict[MartKey, MartRow]:
    indexed = {}
    for row in rows:
        key = _key(row)
        if key in indexed:
            raise AssertionError(f"{label}: duplicate mart key {key!r}")
        indexed[key] = row
    return indexed


def _payload(row: MartRow) -> tuple:
    result = row["result"]
    if not isinstance(result, str):
        raise ValueError("result must be a JSON string")
    return (
        _uint(row["window_end"]),
        _uint(row["revision"]),
        _json_value(json.loads(result, parse_float=Decimal)),
        row["status"],
        _uint(row["updated_at"]),
        row["job_version"],
    )


def _json_value(value: object) -> tuple:
    # Preserve decimal precision and types while ignoring object member order.
    if isinstance(value, dict):
        return dict, {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return list, tuple(map(_json_value, value))
    if isinstance(value, float):
        raise ValueError("non-finite JSON number")
    return type(value), value


def assert_recovery(
    baseline: Iterable[MartRow], recovered: Mapping[str, Iterable[MartRow]]
) -> dict[str, int]:
    """Check all three recovery snapshots against a nonempty baseline.

    Replay the same Kafka records across cases to preserve offsets and received_at.
    """
    if set(recovered) != set(FAULT_POINTS):
        raise AssertionError(f"expected recovery observations for {FAULT_POINTS!r}")
    expected = {
        key: _payload(row)
        for key, row in _unique_rows("baseline", baseline).items()
    }
    if not expected:
        raise AssertionError("baseline has no observed mart rows")

    counts = {"baseline": len(expected)}
    for point in FAULT_POINTS:
        actual = _unique_rows(point, recovered[point])
        missing, extra = expected.keys() - actual.keys(), actual.keys() - expected.keys()
        changed = [
            key for key in expected.keys() & actual.keys()
            if expected[key] != _payload(actual[key])
        ]
        if missing or extra or changed:
            raise AssertionError(
                f"{point}: missing={sorted(missing)!r}, extra={sorted(extra)!r}, "
                f"changed={sorted(changed)!r}"
            )
        counts[point] = len(actual)
    return counts


def queryable_latency(
    targets: Mapping[str, QueryTarget],
    polls: Iterable[tuple[int, Iterable[MartRow]]],
) -> dict:
    """Measure event-to-query latency from completed polls in timestamp order.

    Use replayed event_ts, the mart key, and the minimum revision that includes
    the event. Each supplied poll contains rows returned by a successful query
    and its completion time in epoch ms. Poll resolution bounds the estimate.
    """
    if not targets:
        raise AssertionError("no latency targets")
    pending = {}
    for sample_id, target in targets.items():
        event_ts = _uint(target.event_ts_ms)
        revision = _uint(target.revision)
        pending.setdefault(target.key, {})[sample_id] = (event_ts, revision)

    latency = {}
    last_poll = 0
    for query_ts, rows in polls:
        query_ts = _uint(query_ts)
        if query_ts < last_poll:
            raise ValueError("query observations must be in timestamp order")
        last_poll = query_ts
        for key, row in _unique_rows(f"query at {query_ts}", rows).items():
            if key not in pending:
                continue
            observed_revision = _uint(row["revision"])
            samples = pending[key]
            for sample_id, (event_ts, revision) in tuple(samples.items()):
                if observed_revision >= revision:
                    if query_ts < event_ts:
                        raise AssertionError(f"{sample_id}: query observed before event")
                    latency[sample_id] = query_ts - event_ts
                    del samples[sample_id]
            if not samples:
                del pending[key]
        if not pending:
            break

    if pending:
        missing = sorted(sample_id for samples in pending.values() for sample_id in samples)
        raise AssertionError(f"query visibility missing for {missing!r}")

    ordered = sorted(latency.values())
    rank = (95 * len(ordered) + 99) // 100
    p95 = ordered[rank - 1]
    return {
        "samples_ms": latency,
        "p95_ms": p95,
        "max_ms": ordered[-1],
        "meets_target": p95 <= LATENCY_TARGET_MS,
    }


def compare_queryable_latency(
    runs: Mapping[
        str, tuple[Mapping[str, QueryTarget], Iterable[tuple[int, Iterable[MartRow]]]]
    ],
) -> dict[str, dict]:
    """Report sampled latency and p95 change for each observed recovery run."""
    if set(runs) != {"baseline", *FAULT_POINTS}:
        raise AssertionError("expected latency observations for baseline and all fault points")
    baseline_targets, baseline_polls = runs["baseline"]
    baseline = queryable_latency(baseline_targets, baseline_polls)
    results = {"baseline": baseline}
    for point in FAULT_POINTS:
        targets, polls = runs[point]
        if targets.keys() != baseline_targets.keys():
            raise AssertionError(f"{point}: latency sample IDs differ from baseline")
        result = queryable_latency(targets, polls)
        result["p95_delta_ms"] = result["p95_ms"] - baseline["p95_ms"]
        results[point] = result
    return results

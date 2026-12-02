"""Calculate and reconcile one UTC event date from normalized R4 bronze rows."""

import json
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Protocol

MINUTE_MS = 60_000
DAY_MS = 1_440 * MINUTE_MS
WINDOW_MS = {
    "events_1m": MINUTE_MS,
    "revenue_1m": MINUTE_MS,
    "active_users_5m": 5 * MINUTE_MS,
    "top_products_5m": 5 * MINUTE_MS,
}
EVENT_TYPES = {"view", "cart", "remove_from_cart", "purchase"}
EPOCH = date(1970, 1, 1)
# R4 uses a nonnegative Kafka Long offset as its revision. Reserve the upper
# half of ClickHouse UInt64 so final rows win even for unchanged windows.
FINAL_REVISION_BIT = 1 << 63
JOB_VERSION = "batch-daily-close-v1"

Row = dict[str, object]
Key = tuple[str, int, str]
# Bounds refer to event_ts for bronze and window_start for provisional rows.
ReadRows = Callable[[int, int], Iterable[Mapping[str, object]]]


@dataclass(frozen=True)
class DailyClose:
    day: date
    silver_rows: tuple[Row, ...]
    final_rows: tuple[Row, ...]
    differences: tuple[Row, ...]


class ProvisionalStore(Protocol):
    """Read a preserved baseline and publish ClickHouse JSONEachRow records."""

    def read_provisional(self, start_ms: int, end_ms: int) -> Iterable[Mapping[str, object]]:
        """Return the immutable latest provisional row per key before first publication.

        Persist the snapshot outside the replacing table so it remains readable
        after final rows win and ClickHouse merges discard the provisional rows.
        """
        ...

    def write_final(self, day: date, rows: tuple[Row, ...]) -> None:
        """Publish these rows without modifying the saved baseline or the input rows.

        Treat (metric, window_start, dimension, revision) as the retry identity.
        A retry after a partial write or lost acknowledgement replays identical
        rows. A logical read uses FINAL (one winner per mart key). Serialize
        closes per day against a frozen bronze snapshot and reject conflicting
        publications for that day, including changed payloads at equal revisions.
        """
        ...


class ReconciliationError(ValueError):
    """The observed provisional snapshot disagrees with accepted bronze rows."""


def _day_bounds(day: date) -> tuple[int, int]:
    if type(day) is not date or day < EPOCH:
        raise ValueError("day must be a UTC calendar date on or after 1970-01-01")
    start = (day - EPOCH).days * DAY_MS
    return start, start + DAY_MS


def _encode(result: object) -> str:
    return json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _nonnegative_long(row: Mapping[str, object], field: str) -> int:
    value = row.get(field)
    if type(value) is not int or not 0 <= value < FINAL_REVISION_BIT:
        raise ValueError(f"bronze {field} must be a nonnegative signed 64-bit integer")
    return value


@dataclass(frozen=True)
class _Event:
    event_id: str
    event_ts: int
    event_type: str
    user_key: str
    product_id: int
    category_top: str
    cents: int
    received_at: int
    offset: int
    late_1m: bool
    late_5m: bool

    def is_late(self, width_ms: int) -> bool:
        return self.late_1m if width_ms == MINUTE_MS else self.late_5m


def _event(row: Mapping[str, object], start: int, end: int) -> _Event:
    identifier = row.get("event_id")
    if not isinstance(identifier, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", identifier):
        raise ValueError("bronze event_id must be 64 hexadecimal characters")
    timestamp = _nonnegative_long(row, "event_ts")
    if not start <= timestamp < end:
        raise ValueError(f"bronze event {identifier} is outside the requested UTC date")
    classification = row.get("classification")
    if classification not in ("accepted", "late"):
        raise ValueError(f"invalid bronze classification for event {identifier}")
    if ("late_1m" in row) != ("late_5m" in row):
        raise ValueError(f"bronze late_1m and late_5m must be present together for event {identifier}")
    # Historical bronze has one verdict that applies to both widths.
    legacy_late = classification == "late"
    late_1m = row.get("late_1m", legacy_late)
    late_5m = row.get("late_5m", legacy_late)
    if type(late_1m) is not bool or type(late_5m) is not bool:
        raise ValueError(f"bronze late_1m and late_5m must be booleans for event {identifier}")
    if late_1m != legacy_late:
        raise ValueError(f"bronze classification disagrees with late_1m for event {identifier}")
    if late_5m and not late_1m:
        raise ValueError(f"bronze late_5m requires late_1m for event {identifier}")
    event_type = row.get("event_type")
    if not isinstance(event_type, str) or event_type not in EVENT_TYPES:
        raise ValueError(f"invalid bronze event_type for event {identifier}")
    user_key = row.get("user_key")
    if not isinstance(user_key, str) or not user_key:
        raise ValueError(f"invalid bronze user_key for event {identifier}")
    category = row.get("category_top")
    if "category_top" not in row or (category is not None and not isinstance(category, str)):
        raise ValueError(f"invalid bronze category_top for event {identifier}")
    price = row.get("price")
    if not isinstance(price, str) or not re.fullmatch(r"[+-]?[0-9]{1,10}(?:\.[0-9]{1,2})?", price):
        raise ValueError(f"invalid bronze price for event {identifier}")
    whole, _, fraction = price.lstrip("+-").partition(".")
    cents = int(whole) * 100 + int(fraction.ljust(2, "0"))
    return _Event(
        identifier, timestamp, event_type, user_key, _nonnegative_long(row, "product_id"),
        category or "", -cents if price.startswith("-") else cents,
        _nonnegative_long(row, "received_at"), _nonnegative_long(row, "offset"),
        late_1m, late_5m,
    )


def _groups(events: Iterable[_Event]) -> dict[Key, list[_Event]]:
    groups = defaultdict(list)
    for event in events:
        minute = event.event_ts // MINUTE_MS * MINUTE_MS
        five_minutes = event.event_ts // (5 * MINUTE_MS) * (5 * MINUTE_MS)
        groups["events_1m", minute, event.event_type].append(event)
        groups["active_users_5m", five_minutes, ""].append(event)
        if event.event_type == "purchase":
            groups["revenue_1m", minute, event.category_top].append(event)
            groups["top_products_5m", five_minutes, ""].append(event)
    return groups


def _result(metric: str, events: list[_Event]) -> Row:
    if metric == "events_1m":
        return {"count": len(events)}
    if metric == "active_users_5m":
        return {"count": len({event.user_key for event in events})}
    if metric == "revenue_1m":
        cents = sum(event.cents for event in events)
        whole, fraction = divmod(abs(cents), 100)
        sign = "-" if cents < 0 else ""
        return {"purchase_count": len(events), "revenue": f"{sign}{whole}.{fraction:02d}"}
    counts = Counter(event.product_id for event in events)
    ranking = sorted(counts, key=lambda product: (-counts[product], product))
    return {"products": [
        {"product_id": product, "purchase_count": counts[product]} for product in ranking[:10]
    ]}


def _key_fields(key: Key) -> Row:
    metric, start, dimension = key
    return {
        "metric": metric,
        "window_start": start,
        "window_end": start + WINDOW_MS[metric],
        "dimension": dimension,
    }


def _unique_json_object(pairs: list[tuple[str, object]]) -> Row:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate result field")
    return result


def _verify_provisional(
    rows: Iterable[Mapping[str, object]], accepted: dict[Key, Row], start: int, end: int
) -> None:
    seen = set()
    for row in rows:
        metric = row.get("metric")
        window = row.get("window_start")
        window_end = row.get("window_end")
        dimension = row.get("dimension")
        if (
            not isinstance(metric, str) or metric not in WINDOW_MS
            or type(window) is not int or not start <= window < end
            or window % WINDOW_MS[metric] != 0
            or type(window_end) is not int or window_end != window + WINDOW_MS[metric]
            or not isinstance(dimension, str) or row.get("status") != "provisional"
        ):
            raise ReconciliationError("invalid provisional row key, window bounds, or status")
        key = (metric, window, dimension)
        if key in seen:
            raise ReconciliationError(f"duplicate provisional key {key!r}")
        seen.add(key)
        if key not in accepted:
            raise ReconciliationError(f"unexpected provisional key {key!r}")
        raw = row.get("result")
        try:
            if not isinstance(raw, str):
                raise ValueError("expected a ClickHouse JSON string")
            result = _encode(json.loads(raw, object_pairs_hook=_unique_json_object))
        except (ValueError, RecursionError) as exc:
            raise ReconciliationError(f"invalid provisional result for {key!r}") from exc
        if result != _encode(accepted[key]):
            raise ReconciliationError(f"provisional result differs from accepted bronze for {key!r}")
    if missing := accepted.keys() - seen:
        raise ReconciliationError(f"missing provisional key {min(missing)!r}")


def calculate_daily_close(
    day: date,
    bronze_rows: Iterable[Mapping[str, object]],
    provisional_rows: Iterable[Mapping[str, object]],
) -> DailyClose:
    """Pure calculation with date-scoped inputs and R4's single-partition offsets.

    Bronze uses epoch-millisecond event_ts and received_at, Kafka offset, and
    classification. The paired late_1m and late_5m flags control acceptance
    for their respective widths. Historical rows without either flag use
    classification for both widths. Silver returns each normalized bronze row
    for the date once. The provisional baseline uses R4's full mart key, status
    and JSON String result, with publication metadata omitted from the comparison.
    """
    start, end = _day_bounds(day)
    events: dict[str, _Event] = {}
    silver: dict[str, Row] = {}
    for row in bronze_rows:
        event = _event(row, start, end)
        if event.event_id in events:
            raise ValueError(f"duplicate bronze event_id {event.event_id}")
        events[event.event_id] = event
        silver[event.event_id] = dict(row)

    groups = _groups(events.values())
    accepted = {}
    for key, group in groups.items():
        width = WINDOW_MS[key[0]]
        if accepted_events := [event for event in group if not event.is_late(width)]:
            accepted[key] = _result(key[0], accepted_events)
    _verify_provisional(provisional_rows, accepted, start, end)

    final_rows = []
    differences = []
    for key, group in sorted(groups.items()):
        final = _result(key[0], group)
        fields = _key_fields(key)
        before = accepted.get(key)
        if final != before:
            width = WINDOW_MS[key[0]]
            late_ids = sorted(event.event_id for event in group if event.is_late(width))
            if not late_ids:
                raise ReconciliationError(f"unexplained final difference for {key!r}")
            differences.append({**fields, "provisional": before, "final": final, "late_ids": late_ids})
        final_rows.append({
            **fields,
            "revision": FINAL_REVISION_BIT | max(event.offset for event in group),
            "result": _encode(final),
            "status": "final",
            "updated_at": max(event.received_at for event in group),
            "job_version": JOB_VERSION,
        })

    return DailyClose(day, tuple(silver[key] for key in sorted(silver)), tuple(final_rows), tuple(differences))


def close_day(day: date, *, read_bronze: ReadRows, store: ProvisionalStore) -> DailyClose:
    """Run the injected close boundary once the caller has frozen the date's inputs.

    The bronze reader supplies all retained rows for [start, end), including
    arrivals after midnight. The caller owns the input cutoff, snapshot capture,
    silver persistence and orchestration. Publish only after full reconciliation.
    """
    start, end = _day_bounds(day)
    result = calculate_daily_close(day, read_bronze(start, end), store.read_provisional(start, end))
    if result.final_rows:
        store.write_final(day, result.final_rows)
    return result

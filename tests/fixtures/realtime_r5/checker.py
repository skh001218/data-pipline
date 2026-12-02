"""Compute and compare pre-B5 expectations using only the synthetic manifest."""

import base64
import json
import re
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal

MINUTE = 60_000
FIVE_MINUTES = 5 * MINUTE
DAY = 1_440 * MINUTE
OUT_OF_ORDER = 30_000
ALLOWED_LATENESS = 2 * MINUTE
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
EVENT_TYPES = {"view", "cart", "remove_from_cart", "purchase"}
WINDOW_SIZES = {
    "events_1m": MINUTE,
    "revenue_1m": MINUTE,
    "active_users_5m": FIVE_MINUTES,
    "top_products_5m": FIVE_MINUTES,
}
LATE_KEYS = {MINUTE: "late_1m", FIVE_MINUTES: "late_5m"}


def _unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def _reject_constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def _raw_event(raw):
    try:
        event = json.loads(raw, object_pairs_hook=_unique_object, parse_constant=_reject_constant)
    except ValueError:
        raise ValueError("invalid UTF-8 JSON event") from None
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    for field in ("event_id", "event_type", "user_id", "user_session", "price", "data_origin"):
        if not isinstance(event.get(field), str) or not event[field]:
            raise ValueError(f"{field} must be a nonempty string")
    if not re.fullmatch(r"[0-9a-fA-F]{64}", event["event_id"]):
        raise ValueError("event_id must be 64 hexadecimal characters")
    if event["event_type"] not in EVENT_TYPES:
        raise ValueError("unknown event_type")
    for field in ("event_ts", "original_event_ts", "product_id", "category_id"):
        value = event.get(field)
        if type(value) is not int or not 0 <= value < 2**63:
            raise ValueError(f"{field} must be a nonnegative 64-bit integer")
    for field in ("category_code", "brand"):
        if event.get(field) is not None and not isinstance(event[field], str):
            raise ValueError(f"{field} must be a string or null")
    if not re.fullmatch(r"[+-]?[0-9]{1,10}(?:\.[0-9]{1,2})?", event["price"]):
        raise ValueError("price must be a decimal(12,2) string")
    if event["data_origin"] != "replay":
        raise ValueError("data_origin must be replay")
    return event


def _classify(records):
    seen = set()
    peak = None
    for record in records:
        try:
            event = _raw_event(record["raw"])
        except ValueError as exc:
            yield "malformed", None, str(exc)
            continue
        time = event["event_ts"]
        identifier = event["event_id"]
        if time > record["received_at"] + FIVE_MINUTES:
            yield "future", event, "event_ts exceeds Kafka append time by more than five minutes"
            continue
        if identifier in seen:
            yield "duplicate", event, None
            continue
        seen.add(identifier)

        # The window's last included instant and the watermark each subtract
        # 1 ms, so cleanup occurs at peak == end + lateness + out-of-order.
        for width, key in LATE_KEYS.items():
            end = time - time % width + width
            event[key] = peak is not None and peak >= end + ALLOWED_LATENESS + OUT_OF_ORDER
        peak = time if peak is None else max(time, peak)
        yield ("late" if event["late_1m"] else "accepted"), event, None


def _mart_groups(events):
    groups = defaultdict(list)
    for event in events:
        time = event["event_ts"]
        minute = time - time % MINUTE
        five_minute = time - time % FIVE_MINUTES
        groups["events_1m", minute, event["event_type"]].append(event)
        groups["active_users_5m", five_minute, ""].append(event)
        if event["event_type"] == "purchase":
            category = (event.get("category_code") or "").partition(".")[0]
            groups["revenue_1m", minute, category].append(event)
            groups["top_products_5m", five_minute, ""].append(event)
    return groups


def _values(key, events):
    metric, _, _ = key
    if metric == "events_1m":
        return {"count": len(events)}
    if metric == "active_users_5m":
        return {"count": len({event["user_id"] for event in events})}
    if metric == "revenue_1m":
        amount = sum(Decimal(event["price"]) for event in events)
        return {"purchase_count": len(events), "revenue": f"{amount:.2f}"}
    counts = Counter(event["product_id"] for event in events)
    ranking = sorted(counts, key=lambda product: (-counts[product], product))
    return {"products": [
        {"product_id": product, "purchase_count": counts[product]} for product in ranking[:10]
    ]}


def _mart_key_fields(key):
    metric, start, dimension = key
    return {
        "metric": metric,
        "window_start": start,
        "window_end": start + WINDOW_SIZES[metric],
        "dimension": dimension,
    }


def _late_key(mart_key):
    return LATE_KEYS[WINDOW_SIZES[mart_key[0]]]


def _rows(snapshot, status):
    return [
        {**_mart_key_fields(key), "status": status, "result": snapshot[key]}
        for key in sorted(snapshot)
    ]


def _date(time):
    return (EPOCH + timedelta(days=time // DAY)).date().isoformat()


def evaluate(manifest):
    """Return fixture expectations in JSON-compatible form.

    Offsets are consecutive in one partition. The synthetic run is shorter than
    the deduplication TTL. Dates and windows use UTC replay event timestamps.
    The snapshots describe logical rows, with publication metadata omitted.
    Each changed row lists the IDs excluded from its provisional window.
    """
    receipts = [record["received_at"] for record in manifest]
    if receipts != sorted(receipts) or (receipts and receipts[-1] - receipts[0] >= DAY):
        raise ValueError("expected monotonic append times within one deduplication TTL")
    for offset, record in enumerate(manifest):
        if (record["topic"], record["partition"], record["offset"]) != ("shop.events.raw", 0, offset):
            raise ValueError("expected consecutive shop.events.raw offsets in partition 0")

    decisions = []
    dlq = []
    retained = []
    for record, (label, event, reason) in zip(manifest, _classify(manifest), strict=True):
        decision = {
            "offset": record["offset"],
            "classification": label,
            "event_id": event["event_id"] if event else None,
        }
        decisions.append(decision)
        if label in {"malformed", "future"}:
            dlq.append({
                **{field: record[field] for field in ("topic", "partition", "offset", "received_at")},
                "raw_b64": base64.b64encode(record["raw"].encode("utf-8")).decode("ascii"),
                "classification": label,
                "reason": reason,
            })
        if label in {"accepted", "late"}:
            retained.append(event)
            decision.update(late_1m=event["late_1m"], late_5m=event["late_5m"])

    silver = defaultdict(list)
    for event in retained:
        silver[_date(event["event_ts"])].append(event["event_id"])
    groups = _mart_groups(retained)
    final = {}
    provisional = {}
    for key, events in groups.items():
        final[key] = _values(key, events)
        eligible = [event for event in events if not event[_late_key(key)]]
        if eligible:
            provisional[key] = _values(key, eligible)
    differences = [
        {
            **_mart_key_fields(key),
            "provisional": provisional.get(key),
            "final": result,
            "late_ids": sorted(event["event_id"] for event in groups[key] if event[_late_key(key)]),
        }
        for key, result in sorted(final.items())
        if provisional.get(key) != result
    ]
    return {
        "decisions": decisions,
        "dlq": dlq,
        "bronze_ids": sorted(event["event_id"] for event in retained),
        "silver_ids_by_date": {date: sorted(ids) for date, ids in sorted(silver.items())},
        "provisional": _rows(provisional, "provisional"),
        "final": _rows(final, "final"),
        "differences": differences,
    }


def _canonical(report):
    result = {**report}
    for section in ("decisions", "dlq"):
        result[section] = sorted(report[section], key=lambda row: row["offset"])
    result["bronze_ids"] = sorted(report["bronze_ids"])
    result["silver_ids_by_date"] = {
        date: sorted(ids) for date, ids in report["silver_ids_by_date"].items()
    }
    for section in ("provisional", "final", "differences"):
        rows = report[section]
        if section == "differences":
            rows = [{**row, "late_ids": sorted(row["late_ids"])} for row in rows]
        result[section] = sorted(
            rows, key=lambda row: (row["metric"], row["window_start"], row["dimension"])
        )
    return result


def check(manifest, observed):
    """Check normalized observations, comparing rows without losing duplicates."""
    expected = evaluate(manifest)
    assert observed.keys() == expected.keys(), "report sections"
    actual = _canonical(observed)
    assert all(type(row[key]) is bool for row in actual["decisions"]
               for key in LATE_KEYS.values() if key in row), "decisions"
    for section, value in expected.items():
        assert actual[section] == value, section

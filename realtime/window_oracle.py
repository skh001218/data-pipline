"""Compute R3 audit decisions and latest mart rows from a single-partition replay."""

import hashlib
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

MINUTE = 60_000
FIVE_MINUTES = 5 * MINUTE
OUT_OF_ORDER = 30_000
ALLOWED_LATENESS = 2 * MINUTE
DEDUP_TTL = 24 * 60 * MINUTE
EVENT_TYPES = {"view", "cart", "remove_from_cart", "purchase"}
EVENT_ID = re.compile(r"[0-9a-fA-F]{64}")
PRICE = re.compile(r"[+-]?[0-9]{1,10}(?:\.[0-9]{1,2})?")


@dataclass(frozen=True)
class RawRecord:
    payload: str | bytes
    offset: int
    received_at: int
    # Omit for short replays. Supply the Flink processing clock when testing TTL.
    processing_at: int | None = None


@dataclass(frozen=True)
class Event:
    event_ts: int
    event_type: str
    user_key: str
    product_id: int
    category_top: str
    price_cents: int
    received_at: int
    offset: int
    late_1m: bool = False
    late_5m: bool = False


@dataclass(frozen=True)
class Decision:
    classification: str
    offset: int
    event_id: str | None
    accepted: Event | None = None
    late_event: Event | None = None

    @property
    def retained(self) -> Event | None:
        """Return the valid unique event, including events past either cleanup time."""
        return self.accepted if self.accepted is not None else self.late_event

    def audit(self) -> dict:
        row = {"offset": self.offset, "classification": self.classification, "event_id": self.event_id}
        if event := self.retained:
            row.update(late_1m=event.late_1m, late_5m=event.late_5m)
        return row


def _object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def _reject_constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def _parse(payload):
    value = json.loads(payload.decode("utf-8") if isinstance(payload, bytes) else payload,
                       object_pairs_hook=_object, parse_constant=_reject_constant)
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    for field in ("event_id", "event_type", "price", "user_id", "user_session", "data_origin"):
        if not isinstance(value.get(field), str) or not value[field]:
            raise ValueError(f"invalid {field}")
    if (EVENT_ID.fullmatch(value["event_id"]) is None or value["event_type"] not in EVENT_TYPES
            or PRICE.fullmatch(value["price"]) is None or value["data_origin"] != "replay"):
        raise ValueError("invalid event ID, type, price or origin")
    for field in ("event_ts", "original_event_ts", "product_id", "category_id"):
        number = value.get(field)
        if type(number) is not int or not 0 <= number < 2**63:
            raise ValueError(f"invalid {field}")
    for field in ("category_code", "brand"):
        if value.get(field) is not None and not isinstance(value[field], str):
            raise ValueError(f"invalid {field}")
    return value


def classify(records: Iterable[RawRecord]) -> list[Decision]:
    """Evaluate raw records in offset order, preserving an audit entry for every offset.

    Each distinct valid record sees the watermark from preceding records. Its
    timestamp advances the watermark for subsequent records. The 1m window
    controls the legacy classification and the accepted field. Use retained
    for aggregation across both window widths.
    """
    decisions = []
    seen = {}
    watermark = -(2**63)
    for record in records:
        try:
            row = _parse(record.payload)
        except ValueError:
            decisions.append(Decision("malformed", record.offset, None))
            continue

        event_id, timestamp = row["event_id"], row["event_ts"]
        now = record.received_at if record.processing_at is None else record.processing_at
        if timestamp > record.received_at + FIVE_MINUTES:
            decisions.append(Decision("future", record.offset, event_id))
        elif event_id in seen and now < seen[event_id]:
            decisions.append(Decision("duplicate", record.offset, event_id))
        else:
            seen[event_id] = now + DEDUP_TTL
            minute_end = (timestamp // MINUTE + 1) * MINUTE
            five_minutes_end = (timestamp // FIVE_MINUTES + 1) * FIVE_MINUTES
            event = Event(
                event_ts=timestamp,
                event_type=row["event_type"],
                user_key=hashlib.sha256(("user\0" + row["user_id"]).encode("utf-8")).hexdigest(),
                product_id=row["product_id"],
                category_top=(row.get("category_code") or "").partition(".")[0],
                price_cents=int(Decimal(row["price"]) * 100),
                received_at=record.received_at,
                offset=record.offset,
                late_1m=watermark >= minute_end - 1 + ALLOWED_LATENESS,
                late_5m=watermark >= five_minutes_end - 1 + ALLOWED_LATENESS,
            )
            if event.late_1m:
                decisions.append(Decision("late", record.offset, event_id, late_event=event))
            else:
                decisions.append(Decision("accepted", record.offset, event_id, event))
            watermark = max(watermark, timestamp - OUT_OF_ORDER - 1)
    return decisions


def _money(cents: int) -> str:
    units, fraction = divmod(abs(cents), 100)
    sign = "-" if cents < 0 else ""
    return f"{sign}{units}.{fraction:02d}"


def aggregate(events: Iterable[Event]) -> list[dict]:
    """Group retained events by their eligible windows for provisional rows."""
    groups = defaultdict(list)
    for event in events:
        minute = event.event_ts // MINUTE * MINUTE
        five_minutes = event.event_ts // FIVE_MINUTES * FIVE_MINUTES
        if not event.late_1m:
            groups["events_1m", minute, event.event_type].append(event)
            if event.event_type == "purchase":
                groups["revenue_1m", minute, event.category_top].append(event)
        if not event.late_5m:
            groups["active_users_5m", five_minutes, ""].append(event)
            if event.event_type == "purchase":
                groups["top_products_5m", five_minutes, ""].append(event)

    rows = []
    for (metric, start, dimension), group in sorted(groups.items()):
        if metric == "events_1m":
            result = {"count": len(group)}
        elif metric == "revenue_1m":
            result = {"purchase_count": len(group), "revenue": _money(sum(e.price_cents for e in group))}
        elif metric == "active_users_5m":
            result = {"count": len({e.user_key for e in group})}
        else:
            counts = Counter(e.product_id for e in group)
            ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]
            result = {"products": [{"product_id": product, "purchase_count": count} for product, count in ranked]}
        rows.append({
            "metric": metric,
            "window_start": start,
            "window_end": start + (MINUTE if metric.endswith("_1m") else FIVE_MINUTES),
            "dimension": dimension,
            "revision": max(e.offset for e in group),
            "result": json.dumps(result, separators=(",", ":")),
            "status": "provisional",
            "updated_at": max(e.received_at for e in group),
            "job_version": "r3-v1",
        })
    return rows

"""Stage fixed-window incremental rows and compare keys; no I/O or durable advancement."""
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class EventRow:
    key: str
    event_us: int
    value: str | None = None
    data_origin: str = "synthetic"

    @classmethod
    def from_replay(cls, row: dict) -> "EventRow":
        # #160 updates/deletes belong to CDC, even its synthetic mutation-stream INSERT.
        if (row.get("synthetic_only") is not True or row.get("op") != "INSERT"
                or row.get("data_origin") != "replay"):
            raise ValueError("incremental_requires_replay_insert")
        return cls(row["key"], row["due_us"], row["value"], "replay")


@dataclass(frozen=True)
class OverlapBatch:
    rows: tuple[EventRow, ...]
    read_keys: tuple[str, ...]
    added_keys: tuple[str, ...]
    next_watermark_us: int  # Proposed only; persist after the caller confirms storage.


def _clock(value: object) -> bool:
    return type(value) is int and 0 <= value < 2**63


def _key(value: object) -> bool:
    return isinstance(value, str) and bool(value)


def _save(rows: dict[str, EventRow], row: EventRow) -> bool:
    # Keep the full event, not only the key; conflicting re-delivery fails closed.
    if row.key in rows:
        if rows[row.key] != row:
            raise ValueError("conflicting_incremental_key")
        return False
    rows[row.key] = row
    return True


def stage_overlap(previous: Iterable[EventRow], visible: Iterable[EventRow], *,
                  watermark_us: int, cut_us: int, overlap_minutes: int) -> OverlapBatch:
    """Read one frozen inclusive interval from a single source's visible snapshot.

    The cut is a caller-supplied confirmation time, never computed from returned
    rows. A batch is a proposal: neither durable storage nor watermark publication
    happens here. It cannot prove absence of rows outside the read interval.
    """
    if (not _clock(watermark_us) or not _clock(cut_us) or cut_us < watermark_us
            or type(overlap_minutes) is not int or overlap_minutes <= 0):
        raise ValueError("invalid_incremental_window")
    lower = watermark_us - overlap_minutes * 60_000_000
    staged: dict[str, EventRow] = {}
    for row in previous:
        _validate(row)
        if row.event_us > watermark_us or not _save(staged, row):
            raise ValueError("invalid_incremental_previous")
    read, added = [], []
    for row in visible:
        _validate(row)
        if lower <= row.event_us <= cut_us:
            read.append(row.key)
            if _save(staged, row):
                added.append(row.key)
    return OverlapBatch(tuple(staged[key] for key in sorted(staged)), tuple(read), tuple(added), cut_us)


def _validate(row: EventRow) -> None:
    if (not isinstance(row, EventRow) or not _key(row.key) or not _clock(row.event_us)
            or (row.value is not None and not isinstance(row.value, str))
            or row.data_origin not in ("synthetic", "replay")):
        raise ValueError("invalid_incremental_event")


@dataclass(frozen=True)
class KeyComparison:
    status: str
    missing: tuple[str, ...] = ()
    unexpected: tuple[str, ...] = ()


def compare_keys(collected: Iterable[EventRow], source_keys: Iterable[str] | None) -> KeyComparison:
    """Compare against an independent, complete key inventory for the same scope."""
    if source_keys is None:
        return KeyComparison("confirmation_required")
    expected: set[str] = set()
    for key in source_keys:
        if not _key(key) or key in expected:
            raise ValueError("invalid_incremental_key_inventory")
        expected.add(key)
    actual: set[str] = set()
    for row in collected:
        _validate(row)
        if row.key in actual:
            raise ValueError("invalid_incremental_key_inventory")
        actual.add(row.key)
    missing, unexpected = tuple(sorted(expected - actual)), tuple(sorted(actual - expected))
    return KeyComparison("recovery_required" if missing or unexpected else "keys_match", missing, unexpected)

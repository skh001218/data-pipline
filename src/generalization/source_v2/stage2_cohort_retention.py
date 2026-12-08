"""Compute exact-day cohort retention from registered, typed relation rows."""

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
import re
from zoneinfo import ZoneInfo

from .stage2_daily_aggregate import _TIMESTAMPTZ_TYPE, _day_timezone
from .stage2_daily_duration import _utc_endpoint
from .stage2_grouped_ratio import _six_place_ratio
from .stage2_preaggregate_join import (
    _Columns,
    _Edges,
    _Key,
    _Row,
    _column_type,
    _key_family,
    _primary_rows,
    _read,
    _read_key,
    _relation_columns,
)


_CUTOFF_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}"
    r"(?::[0-9]{2}(?:\.[0-9]{1,6})?)?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3])(?::[0-5][0-9](?::[0-5][0-9])?)?)"
)


@dataclass(frozen=True)
class RetentionPlan:
    cohort_relation: str
    cohort_key: str
    cohort_timestamp: str
    activity_relation: str
    activity_key: str
    activity_timestamp: str
    timezone: str
    offsets: tuple[int, ...] = (1, 7)


def _validate_plan(
    columns: _Columns,
    primary_keys: Mapping[str, str],
    edges: _Edges,
    plan: RetentionPlan,
) -> tuple[dict[str, tuple[str, ...]], ZoneInfo]:
    if not isinstance(columns, Mapping) or not isinstance(primary_keys, Mapping) or not isinstance(edges, frozenset):
        raise ValueError("invalid_retention_registry")
    if not isinstance(plan, RetentionPlan):
        raise ValueError("invalid_retention_plan")
    offsets = plan.offsets
    if (type(offsets) is not tuple or not 1 <= len(offsets) <= 32
            or any(type(offset) is not int or not 1 <= offset <= 3660 for offset in offsets)
            or len(set(offsets)) != len(offsets)):
        raise ValueError("invalid_retention_offsets")

    cohort = _relation_columns(columns, plan.cohort_relation)
    activity = _relation_columns(columns, plan.activity_relation)
    if plan.cohort_relation == plan.activity_relation:
        raise ValueError("duplicate_retention_relation")
    cohort_family = _key_family(_column_type(cohort, plan.cohort_key))
    if primary_keys.get(plan.cohort_relation) != plan.cohort_key:
        raise ValueError("cohort_primary_key_required")
    activity_pk = primary_keys.get(plan.activity_relation)
    if activity_pk is None:
        raise ValueError("activity_primary_key_required")
    _key_family(_column_type(activity, activity_pk))
    if _key_family(_column_type(activity, plan.activity_key)) != cohort_family:
        raise ValueError("incompatible_foreign_key_type")
    if (plan.activity_relation, plan.activity_key, plan.cohort_relation, plan.cohort_key) not in edges:
        raise ValueError("unregistered_foreign_key_edge")
    for registered, timestamp in ((cohort, plan.cohort_timestamp), (activity, plan.activity_timestamp)):
        if not _TIMESTAMPTZ_TYPE.fullmatch(_column_type(registered, timestamp)):
            raise ValueError("timestamp_with_time_zone_required")
    zone = _day_timezone(cohort, plan.cohort_timestamp, plan.timezone)
    assert zone is not None  # The timestamp allowlist excludes DATE.
    return {
        plan.cohort_relation: (plan.cohort_key, plan.cohort_timestamp),
        plan.activity_relation: tuple(dict.fromkeys((activity_pk, plan.activity_key, plan.activity_timestamp))),
    }, zone


def validate_retention_plan(
    columns: _Columns,
    primary_keys: Mapping[str, str],
    edges: _Edges,
    plan: RetentionPlan,
) -> dict[str, tuple[str, ...]]:
    """Validate the retention bindings and return the required raw columns."""
    projection, _ = _validate_plan(columns, primary_keys, edges, plan)
    return projection


def _parse_cutoff(value: str | None) -> datetime | None:
    if value is None:
        return None
    if type(value) is not str or not _CUTOFF_TIMESTAMP.fullmatch(value):
        raise ValueError("invalid_retention_cutoff")
    try:
        return datetime.fromisoformat(value).astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError("invalid_retention_cutoff") from exc


def resolve_retention_cutoff(observed_at: str | None, override: str | None) -> str | None:
    """Normalize the supplied cutoff to UTC, with the explicit override taking precedence."""
    observed = _parse_cutoff(observed_at)
    explicit = _parse_cutoff(override)
    cutoff = explicit if explicit is not None else observed
    return cutoff.isoformat() if cutoff is not None else None


def _calendar_day(instant: datetime, zone: ZoneInfo) -> date:
    try:
        return instant.astimezone(zone).date()
    except OverflowError as exc:
        raise ValueError("local_date_out_of_range") from exc


def prepare_cohort_retention(
    columns: _Columns,
    primary_keys: Mapping[str, str],
    edges: _Edges,
    plan: RetentionPlan,
    rows: Mapping[str, Iterable[_Row]],
    *,
    cutoff: str | None,
) -> tuple[dict[str, str | int | Decimal | None], ...]:
    """Return rows ordered by local signup day and elapsed calendar days.

    Null signup times leave the cohort unknown. Null activity times register
    no return. A target day is eligible as soon as it is the cutoff's local
    day, and only activity through the cutoff instant counts on that day.
    """
    projection, zone = _validate_plan(columns, primary_keys, edges, plan)
    end = _parse_cutoff(cutoff)
    if not isinstance(rows, Mapping) or rows.keys() != projection.keys():
        raise ValueError("projected_relation_rows_required")

    cohort_relation = plan.cohort_relation
    cohort_key_type = columns[cohort_relation][plan.cohort_key]
    cohort_days: dict[_Key, date | None] = {}
    signup_counts: Counter[date] = Counter()
    for row_number, key, row in _primary_rows(rows[cohort_relation], plan.cohort_key, cohort_key_type):
        signup = _utc_endpoint(_read(row, plan.cohort_timestamp, row_number), row_number)
        day = None
        if end is not None and signup is not None and signup <= end:
            day = _calendar_day(signup, zone)
            signup_counts[day] += 1
        cohort_days[key] = day

    activity_relation = plan.activity_relation
    activity_columns = columns[activity_relation]
    activity_pk = primary_keys[activity_relation]
    activity_key_type = activity_columns[plan.activity_key]
    offsets = frozenset(plan.offsets)
    seen: set[tuple[_Key, date]] = set()
    returning_counts: Counter[tuple[date, int]] = Counter()
    for row_number, _, row in _primary_rows(rows[activity_relation], activity_pk, activity_columns[activity_pk]):
        key = _read_key(row, plan.activity_key, activity_key_type, row_number)
        if key not in cohort_days:
            raise ValueError(f"row {row_number}: orphan_foreign_key")
        played = _utc_endpoint(_read(row, plan.activity_timestamp, row_number), row_number)
        day = cohort_days[key]
        if day is None or played is None or end is None or played > end:
            continue
        activity_day = _calendar_day(played, zone)
        elapsed = (activity_day - day).days
        if elapsed in offsets and (key, activity_day) not in seen:
            seen.add((key, activity_day))
            returning_counts[day, elapsed] += 1

    if end is None or not signup_counts:
        return ()
    cutoff_day = _calendar_day(end, zone)
    ordered_offsets = sorted(offsets)
    result = []
    for day, signup_count in sorted(signup_counts.items()):
        available_days = (cutoff_day - day).days
        for elapsed in ordered_offsets:
            if elapsed > available_days:
                break
            returning_count = returning_counts[day, elapsed]
            result.append({
                "signup_day": day.isoformat(),
                "elapsed_days": elapsed,
                "signup_count": signup_count,
                "returning_count": returning_count,
                "retention": _six_place_ratio(returning_count, signup_count),
            })
    return tuple(result)

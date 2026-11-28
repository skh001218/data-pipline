"""Run one closed UTC-day audit through the existing local YAML recovery path."""
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, date, datetime, time, timedelta

from ..incremental_overlap import KeyComparison
from ..incremental_raw_confirmation import LocalDayKeyAudit, SyntheticIncrementalCapture
from .confirmed_incremental import audit_and_recover_incremental_day_from_yaml


def closed_utc_day(start: datetime | None, end: datetime | None, run_after: datetime | None) -> date:
    """Use Airflow's interval and scheduler boundary, never the wall clock or logical date."""
    if (not isinstance(start, datetime) or not isinstance(end, datetime)
            or start.utcoffset() != timedelta(0) or end.utcoffset() != timedelta(0)
            or start.time() != time.min or end.time() != time.min
            or end.astimezone(UTC) - start.astimezone(UTC) != timedelta(days=1)
            or not isinstance(run_after, datetime) or run_after.utcoffset() is None
            or end.astimezone(UTC) > run_after.astimezone(UTC)):
        raise ValueError('daily_incremental_interval_unconfirmed')
    return start.date()


def run_daily_incremental_key_audit(
    capture: SyntheticIncrementalCapture, raw: bytes, *, table: str,
    data_interval_start: datetime | None, data_interval_end: datetime | None, run_after: datetime | None,
    source_keys_for_day: Callable[[date], Iterable[str] | None],
    notify: Callable[[LocalDayKeyAudit], None],
    reread_day: Callable[[date], Iterable[Mapping[str, object]]],
) -> tuple[KeyComparison, tuple[str, str] | None]:
    """Request one day's key inventory and delegate all comparison and repair decisions."""
    day = closed_utc_day(data_interval_start, data_interval_end, run_after)
    return audit_and_recover_incremental_day_from_yaml(
        capture, raw, table=table, day=day, source_keys=source_keys_for_day(day),
        notify=notify, reread_day=reread_day,
    )

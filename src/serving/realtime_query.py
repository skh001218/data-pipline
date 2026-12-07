"""Build and run ClickHouse queries from typed realtime menu selections."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
import json
from types import MappingProxyType

MAX_ROWS = 1_000
MAX_SECONDS = 10
MAX_SPAN = timedelta(days=1)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
EVENT_TYPES = ("view", "cart", "remove_from_cart", "purchase")
SOURCE = "ClickHouse 실시간 마트"
STATUS = "provisional"
STATUS_LABEL = "잠정"
STATUS_LABELS = MappingProxyType({STATUS: STATUS_LABEL, "final": "확정", "mixed": "잠정·확정"})


@dataclass(frozen=True)
class Metric:
    name: str
    definition: str
    dimension: str | None
    window_minutes: int
    unit: str


METRICS = MappingProxyType({
    "rt.events_1m": Metric("이벤트 수", "이벤트 유형별 1분 이벤트 수", "event_type", 1, "건"),
    "rt.revenue_1m": Metric(
        "구매 수·구매액", "최상위 카테고리별 1분 구매 수와 근사 구매액(price 합계)",
        "category_top", 1, "건·원본 price 단위",
    ),
    "rt.active_users_5m": Metric(
        "활성 사용자 수", "5분간 고유 user_key 수(정확 계산)", None, 5, "명",
    ),
    "rt.top_products_5m": Metric(
        "구매 상위 상품", "5분간 구매 수 상위 10개 상품(동점이면 product_id 오름차순)",
        None, 5, "상품별 구매 건수",
    ),
})

# These views use FINAL on the underlying revision table. Query each view as
# defined so a superseded row cannot be mistaken for the current window value.
_VIEW_CLAUSES = MappingProxyType({
    "rt.events_1m": "FROM rt.events_1m\n",
    "rt.revenue_1m": "FROM rt.revenue_1m\n",
    "rt.active_users_5m": "FROM rt.active_users_5m\n",
    "rt.top_products_5m": "FROM rt.top_products_5m\n",
})


@dataclass(frozen=True)
class MenuSelection:
    metric: str
    start: date | datetime
    end: date | datetime
    window_minutes: int
    dimension: str | None = None
    dimension_value: str | None = None


# Fetch receives a fixed query, server-side parameters, and a client timeout.
Fetch = Callable[[str, Mapping[str, int | str], int], Iterable[Mapping[str, object]]]


def _epoch_ms(value: date | datetime, window_minutes: int) -> int:
    if isinstance(value, datetime):
        if value.utcoffset() is None:
            raise ValueError("timestamps must include a UTC offset")
        try:
            value = value.astimezone(UTC)
        except OverflowError as error:
            raise ValueError("timestamp is outside the supported UTC range") from error
    elif isinstance(value, date):
        value = datetime.combine(value, time.min, tzinfo=UTC)
    else:
        raise ValueError("expected a date or timezone-aware datetime")

    delta = value - EPOCH
    if delta < timedelta(0) or delta % timedelta(minutes=window_minutes):
        raise ValueError("bounds must be on UTC window boundaries at or after the Unix epoch")
    return delta // timedelta(milliseconds=1)


def _parameters(selection: MenuSelection) -> dict[str, int | str]:
    if type(selection.metric) is not str or selection.metric not in METRICS:
        raise ValueError("unknown realtime metric")
    metric = METRICS[selection.metric]
    if type(selection.window_minutes) is not int or selection.window_minutes != metric.window_minutes:
        raise ValueError("unsupported window for metric")
    start = _epoch_ms(selection.start, metric.window_minutes)
    end = _epoch_ms(selection.end, metric.window_minutes)
    if not 0 < end - start <= MAX_SPAN // timedelta(milliseconds=1):
        raise ValueError("expected an increasing range of at most 24 hours")

    params: dict[str, int | str] = {"start_ms": start, "end_ms": end}
    if selection.dimension is not None or selection.dimension_value is not None:
        value = selection.dimension_value
        if (
            metric.dimension is None or type(selection.dimension) is not str
            or selection.dimension != metric.dimension
        ):
            raise ValueError("unsupported dimension filter for metric")
        validate_dimension_value(metric.dimension, value)
        params["dimension_value"] = value
    return params


def validate_dimension_value(dimension: str, value: str) -> None:
    # The empty category string represents the uncategorized bucket.
    if type(value) is not str or len(value) > 128:
        raise ValueError("invalid dimension value")
    if any(ord(char) < 32 or 127 <= ord(char) <= 159 or 0xD800 <= ord(char) <= 0xDFFF for char in value):
        raise ValueError("invalid dimension value")
    if dimension == "event_type" and value not in EVENT_TYPES:
        raise ValueError("unknown event_type")


def _query(selection: MenuSelection, *, include_final: bool) -> tuple[str, dict[str, int | str]]:
    params = _parameters(selection)
    view_clause = _VIEW_CLAUSES[selection.metric]
    status_clause = "" if include_final else "  AND status = 'provisional'\n"
    dimension_clause = (
        "  AND dimension = {dimension_value:String}\n" if "dimension_value" in params else ""
    )
    sql = (
        "SELECT window_start, window_end, dimension, revision, result, status, updated_at, job_version\n"
        f"{view_clause}"
        "WHERE window_start >= {start_ms:UInt64} AND window_start < {end_ms:UInt64}\n"
        f"{status_clause}"
        f"{dimension_clause}"
        "ORDER BY window_start, dimension\n"
        f"LIMIT {MAX_ROWS}\n"
        f"SETTINGS max_execution_time = {MAX_SECONDS}, timeout_before_checking_execution_speed = 0, "
        f"max_result_rows = {MAX_ROWS}, result_overflow_mode = 'throw'"
    )
    return sql, params


def _iso_utc(epoch_ms: int) -> str:
    return (EPOCH + timedelta(milliseconds=epoch_ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def menu_bounds(selection: MenuSelection) -> tuple[str, str]:
    """Validate a selection and return its UTC bounds without running a query."""
    params = _parameters(selection)
    return _iso_utc(params["start_ms"]), _iso_utc(params["end_ms"])


def query_menu(selection: MenuSelection, *, fetch: Fetch, include_final: bool = False) -> dict:
    """Return a transport-neutral menu response, with an exclusive end bound.

    Date selections use UTC midnight. The data cutoff is the latest updated_at
    among the returned rows. An empty selection has no data cutoff. Opt in
    to include final rows and report each row's stored status.
    """
    if type(include_final) is not bool:
        raise ValueError("include_final must be a boolean")
    sql, params = _query(selection, include_final=include_final)
    metric = METRICS[selection.metric]
    rows = []
    statuses = set()
    latest = None
    for row in fetch(sql, params, MAX_SECONDS):
        if len(rows) == MAX_ROWS:
            raise ValueError("fetch exceeded the row cap")
        row_status = row["status"]
        if include_final:
            if row_status not in (STATUS, "final"):
                raise ValueError("fetch returned an unknown realtime status")
            statuses.add(row_status)
        elif row_status != STATUS:
            raise ValueError("fetch returned a non-provisional row")
        updated_at = int(row["updated_at"])
        latest = updated_at if latest is None else max(latest, updated_at)
        rows.append({
            "window_start": _iso_utc(int(row["window_start"])),
            "window_end": _iso_utc(int(row["window_end"])),
            "dimension_value": row["dimension"] if metric.dimension else None,
            "revision": int(row["revision"]),
            "result": json.loads(row["result"]),
            "updated_at": _iso_utc(updated_at),
            "job_version": row["job_version"],
        })
        if include_final:
            rows[-1]["status"] = row_status
            rows[-1]["status_label"] = STATUS_LABELS[row_status]
    status = STATUS
    if include_final:
        status = "mixed" if len(statuses) > 1 else next(iter(statuses), None)
    return {
        "metric": selection.metric,
        "name": metric.name,
        "definition": metric.definition,
        "source": SOURCE,
        "unit": metric.unit,
        "dimension": metric.dimension,
        "window_minutes": metric.window_minutes,
        "start": _iso_utc(params["start_ms"]),
        "end": _iso_utc(params["end_ms"]),
        "data_as_of": _iso_utc(latest) if latest is not None else None,
        "status": status,
        "status_label": STATUS_LABELS.get(status),
        "row_limit_reached": len(rows) == MAX_ROWS,
        "rows": rows,
    }

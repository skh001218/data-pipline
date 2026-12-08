"""Isolated Online Retail II candidate and confirmed, read-only aggregate access."""

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Context, Decimal, Inexact, localcontext
from hashlib import sha256
from typing import Literal
from zoneinfo import ZoneInfo


LONDON = ZoneInfo("Europe/London")
MAX_EVENTS = 1_100_000
MAX_DAYS = 3_660
MAX_KEY_LENGTH = 256
MAX_TOP = 20
_MAX_VERSION = 2**63 - 1
_MAX_INPUT_DIGITS = 18
_MAX_INPUT_EXPONENT = 18
# Two 18-digit operands, exponent alignment across products from -36 to +36,
# and at most seven additional digits when summing the entire input.
_DECIMAL_CONTEXT = Context(prec=120, traps=[Inexact])
_DAY = timedelta(days=1)
_ZERO_OFFSET = timedelta(0)


class RankingUnavailable(LookupError):
    """The exact approved version or requested coverage is unavailable."""


class RankingApprovalRequired(PermissionError):
    """The trusted boundary has not approved or confirmed the supplied metadata."""


@dataclass(frozen=True, slots=True)
class SourceSnapshot:
    """Trusted immutable source identity and complete inclusive London coverage."""

    version: int
    snapshot_id: str
    start: date
    end: date
    source_id: Literal["online_retail_ii"] = "online_retail_ii"


@dataclass(frozen=True, slots=True, repr=False)
class RetailEvent:
    """The complete input projection required by this candidate."""

    event_id: str
    at_utc: datetime
    product_id: str
    country: str | None
    row_type: Literal["sale", "cancel"]
    quantity: int | Decimal
    unit_price: int | Decimal


@dataclass(frozen=True, slots=True)
class DailyTotal:
    day: date
    net_amount: Decimal
    sale_line_count: int


@dataclass(frozen=True, slots=True)
class DailyGroup:
    day: date
    key: str | None  # None is the missing-country key. Product keys are always strings.
    net_amount: Decimal
    sale_line_count: int


@dataclass(frozen=True, slots=True)
class AggregateTables:
    """Sparse daily rows in day/key order, with missing country before country names."""

    totals: tuple[DailyTotal, ...] = field(repr=False)
    countries: tuple[DailyGroup, ...] = field(repr=False)
    products: tuple[DailyGroup, ...] = field(repr=False)


@dataclass(frozen=True, slots=True)
class OracleResult:
    """Independent exact expectations for all three tables of the same snapshot."""

    snapshot: SourceSnapshot
    tables: AggregateTables


@dataclass(frozen=True, slots=True)
class PublicationReceipt:
    result_version: int
    snapshot: SourceSnapshot
    input_fingerprint: str
    result_fingerprint: str
    quality_passed: bool
    oracle_matched: bool


@dataclass(frozen=True, slots=True)
class PublishedVersion:
    """Approved artifact for the trusted publication boundary."""

    receipt: PublicationReceipt
    tables: AggregateTables = field(repr=False)


@dataclass(frozen=True, slots=True)
class PublicationCandidate:
    receipt: PublicationReceipt
    _tables: AggregateTables = field(repr=False)

    def approved_version(
        self, is_approved: Callable[[PublicationReceipt], bool]
    ) -> PublishedVersion:
        """Hand off aggregate rows only after approval of the exact receipt."""
        _check_receipt(self.receipt, self.receipt.result_version)
        if is_approved(self.receipt) is not True:
            raise RankingApprovalRequired("Candidate receipt requires approval.")
        _verify_tables(self.receipt, self._tables)
        return PublishedVersion(self.receipt, self._tables)

    def model_output(self) -> dict[str, str]:
        return {"status": "candidate_ready"}


@dataclass(frozen=True, slots=True)
class RankingQuery:
    """Inclusive London dates. Grain sets the calendar buckets for totals."""

    start: date
    end: date
    grain: Literal["day", "week", "month"] = "day"
    dimension: Literal["country", "product"] | None = None
    measure: Literal["net_amount", "sale_line_count"] = "net_amount"
    top: int | None = None


@dataclass(frozen=True, slots=True)
class QueryPin:
    receipt: PublicationReceipt
    query: RankingQuery


@dataclass(frozen=True, slots=True)
class RankRow:
    kind: Literal["group", "missing", "other"]
    key: str | None
    net_amount: Decimal
    sale_line_count: int

    @property
    def label(self) -> str:
        if self.key is not None:
            return self.key
        return "미기록" if self.kind == "missing" else "기타"


@dataclass(frozen=True, slots=True)
class QueryResult:
    """Values for the trusted result consumer, sparse for periods without rows."""

    rows: tuple[DailyTotal | RankRow, ...] = field(repr=False)

    def model_output(self) -> dict[str, bool]:
        return {"ok": True}


def _valid_version(version: object) -> bool:
    return type(version) is int and 1 <= version <= _MAX_VERSION


def _valid_key(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= MAX_KEY_LENGTH and bool(value.strip())


def _valid_dates(start: object, end: object) -> bool:
    return (
        type(start) is date and type(end) is date
        and date.min < start <= end < date.max and (end - start).days < MAX_DAYS
    )


def _valid_snapshot(snapshot: object) -> bool:
    return (
        type(snapshot) is SourceSnapshot and type(snapshot.source_id) is str
        and snapshot.source_id == "online_retail_ii" and _valid_version(snapshot.version)
        and _valid_key(snapshot.snapshot_id) and _valid_dates(snapshot.start, snapshot.end)
    )


def _input_decimal(value: int | Decimal) -> Decimal:
    if type(value) is int and abs(value) < 10**_MAX_INPUT_DIGITS:
        return Decimal(value)
    if type(value) is Decimal and value.is_finite():
        parts = value.as_tuple()
        if len(parts.digits) <= _MAX_INPUT_DIGITS and abs(parts.exponent) <= _MAX_INPUT_EXPONENT:
            return value
    raise ValueError("Retail numeric input is invalid or exceeds precision limits.")


def _decimal_text(value: Decimal) -> str:
    if not value:
        return "0"
    result = format(value, "f")
    return result.rstrip("0").rstrip(".") if "." in result else result


def _hash_row(digest, row: tuple) -> None:
    digest.update(json.dumps(row, ensure_ascii=True, separators=(",", ":")).encode("ascii"))
    digest.update(b"\n")


def _key_order(key: str | None) -> tuple[bool, str]:
    return (key is not None, key or "")


def _total(rows: Iterable[RankRow]) -> tuple[Decimal, int]:
    amount = Decimal(0)
    count = 0
    for row in rows:
        amount += row.net_amount
        count += row.sale_line_count
    return amount, count


def _accumulate[K](
    totals: dict[K, tuple[Decimal, int]], key: K, amount: Decimal, count: int
) -> None:
    previous_amount, previous_count = totals.get(key, (Decimal(0), 0))
    totals[key] = (previous_amount + amount, previous_count + count)


def _result_fingerprint(snapshot: SourceSnapshot, tables: AggregateTables) -> str:
    if type(tables) is not AggregateTables:
        raise ValueError("Invalid Retail aggregate tables.")
    digest = sha256(b"retail-ranking-result-v1\n")
    for name, rows in (
        ("totals", tables.totals), ("countries", tables.countries), ("products", tables.products)
    ):
        if type(rows) is not tuple or len(rows) > MAX_EVENTS:
            raise ValueError("Invalid Retail aggregate table size.")
        _hash_row(digest, (name,))
        previous = None
        for row in rows:
            if type(row) is not (DailyTotal if name == "totals" else DailyGroup):
                raise ValueError("Invalid Retail aggregate row.")
            key = None if name == "totals" else row.key
            if not (
                (key is None and name != "products") or (name != "totals" and _valid_key(key))
            ):
                raise ValueError("Invalid Retail aggregate key.")
            if type(row.day) is not date or not snapshot.start <= row.day <= snapshot.end:
                raise ValueError("Invalid Retail aggregate date.")
            amount = row.net_amount
            count = row.sale_line_count
            if (
                type(amount) is not Decimal or not amount.is_finite()
                or len(amount.as_tuple().digits) > _DECIMAL_CONTEXT.prec
                or abs(amount.as_tuple().exponent) > 2 * _MAX_INPUT_EXPONENT
                or type(count) is not int or not 0 <= count <= MAX_EVENTS
            ):
                raise ValueError("Invalid Retail aggregate value.")
            order = (row.day, _key_order(key))
            if previous is not None and previous >= order:
                raise ValueError("Retail aggregate keys must be unique and ordered.")
            previous = order
            _hash_row(digest, (row.day.isoformat(), key, _decimal_text(amount), count))
    return digest.hexdigest()


def _verify_tables(receipt: PublicationReceipt, tables: AggregateTables) -> None:
    try:
        fingerprint = _result_fingerprint(receipt.snapshot, tables)
    except ValueError:
        raise RankingUnavailable("Retail version failed integrity verification.") from None
    if fingerprint != receipt.result_fingerprint:
        raise RankingUnavailable("Retail version failed integrity verification.")


def build_publication_candidate(
    snapshot: SourceSnapshot,
    result_version: int,
    *,
    read_events: Callable[[SourceSnapshot], Iterable[RetailEvent]],
    expected: OracleResult,
) -> PublicationCandidate:
    """Build from a trusted, approved snapshot and a separately computed oracle.

    The reader must provide the complete immutable input for the supplied identity.
    The input fingerprint binds that stream in its original order. The expected
    tables must come from an independent calculation on the same snapshot.
    """
    if not _valid_snapshot(snapshot) or not _valid_version(result_version):
        raise ValueError("Invalid Retail snapshot or result version.")
    if (
        type(expected) is not OracleResult or not _valid_snapshot(expected.snapshot)
        or expected.snapshot != snapshot
    ):
        raise ValueError("Retail oracle must match the exact source snapshot.")
    expected_fingerprint = _result_fingerprint(snapshot, expected.tables)

    start_utc = datetime.combine(snapshot.start, time.min, LONDON).astimezone(UTC)
    stop_utc = datetime.combine(snapshot.end + _DAY, time.min, LONDON).astimezone(UTC)
    digest = sha256(b"retail-ranking-input-v1\n")
    _hash_row(digest, (
        snapshot.source_id, snapshot.version, snapshot.snapshot_id,
        snapshot.start.isoformat(), snapshot.end.isoformat(),
    ))
    seen = set()
    totals: dict[date, tuple[Decimal, int]] = {}
    countries: dict[tuple[date, str | None], tuple[Decimal, int]] = {}
    products: dict[tuple[date, str | None], tuple[Decimal, int]] = {}
    with localcontext(_DECIMAL_CONTEXT):
        for index, event in enumerate(read_events(snapshot)):
            if index >= MAX_EVENTS:
                raise ValueError("Retail snapshot exceeds the event limit.")
            if type(event) is not RetailEvent or not (
                _valid_key(event.event_id) and _valid_key(event.product_id)
                and type(event.row_type) is str and event.row_type in ("sale", "cancel")
                and type(event.at_utc) is datetime and event.at_utc.utcoffset() == _ZERO_OFFSET
                and (event.country is None
                     or type(event.country) is str and len(event.country) <= MAX_KEY_LENGTH)
            ):
                raise ValueError("Invalid Retail event projection.")
            if event.event_id in seen:
                raise ValueError("Retail event keys must be unique.")
            seen.add(event.event_id)
            quantity = _input_decimal(event.quantity)
            unit_price = _input_decimal(event.unit_price)
            instant = event.at_utc.astimezone(UTC)
            _hash_row(digest, (
                event.event_id, instant.isoformat(), event.product_id, event.country,
                event.row_type, _decimal_text(quantity), _decimal_text(unit_price),
            ))
            if start_utc <= instant < stop_utc:
                day = instant.astimezone(LONDON).date()
                country = event.country if event.country and event.country.strip() else None
                amount, count = quantity * unit_price, int(event.row_type == "sale")
                _accumulate(totals, day, amount, count)
                _accumulate(countries, (day, country), amount, count)
                _accumulate(products, (day, event.product_id), amount, count)

    tables = AggregateTables(
        tuple(DailyTotal(day, *totals[day]) for day in sorted(totals)),
        _daily_groups(countries),
        _daily_groups(products),
    )
    fingerprint = _result_fingerprint(snapshot, tables)
    if fingerprint != expected_fingerprint:
        raise ValueError("Retail aggregates disagree with the independent oracle.")
    receipt = PublicationReceipt(result_version, snapshot, digest.hexdigest(), fingerprint, True, True)
    return PublicationCandidate(receipt, tables)


def _daily_groups(totals: dict[tuple[date, str | None], tuple[Decimal, int]]) -> tuple[DailyGroup, ...]:
    keys = sorted(totals, key=lambda key: (key[0], _key_order(key[1])))
    return tuple(DailyGroup(day, key, *totals[day, key]) for day, key in keys)


def _valid_fingerprint(value: object) -> bool:
    return (
        type(value) is str and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _check_receipt(receipt: PublicationReceipt | None, version: int) -> None:
    if (
        type(receipt) is not PublicationReceipt or not _valid_version(receipt.result_version)
        or receipt.result_version != version or not _valid_snapshot(receipt.snapshot)
        or receipt.quality_passed is not True or receipt.oracle_matched is not True
        or not _valid_fingerprint(receipt.input_fingerprint)
        or not _valid_fingerprint(receipt.result_fingerprint)
    ):
        raise RankingUnavailable("Retail version is unavailable.")


def _check_query(query: RankingQuery) -> None:
    if type(query) is not RankingQuery or not (
        _valid_dates(query.start, query.end)
        and type(query.grain) is str and query.grain in ("day", "week", "month")
        and type(query.measure) is str and query.measure in ("net_amount", "sale_line_count")
        and (query.dimension is None
             or type(query.dimension) is str and query.dimension in ("country", "product"))
        and (query.top is None or (
            query.dimension is not None and type(query.top) is int and 1 <= query.top <= MAX_TOP
        ))
    ):
        raise ValueError("Invalid Retail query scope.")


def _check_coverage(query: RankingQuery, snapshot: SourceSnapshot) -> None:
    if not snapshot.start <= query.start <= query.end <= snapshot.end:
        raise RankingUnavailable("Retail query range is outside approved coverage.")


def _period_start(day: date, grain: str) -> date:
    if grain == "week":
        return day - timedelta(days=day.weekday())
    if grain == "month":
        return day.replace(day=1)
    return day


def _query_rows(tables: AggregateTables, query: RankingQuery) -> tuple[DailyTotal | RankRow, ...]:
    with localcontext(_DECIMAL_CONTEXT):
        if query.dimension is None:
            periods = {}
            for row in tables.totals:
                if query.start <= row.day <= query.end:
                    _accumulate(periods, _period_start(row.day, query.grain),
                                row.net_amount, row.sale_line_count)
            return tuple(DailyTotal(day, *periods[day]) for day in sorted(periods))

        groups = {}
        daily = tables.countries if query.dimension == "country" else tables.products
        for row in daily:
            if query.start <= row.day <= query.end:
                _accumulate(groups, row.key, row.net_amount, row.sale_line_count)
        ranked = [
            RankRow("missing" if key is None else "group", key, *amounts)
            for key, amounts in groups.items()
        ]
        ranked.sort(key=lambda row: (-getattr(row, query.measure), _key_order(row.key)))
        if query.top is not None and len(ranked) > query.top:
            return (*ranked[:query.top], RankRow("other", None, *_total(ranked[query.top:])))
        return tuple(ranked)


class ApprovedRankingReader:
    """Pin metadata and read only after Dev confirms that exact version and scope.

    The injected metadata lookup represents the authoritative approval registry.
    The confirmation verifier owns actor/context binding and replay handling.
    Ranks cover the entire requested date interval at any permitted grain.
    """

    def __init__(
        self,
        *,
        approved_receipt: Callable[[int], PublicationReceipt | None],
        load_version: Callable[[int], PublishedVersion | None],
        is_confirmed: Callable[[QueryPin], bool],
    ) -> None:
        self._approved_receipt = approved_receipt
        self._load_version = load_version
        self._is_confirmed = is_confirmed

    def pin(self, result_version: int, query: RankingQuery) -> QueryPin:
        if not _valid_version(result_version):
            raise ValueError("Invalid Retail result version.")
        _check_query(query)
        receipt = self._approved_receipt(result_version)
        _check_receipt(receipt, result_version)
        _check_coverage(query, receipt.snapshot)
        return QueryPin(receipt, query)

    def read(self, pin: QueryPin) -> QueryResult:
        if type(pin) is not QueryPin or type(pin.receipt) is not PublicationReceipt:
            raise ValueError("Invalid Retail query pin.")
        version = pin.receipt.result_version
        _check_receipt(pin.receipt, version)
        _check_query(pin.query)
        _check_coverage(pin.query, pin.receipt.snapshot)
        if self._is_confirmed(pin) is not True:
            raise RankingApprovalRequired("Retail query pin requires confirmation.")
        current = self._approved_receipt(version)
        _check_receipt(current, version)
        if current != pin.receipt:
            raise RankingUnavailable("Pinned Retail version changed.")
        published = self._load_version(version)
        if type(published) is not PublishedVersion:
            raise RankingUnavailable("Pinned Retail version is unavailable.")
        _check_receipt(published.receipt, version)
        if published.receipt != pin.receipt:
            raise RankingUnavailable("Pinned Retail version changed.")
        _verify_tables(pin.receipt, published.tables)
        return QueryResult(_query_rows(published.tables, pin.query))

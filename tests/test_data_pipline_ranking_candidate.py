"""Synthetic contract tests with a separate SQLite minor-unit oracle."""

import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, localcontext

import pytest

from nl_mart import retail_ranking_candidate as ranking
from nl_mart.retail_ranking_candidate import (
    AggregateTables,
    ApprovedRankingReader,
    DailyGroup,
    DailyTotal,
    OracleResult,
    RankRow,
    RankingApprovalRequired,
    RankingQuery,
    RankingUnavailable,
    RetailEvent,
    SourceSnapshot,
    build_publication_candidate,
)


def day(value):
    return date.fromisoformat(value)


def money(cents):
    return Decimal(cents) / 100


SNAPSHOT = SourceSnapshot(17, "synthetic-retail-snapshot", day("2024-03-30"), day("2024-10-29"))
# Each instant is UTC. The last two numeric fields are quantity and integer price in cents.
LINES = (
    ("2024-03-29T23:59:59", "outside", "outside", "sale", 1, 900000),
    ("2024-03-30T00:00:00", "UK", "p1", "sale", 1, 20),
    ("2024-03-30T23:59:59", "UK", "p1", "sale", 1, 30),
    ("2024-03-31T00:00:00", "UK", "p1", "sale", 2, 600),
    ("2024-03-31T01:00:00", "UK", "p1", "cancel", -1, 300),
    ("2024-03-31T22:59:59", "FR", "p2", "sale", 1, 900),
    ("2024-03-31T23:00:00", "미기록", "p2", "sale", 1, 250),
    ("2024-04-01T08:00:00", None, "기타", "sale", 1, 400),
    ("2024-04-01T09:00:00", " ", "기타", "cancel", -1, 100),
    ("2024-04-02T08:00:00", "DE", " p2 ", "sale", 1, -75),
    ("2024-10-26T22:59:59", "UK", "p1", "sale", 1, 40),
    ("2024-10-26T23:00:00", "UK", "p1", "sale", 1, 50),
    ("2024-10-27T00:30:00", "UK", "p1", "sale", 1, 60),
    ("2024-10-27T01:30:00", "UK", "p1", "sale", 1, 70),
    ("2024-10-27T23:59:59", "UK", "p1", "sale", 1, 80),
    ("2024-10-28T00:00:00", "UK", "p1", "sale", 1, 90),
    ("2024-10-30T00:00:00", "outside", "outside", "sale", 1, 900000),
)
EVENTS = tuple(
    RetailEvent(f"private-event-{index}", datetime.fromisoformat(at).replace(tzinfo=UTC),
                product, country, kind, quantity, money(price))
    for index, (at, country, product, kind, quantity, price) in enumerate(LINES)
)


@pytest.fixture
def sql():
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE events(at, country, product, kind, quantity, price)")
        db.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?)", LINES)
        # Fixed 2024 transition instants independently map this fixture to London dates.
        db.execute("""
            CREATE VIEW london AS
            SELECT CASE WHEN at >= '2024-03-31T01:00:00' AND at < '2024-10-27T01:00:00'
                        THEN date(at, '+1 hour') ELSE date(at) END AS day,
                   nullif(trim(country), '') AS country, product,
                   quantity * price AS cents, kind = 'sale' AS sale
            FROM events
        """)
        yield db


@pytest.fixture
def expected(sql):
    dates = (SNAPSHOT.start.isoformat(), SNAPSHOT.end.isoformat())
    totals = sql.execute("""
        SELECT day, sum(cents), sum(sale) FROM london
        WHERE day BETWEEN ? AND ? GROUP BY day ORDER BY day
    """, dates)
    dimensions = []
    for dimension in ("country", "product"):
        groups = sql.execute(f"""
            SELECT day, {dimension}, sum(cents), sum(sale) FROM london
            WHERE day BETWEEN ? AND ? GROUP BY day, {dimension} ORDER BY day, {dimension}
        """, dates)
        dimensions.append(tuple(DailyGroup(day(at), key, money(cents), count)
                                for at, key, cents, count in groups))
    return OracleResult(SNAPSHOT, AggregateTables(
        tuple(DailyTotal(day(at), money(cents), count) for at, cents, count in totals),
        *dimensions,
    ))


@pytest.fixture
def candidate(expected):
    def read_events(snapshot):
        assert snapshot == SNAPSHOT
        yield from EVENTS

    return build_publication_candidate(SNAPSHOT, 41, read_events=read_events, expected=expected)


class FakeBoundary:
    def __init__(self, candidate):
        self.approved = {}
        self.versions = {}
        self.confirmed = set()
        self.loads = []
        self.reader = ApprovedRankingReader(
            approved_receipt=self.approved.get,
            load_version=self.load,
            is_confirmed=self.take_confirmation,
        )
        self.candidate = candidate

    def register(self):
        receipt = self.candidate.receipt
        result = self.candidate.approved_version(
            lambda candidate_receipt: self.approved.get(candidate_receipt.result_version)
            == candidate_receipt
        )
        self.versions[receipt.result_version] = result
        return result

    def approve(self):
        receipt = self.candidate.receipt
        self.approved[receipt.result_version] = receipt
        return self.register()

    def load(self, version):
        self.loads.append(version)
        return self.versions.get(version)

    def take_confirmation(self, pin):
        if pin not in self.confirmed:
            return False
        self.confirmed.remove(pin)
        return True

    def pin(self, query):
        return self.reader.pin(self.candidate.receipt.result_version, query)

    def query(self, query):
        pin = self.pin(query)
        self.confirmed.add(pin)
        return self.reader.read(pin)


MARCH_TO_APRIL = RankingQuery(day("2024-03-31"), day("2024-04-02"), grain="month")


def test_exact_approval_exposes_only_receipt_until_matched(candidate, expected):
    fake = FakeBoundary(candidate)
    receipt = candidate.receipt
    assert candidate.model_output() == {"status": "candidate_ready"}
    assert receipt.snapshot == SNAPSHOT
    assert receipt.snapshot.source_id == "online_retail_ii"
    assert receipt.result_version == 41
    assert receipt.quality_passed and receipt.oracle_matched
    assert len(receipt.input_fingerprint) == len(receipt.result_fingerprint) == 64

    with pytest.raises(RankingUnavailable):
        fake.pin(MARCH_TO_APRIL)
    with pytest.raises(RankingApprovalRequired):
        fake.register()
    with pytest.raises(RankingApprovalRequired):
        candidate.approved_version(lambda _: 1)

    for wrong in (
        replace(receipt, result_version=42),
        replace(receipt, snapshot=replace(SNAPSHOT, version=18)),
        replace(receipt, snapshot=replace(SNAPSHOT, snapshot_id="substituted-snapshot")),
        replace(receipt, input_fingerprint="0" * 64),
        replace(receipt, result_fingerprint="0" * 64),
    ):
        fake.approved[41] = wrong
        with pytest.raises(RankingApprovalRequired):
            fake.register()

    assert fake.loads == []
    assert fake.versions == {}
    published = fake.approve()
    assert published.tables == expected.tables
    assert "private-event-" not in repr(candidate) + repr(published)
    assert "outside" not in repr(published)


def test_pin_is_metadata_only_and_confirmation_binds_all_scope(candidate):
    fake = FakeBoundary(candidate)
    published = fake.approve()
    pin = fake.pin(MARCH_TO_APRIL)
    assert pin.receipt == published.receipt
    assert pin.query == MARCH_TO_APRIL
    with pytest.raises(RankingApprovalRequired):
        fake.reader.read(pin)
    fake.confirmed.add(pin)
    for change in (
        {"start": day("2024-03-30")}, {"end": day("2024-04-03")}, {"grain": "week"},
        {"dimension": "country", "top": 1}, {"measure": "sale_line_count"},
    ):
        with pytest.raises(RankingApprovalRequired):
            fake.reader.read(replace(pin, query=replace(pin.query, **change)))
    with pytest.raises(RankingApprovalRequired):
        fake.reader.read(replace(pin, receipt=replace(pin.receipt, result_version=42)))
    assert fake.loads == []

    latest = replace(published, receipt=replace(published.receipt, result_version=42))
    fake.approved[42] = latest.receipt
    fake.versions[42] = latest
    result = fake.reader.read(pin)
    assert result.rows == (
        DailyTotal(day("2024-03-01"), money(1800), 2),
        DailyTotal(day("2024-04-01"), money(475), 3),
    )
    assert result.model_output() == {"ok": True}
    assert "475" not in repr(result)
    assert fake.loads == [41]
    with pytest.raises(RankingApprovalRequired):
        fake.reader.read(pin)
    assert fake.loads == [41]


@pytest.mark.parametrize("tamper", [
    "no_registry_entry", "changed_registry", "no_artifact", "other_version",
    "changed_source", "totals", "countries", "products",
])
def test_missing_or_tampered_version_fails_closed(candidate, tamper):
    fake = FakeBoundary(candidate)
    published = fake.approve()
    pin = fake.pin(MARCH_TO_APRIL)
    fake.confirmed.add(pin)
    if tamper == "no_registry_entry":
        fake.approved.clear()
    elif tamper == "changed_registry":
        fake.approved[41] = replace(pin.receipt, input_fingerprint="0" * 64)
    elif tamper == "no_artifact":
        fake.versions.clear()
    elif tamper == "other_version":
        fake.versions[41] = replace(published, receipt=replace(pin.receipt, result_version=42))
    elif tamper == "changed_source":
        receipt = replace(pin.receipt, snapshot=replace(SNAPSHOT, version=18))
        fake.versions[41] = replace(published, receipt=receipt)
    else:
        # Removing any group could distort top and other despite an unchanged receipt.
        rows = getattr(published.tables, tamper)
        fake.versions[41] = replace(published, tables=replace(published.tables, **{tamper: rows[1:]}))

    with pytest.raises(RankingUnavailable):
        fake.reader.read(pin)

    assert fake.loads == ([] if tamper in ("no_registry_entry", "changed_registry") else [41])


def test_dst_and_sparse_period_totals(candidate):
    fake = FakeBoundary(candidate)
    fake.approve()

    for lookup, expected in (
        (RankingQuery(day("2024-03-31"), day("2024-03-31")),
         (DailyTotal(day("2024-03-31"), money(1800), 2),)),
        (RankingQuery(day("2024-10-27"), day("2024-10-27")),
         (DailyTotal(day("2024-10-27"), money(260), 4),)),
        (RankingQuery(day("2024-10-26"), day("2024-10-29"), grain="week"),
         (DailyTotal(day("2024-10-21"), money(300), 5),
          DailyTotal(day("2024-10-28"), money(90), 1))),
        (RankingQuery(day("2024-04-03"), day("2024-04-03")), ()),
    ):
        assert fake.query(lookup).rows == expected

    with pytest.raises(RankingUnavailable):
        fake.pin(RankingQuery(day("2024-10-29"), day("2024-10-30")))
    assert fake.loads == [41] * 4


@pytest.mark.parametrize("dimension", ["country", "product"])
@pytest.mark.parametrize("measure", ["net_amount", "sale_line_count"])
@pytest.mark.parametrize("top", [None, 1, 3, 20])
def test_rank_and_other_against_independent_sql(candidate, sql, dimension, measure, top):
    fake = FakeBoundary(candidate)
    fake.approve()
    query = replace(MARCH_TO_APRIL, dimension=dimension, measure=measure, top=top)
    limit = top if top is not None else 100
    order = "amount" if measure == "net_amount" else "lines"
    rows = sql.execute(f"""
        WITH groups AS (
            SELECT {dimension} AS key, sum(cents) AS amount, sum(sale) AS lines
            FROM london WHERE day BETWEEN ? AND ? GROUP BY {dimension}
        ), ranks AS (
            SELECT *, row_number() OVER (ORDER BY {order} DESC, key ASC) AS rank FROM groups
        )
        SELECT CASE WHEN key IS NULL THEN 'missing' ELSE 'group' END, key, amount, lines, rank
        FROM ranks WHERE rank <= ?
        UNION ALL
        SELECT 'other', NULL, sum(amount), sum(lines), ? + 1
        FROM ranks WHERE rank > ? HAVING count(*) > 0
        ORDER BY rank
    """, (query.start.isoformat(), query.end.isoformat(), limit, limit, limit))
    assert fake.query(query).rows == tuple(
        RankRow(kind, key, money(amount), count) for kind, key, amount, count, _ in rows
    )


def test_ties_missing_country_and_other_have_distinct_identities(candidate):
    fake = FakeBoundary(candidate)
    fake.approve()
    query = replace(MARCH_TO_APRIL, dimension="country", top=2)
    rows = fake.query(query).rows
    assert [(row.kind, row.key, row.net_amount) for row in rows] == [
        ("group", "FR", money(900)), ("group", "UK", money(900)), ("other", None, money(475)),
    ]
    countries = fake.query(replace(query, top=None)).rows
    assert [(row.kind, row.key, row.label) for row in countries if row.label == "미기록"] == [
        ("missing", None, "미기록"), ("group", "미기록", "미기록"),
    ]
    assert rows[-1].label == "기타"
    products = fake.query(replace(query, dimension="product", top=None)).rows
    assert {row.key for row in products} == {"p1", "p2", " p2 ", "기타"}
    ranked_products = fake.query(replace(query, dimension="product", top=3)).rows
    assert [(row.kind, row.key) for row in ranked_products if row.label == "기타"] == [
        ("group", "기타"), ("other", None),
    ]


@pytest.mark.parametrize("change", [
    {"top": 0}, {"top": 21}, {"top": True}, {"top": "2"}, {"grain": "hour"},
    {"dimension": "customer_id"}, {"measure": "orders"}, {"start": day("2024-05-01")},
])
def test_invalid_query_is_rejected_before_lookup(candidate, change):
    def unexpected(_):
        pytest.fail("Unexpected access before query validation")

    reader = ApprovedRankingReader(
        approved_receipt=unexpected, load_version=unexpected, is_confirmed=unexpected,
    )
    with pytest.raises(ValueError, match="query scope"):
        reader.pin(41, replace(MARCH_TO_APRIL, **({"dimension": "country"} | change)))
    with pytest.raises(ValueError, match="query scope"):
        reader.pin(41, replace(MARCH_TO_APRIL, top=2))


@pytest.mark.parametrize("change", [
    {"event_id": ""}, {"product_id": "x" * (ranking.MAX_KEY_LENGTH + 1)},
    {"quantity": 1.1}, {"quantity": True}, {"quantity": 10**19},
    {"unit_price": Decimal("NaN")}, {"unit_price": Decimal("1e-99")},
    {"row_type": "unknown"}, {"at_utc": datetime(2024, 3, 31)},
])
def test_quality_rejects_invalid_event(expected, change):
    with pytest.raises(ValueError, match="invalid|Invalid"):
        build_publication_candidate(
            SNAPSHOT, 41, read_events=lambda _: (replace(EVENTS[3], **change),),
            expected=expected,
        )


def test_quality_checks_unique_event_ids_and_bounded_iteration(expected, monkeypatch):
    duplicate = replace(EVENTS[4], event_id=EVENTS[3].event_id)
    with pytest.raises(ValueError, match="keys must be unique"):
        build_publication_candidate(SNAPSHOT, 41, read_events=lambda _: (EVENTS[3], duplicate),
                                    expected=expected)

    monkeypatch.setattr(ranking, "MAX_EVENTS", 1)
    empty = replace(expected, tables=AggregateTables((), (), ()))

    def events(_):
        yield EVENTS[3]
        yield EVENTS[4]
        pytest.fail("Candidate read beyond the sentinel event")

    with pytest.raises(ValueError, match="event limit"):
        build_publication_candidate(SNAPSHOT, 41, read_events=events, expected=empty)


@pytest.mark.parametrize("change", [
    {"version": 0}, {"version": True}, {"snapshot_id": ""}, {"source_id": "another_source"},
    {"end": SNAPSHOT.start + timedelta(days=ranking.MAX_DAYS)},
])
def test_source_identity_and_date_limits_are_checked_before_read(expected, change):
    def unexpected(_):
        pytest.fail("Invalid source snapshot triggered a read")

    with pytest.raises(ValueError, match="snapshot or result version"):
        build_publication_candidate(replace(SNAPSHOT, **change), 41,
                                    read_events=unexpected, expected=expected)
    with pytest.raises(ValueError, match="snapshot or result version"):
        build_publication_candidate(SNAPSHOT, True, read_events=unexpected, expected=expected)
    with pytest.raises(ValueError, match="exact source snapshot"):
        wrong_snapshot = replace(SNAPSHOT, snapshot_id="different-snapshot")
        build_publication_candidate(SNAPSHOT, 41, read_events=unexpected,
                                    expected=replace(expected, snapshot=wrong_snapshot))


@pytest.mark.parametrize("table", ["totals", "countries", "products"])
def test_independent_oracle_must_match_every_table(expected, table):
    rows = getattr(expected.tables, table)
    changed = replace(rows[0], sale_line_count=rows[0].sale_line_count + 1)
    tables = replace(expected.tables, **{table: (changed, *rows[1:])})
    with pytest.raises(ValueError, match="disagree with the independent oracle"):
        build_publication_candidate(SNAPSHOT, 41, read_events=lambda _: EVENTS,
                                    expected=replace(expected, tables=tables))


def test_fingerprints_bind_exact_snapshot_identity_input_and_aggregate(candidate, expected):
    repeat = build_publication_candidate(SNAPSHOT, 41, read_events=lambda _: iter(EVENTS),
                                         expected=expected)
    assert repeat.receipt == candidate.receipt
    changed_events = (replace(EVENTS[0], event_id="different-out-of-range-event"), *EVENTS[1:])
    changed_input = build_publication_candidate(SNAPSHOT, 41, read_events=lambda _: changed_events,
                                                expected=expected)
    assert changed_input.receipt.input_fingerprint != candidate.receipt.input_fingerprint
    assert changed_input.receipt.result_fingerprint == candidate.receipt.result_fingerprint

    later = replace(SNAPSHOT, version=SNAPSHOT.version + 1)
    new_source = build_publication_candidate(later, 42, read_events=lambda _: EVENTS,
                                             expected=replace(expected, snapshot=later))
    assert new_source.receipt.input_fingerprint != candidate.receipt.input_fingerprint
    assert new_source.receipt.result_fingerprint == candidate.receipt.result_fingerprint


def test_decimal_precision_and_signed_values_ignore_ambient_context():
    at = day("2024-03-31")
    base = RetailEvent("one", datetime(2024, 3, 31, tzinfo=UTC), "p", "FR", "sale",
                       Decimal("123456789012345678"), Decimal("1.000000001"))
    cancel = replace(base, event_id="two", row_type="cancel", quantity=-1, unit_price=Decimal("0.01"))
    net = Decimal("123456789135802467.002345678")
    expected = OracleResult(SNAPSHOT, AggregateTables(
        (DailyTotal(at, net, 1),), (DailyGroup(at, "FR", net, 1),), (DailyGroup(at, "p", net, 1),),
    ))
    with localcontext() as ambient:
        ambient.prec = 2
        candidate = build_publication_candidate(
            SNAPSHOT, 41, read_events=lambda _: (base, cancel), expected=expected,
        )
        fake = FakeBoundary(candidate)
        fake.approve()
        assert fake.query(RankingQuery(at, at)).rows == (DailyTotal(at, net, 1),)

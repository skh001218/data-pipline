from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import psycopg
import pytest
from psycopg import sql

from nl_mart.stage2_gold_store import (
    PublicationConflict,
    PublicationVersion,
    create_stage2_gold_store,
    provision_stage2_gold_store,
)
from test_stage2_gold_store import END, ENROLLMENT, METRIC, START, TARGET, allow
from test_stage2_gold_store import postgres, service  # noqa: F401 - shared disposable fixtures


COLUMN = "Product's category"
POLICY = "a" * 64
OTHER_POLICY = "b" * 64
WATERMARK = datetime(2025, 12, 31, 23, 17, 25, 123456, tzinfo=timezone(timedelta(hours=9)))
DAY = START.isoformat()
ROWS = [
    (END.isoformat(), "게임", Decimal("-0.010")),
    (DAY, "action", Decimal("123456789012345678901234567890.1234567890")),
    (DAY, "Action", Decimal("0")),
    (DAY, "Player's choice", Decimal("1.250")),
]


def unexpected_connection():
    pytest.fail("unexpected connection")


def make_store(connect_read=unexpected_connection, connect_write=unexpected_connection, **overrides):
    options = dict(target=TARGET, metric_id=METRIC, category_column=COLUMN)
    return create_stage2_gold_store(
        overrides.pop("enrollment", ENROLLMENT), **(options | overrides),
        connect_read=connect_read, connect_write=connect_write,
    )


def publish(store, rows=ROWS, *, key="review", authorize=allow, **metadata):
    return store.publish_and_register(TARGET, rows, before_commit=authorize, idempotency_key=key, **metadata)


@pytest.fixture
def category_service(service, postgres):
    legacy, _, _, _, _ = service
    admin, params = postgres
    schema = ENROLLMENT.gold_target
    state, versions, daily = (
        sql.Identifier(schema, "stage2_category_" + suffix) for suffix in ("state", "versions", "daily")
    )

    def provision(category_column=COLUMN):
        provision_stage2_gold_store(
            ENROLLMENT, target=TARGET, metric_id=METRIC, category_column=category_column,
            connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
        )

    def connect_store(**overrides):
        return make_store(
            lambda: psycopg.connect(**params, user="stage2_reader"),
            lambda: psycopg.connect(**params, user="stage2_writer", autocommit=True),
            **overrides,
        )

    with pytest.raises(PublicationConflict):
        connect_store().read_committed(TARGET)
    provision()
    admin.execute(sql.SQL("GRANT SELECT ON {}, {}, {} TO stage2_reader").format(state, versions, daily))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {} TO stage2_writer").format(state, versions))
    admin.execute(sql.SQL("GRANT INSERT ON {}, {} TO stage2_writer").format(versions, daily))
    admin.execute(sql.SQL("""
        GRANT UPDATE (committed_version, registered_version) ON {} TO stage2_writer
    """).format(state))
    return connect_store, provision, legacy, admin, state, versions, daily


def test_category_release_coexists_with_legacy_contract(category_service):
    connect_store, provision, legacy, admin, state, _, _ = category_service
    legacy_release = publish(legacy, [(DAY, Decimal("7.50"))])
    store = connect_store()
    release = publish(store, data_as_of=WATERMARK, category_policy_sha256=POLICY)
    assert store.read_committed(TARGET) == store.read_registered(METRIC) == release
    assert legacy.read_committed(TARGET) == legacy.read_registered(METRIC) == legacy_release
    assert legacy.read_rows(legacy_release, START, END) == [{"day": START, "total": Decimal("7.50")}]
    assert release.version == legacy_release.version == 1

    assert publish(
        store, reversed(ROWS), data_as_of=WATERMARK.astimezone(UTC), category_policy_sha256=POLICY,
    ) == release
    rows = store.read_category_rows(release, START, END, category_policy_sha256=POLICY)
    assert rows == [
        {"day": START, "category": "Action", "total": Decimal("0")},
        {"day": START, "category": "Player's choice", "total": Decimal("1.250")},
        {"day": START, "category": "action", "total": ROWS[1][2]},
        {"day": END, "category": "게임", "total": Decimal("-0.010")},
    ]
    assert all(type(row["total"]) is Decimal for row in rows)
    assert str(rows[1]["total"]) == "1.250"
    assert store.read_category_rows(release, END, END, category_policy_sha256=POLICY) == rows[-1:]
    assert store.read_category_rows(release, date(2025, 1, 1), date(2025, 1, 2), category_policy_sha256=POLICY) == []
    assert store.read_data_as_of(release, category_policy_sha256=POLICY) == WATERMARK

    for operation in (
        lambda: store.read_rows(release, START, END),
        lambda: legacy.read_category_rows(legacy_release, START, END),
        lambda: legacy.read_data_as_of(legacy_release),
        lambda: legacy.read_rows(release, START, END),
        lambda: store.read_category_rows(legacy_release, START, END, category_policy_sha256=POLICY),
    ):
        with pytest.raises(PublicationConflict):
            operation()

    with pytest.raises(psycopg.errors.DuplicateTable):
        provision("Other column")
    with pytest.raises(psycopg.errors.CheckViolation):
        admin.execute(sql.SQL("UPDATE {} SET category_column = %s").format(state), ("Other column",))
    wrong_store = connect_store(category_column="Other column")
    for operation in (
        lambda: wrong_store.read_committed(TARGET),
        lambda: wrong_store.read_registered(METRIC),
        lambda: wrong_store.read_category_rows(release, START, END, category_policy_sha256=POLICY),
        lambda: wrong_store.read_data_as_of(release, category_policy_sha256=POLICY),
        lambda: wrong_store.register(TARGET, release, before_commit=allow),
        lambda: publish(wrong_store, key="wrong"),
    ):
        with pytest.raises(PublicationConflict):
            operation()


def test_category_policy_receipt_and_source_isolation(category_service):
    connect_store, _, _, admin, _, versions, daily = category_service
    store = connect_store()
    release = publish(store, data_as_of=WATERMARK, category_policy_sha256=POLICY)
    restarted = connect_store()
    for receipt, policy in (
        (release, OTHER_POLICY), (release, None), (replace(release, ref="forged"), POLICY),
        (replace(release, checksum=OTHER_POLICY), POLICY), (replace(release, version=2), POLICY),
    ):
        with pytest.raises(PublicationConflict):
            restarted.read_category_rows(receipt, START, END, category_policy_sha256=policy)
        with pytest.raises(PublicationConflict):
            restarted.read_data_as_of(receipt, category_policy_sha256=policy)
    for metadata in (
        dict(data_as_of=WATERMARK, category_policy_sha256=OTHER_POLICY),
        dict(data_as_of=WATERMARK + timedelta(seconds=1), category_policy_sha256=POLICY),
        dict(data_as_of=WATERMARK),
    ):
        with pytest.raises(PublicationConflict, match="Idempotency"):
            publish(restarted, **metadata)

    changed = replace(ENROLLMENT, source=replace(ENROLLMENT.source, silver_identity="snapshot-2"))
    newer_source = connect_store(enrollment=changed)
    assert newer_source.read_registered(METRIC) is None
    with pytest.raises(PublicationConflict):
        newer_source.read_category_rows(release, START, END, category_policy_sha256=POLICY)
    with pytest.raises(PublicationConflict):
        newer_source.read_data_as_of(release, category_policy_sha256=POLICY)
    with pytest.raises(PublicationConflict, match="Idempotency"):
        publish(newer_source, data_as_of=WATERMARK, category_policy_sha256=POLICY)

    with pytest.raises(psycopg.errors.UniqueViolation):
        admin.execute(sql.SQL("""
            INSERT INTO {} (version, day, category, total) VALUES (%s, %s, %s, %s)
        """).format(daily), (release.version, DAY, "action", Decimal("9")))

    checks = []

    def deny_commit():
        assert store.read_data_as_of(release, category_policy_sha256=POLICY) == WATERMARK
        checks.append(True)
        return len(checks) == 1

    with pytest.raises(PermissionError):
        publish(newer_source, [], key="next", authorize=deny_commit, data_as_of=WATERMARK,
                category_policy_sha256=OTHER_POLICY)
    assert len(checks) == 2
    assert admin.execute(sql.SQL("SELECT version, category_policy_sha256 FROM {}").format(versions)).fetchall() == [
        (release.version, POLICY),
    ]
    second = publish(newer_source, [], key="next")
    assert second.version == release.version + 1
    assert newer_source.read_category_rows(second, START, END) == []
    with pytest.raises(PublicationConflict, match="no source watermark"):
        newer_source.read_data_as_of(second)
    with pytest.raises(PublicationConflict):
        store.read_data_as_of(release, category_policy_sha256=POLICY)


def test_category_reader_fails_closed_above_limit(category_service):
    connect_store, _, _, admin, _, _, daily = category_service
    store = connect_store()
    release = publish(store, [], data_as_of=WATERMARK, category_policy_sha256=POLICY)
    admin.execute(sql.SQL("""
        INSERT INTO {} (version, day, category, total)
        SELECT %s, %s, n::text, 1 FROM generate_series(1, 20000) AS n
    """).format(daily), (release.version, START))
    assert len(store.read_category_rows(release, START, END, category_policy_sha256=POLICY)) == 20_000
    admin.execute(sql.SQL("""
        INSERT INTO {} (version, day, category, total) VALUES (%s, %s, %s, 1)
    """).format(daily), (release.version, END, "another"))
    with pytest.raises(PublicationConflict, match="row limit"):
        store.read_category_rows(release, START, END, category_policy_sha256=POLICY)
    assert len(store.read_category_rows(release, START, START, category_policy_sha256=POLICY)) == 20_000


@pytest.mark.parametrize("overrides", [
    {"category_column": ""},
    {"category_column": " category"},
    {"category_column": "x" * 101},
    {"category_column": True},
    {"measure_names": ("count",)},
])
def test_invalid_category_contract_fails_before_connecting(overrides):
    with pytest.raises(ValueError, match="category column"):
        make_store(**overrides)
    with pytest.raises(ValueError, match="category column"):
        provision_stage2_gold_store(
            ENROLLMENT, target=TARGET, metric_id=METRIC, connect=unexpected_connection,
            **({"category_column": COLUMN} | overrides),
        )


@pytest.mark.parametrize("rows", [
    [ROWS[0], ROWS[0]],
    [(START, "action", Decimal("1"))],
    [("20260101", "action", Decimal("1"))],
    [(DAY, "", Decimal("1"))],
    [(DAY, " action", Decimal("1"))],
    [(DAY, "line\nbreak", Decimal("1"))],
    [(DAY, "가" * 101, Decimal("1"))],
    [(DAY, ["action"], Decimal("1"))],
    [(DAY, "action", Decimal("NaN"))],
    [(DAY, "action", Decimal("Infinity"))],
    [(DAY, "action", 1)],
    [(DAY, Decimal("1"))],
])
def test_invalid_category_rows_fail_before_connecting(rows):
    with pytest.raises(ValueError):
        publish(make_store(), rows)


@pytest.mark.parametrize("metadata", [
    {"category_policy_sha256": "A" * 64},
    {"category_policy_sha256": "a" * 63},
    {"category_policy_sha256": True},
    {"data_as_of": WATERMARK.replace(tzinfo=None)},
    {"data_as_of": WATERMARK.isoformat()},
])
def test_invalid_category_metadata_fails_before_connecting(metadata):
    with pytest.raises(ValueError):
        publish(make_store(), **metadata)


def test_category_reader_validates_inputs_before_connecting():
    store = make_store()
    receipt = PublicationVersion(1, "ref", POLICY)
    with pytest.raises(ValueError, match="range"):
        store.read_category_rows(receipt, END, START)
    with pytest.raises(ValueError, match="receipt"):
        store.read_data_as_of(1)
    with pytest.raises(ValueError, match="policy digest"):
        store.read_category_rows(receipt, START, END, category_policy_sha256="a" * 65)
    with pytest.raises(ValueError, match="policy digest"):
        store.read_data_as_of(receipt, category_policy_sha256="a" * 65)


def test_category_publication_requires_atomic_registration():
    with pytest.raises(ValueError, match="publish_and_register"):
        make_store().publish(TARGET, [], before_commit=allow, idempotency_key="separate")
    with pytest.raises(ValueError, match="category store"):
        publish(make_store(category_column=None), [], category_policy_sha256=POLICY)
    with pytest.raises(ValueError, match="category store"):
        publish(make_store(category_column=None), [], data_as_of=WATERMARK)

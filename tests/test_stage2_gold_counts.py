from contextlib import contextmanager
from dataclasses import replace
from datetime import date
from decimal import Decimal

import psycopg
import pytest
from psycopg import sql

from nl_mart.stage2_gold_store import PublicationConflict, create_stage2_gold_store, provision_stage2_gold_store
from test_stage2_gold_store import END, ENROLLMENT, METRIC, START, TARGET, allow
from test_stage2_gold_store import postgres  # noqa: F401 - shared disposable fixture


NAMES = ("sessions", "Player's count")
ROWS = [
    (END.isoformat(), {NAMES[0]: 0, NAMES[1]: 10**40}),
    (START.isoformat(), {NAMES[1]: 2, NAMES[0]: 1}),
]


@contextmanager
def provisioned(postgres, names=NAMES):
    admin, params = postgres
    enrollment = ENROLLMENT
    schema = sql.Identifier(enrollment.gold_target)
    versions = sql.Identifier(enrollment.gold_target, "stage2_versions")
    state = sql.Identifier(enrollment.gold_target, "stage2_state")
    daily = sql.Identifier(enrollment.gold_target, "stage2_daily")

    def provision(measure_names):
        provision_stage2_gold_store(
            enrollment, target=TARGET, metric_id=METRIC, measure_names=measure_names,
            connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
        )

    def make_store(measure_names=names, *, source=enrollment.source):
        return create_stage2_gold_store(
            replace(enrollment, source=source), target=TARGET, metric_id=METRIC, measure_names=measure_names,
            connect_read=lambda: psycopg.connect(**params, user="stage2_reader"),
            connect_write=lambda: psycopg.connect(**params, user="stage2_writer", autocommit=True),
        )

    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))
    try:
        provision(names)
        admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO stage2_reader, stage2_writer").format(schema))
        admin.execute(sql.SQL("GRANT SELECT ON {}, {}, {} TO stage2_reader").format(state, versions, daily))
        admin.execute(sql.SQL("GRANT SELECT ON {}, {} TO stage2_writer").format(state, versions))
        admin.execute(sql.SQL("GRANT INSERT ON {}, {} TO stage2_writer").format(versions, daily))
        admin.execute(sql.SQL("""
            GRANT UPDATE (committed_version, registered_version) ON {} TO stage2_writer
        """).format(state))
        yield make_store, provision, state, versions, daily
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def publish(store, rows=ROWS, *, key="initial", authorize=allow):
    return store.publish_and_register(TARGET, rows, before_commit=authorize, idempotency_key=key)


def test_count_release_reads_exact_named_values_and_replays(postgres):
    with provisioned(postgres) as (make_store, _, _, _, _):
        store = make_store()
        assert store.read_committed(TARGET) is None
        assert store.read_registered(METRIC) is None
        first = publish(store)
        assert store.read_committed(TARGET) == store.read_registered(METRIC) == first
        reordered = [(day, dict(reversed(list(values.items())))) for day, values in reversed(ROWS)]
        assert publish(store, reordered) == first
        results = store.read_rows(first, START, END)
        assert results == [
            {"day": START, NAMES[0]: 1, NAMES[1]: 2},
            {"day": END, NAMES[0]: 0, NAMES[1]: 10**40},
        ]
        assert all(tuple(row) == ("day", *NAMES) for row in results)
        assert all(type(row[name]) is int for row in results for name in NAMES)
        assert store.read_rows(first, date(2026, 1, 3), date(2026, 1, 4)) == []

        changed = [(START.isoformat(), dict.fromkeys(NAMES, 3))]
        with pytest.raises(PublicationConflict, match="Idempotency"):
            publish(store, changed)
        for receipt in (replace(first, ref="different"), replace(first, checksum="a" * 64)):
            with pytest.raises(PublicationConflict):
                store.read_rows(receipt, START, END)
        newer_source = replace(ENROLLMENT.source, version=2)
        other_store = make_store(source=newer_source)
        assert other_store.read_committed(TARGET) is None
        with pytest.raises(PublicationConflict):
            other_store.read_rows(first, START, END)

        second = publish(store, changed, key="next")
        assert second.version == first.version + 1
        assert publish(store) == first
        assert store.read_committed(TARGET) == store.read_registered(METRIC) == second
        with pytest.raises(PublicationConflict):
            store.read_rows(first, START, END)


def test_count_authorization_and_registry_failure_roll_back(postgres):
    admin, _ = postgres
    with provisioned(postgres) as (make_store, _, state, versions, daily):
        store = make_store()
        first = publish(store)
        checks = []

        def deny_commit():
            assert store.read_committed(TARGET) == store.read_registered(METRIC) == first
            checks.append(True)
            return len(checks) == 1

        with pytest.raises(PermissionError):
            publish(store, [], key="next", authorize=deny_commit)
        assert len(checks) == 2
        admin.execute(sql.SQL("REVOKE UPDATE (registered_version) ON {} FROM stage2_writer").format(state))
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            publish(store, key="next")
        assert store.read_committed(TARGET) == store.read_registered(METRIC) == first
        assert admin.execute(sql.SQL("SELECT version FROM {}").format(versions)).fetchall() == [(1,)]
        assert admin.execute(sql.SQL("SELECT count(*) FROM {}").format(daily)).fetchone() == (len(ROWS),)
        admin.execute(sql.SQL("GRANT UPDATE (registered_version) ON {} TO stage2_writer").format(state))
        second = publish(store, [], key="next")
        assert store.read_committed(TARGET) == store.read_registered(METRIC) == second
        assert store.read_rows(second, START, END) == []


@pytest.mark.parametrize("names", [NAMES, ()])
def test_count_and_sum_modes_cannot_share_a_provisioned_schema(postgres, names):
    with provisioned(postgres, names) as (make_store, provision, _, _, _):
        store = make_store()
        first = publish(store, [])
        wrong_names = () if names else NAMES
        with pytest.raises(psycopg.errors.DuplicateTable):
            provision(wrong_names)
        wrong_store = make_store(wrong_names)
        for operation in (
            lambda: wrong_store.read_committed(TARGET),
            lambda: wrong_store.read_registered(METRIC),
            lambda: wrong_store.read_rows(first, START, END),
            lambda: wrong_store.register(TARGET, first, before_commit=allow),
            lambda: publish(wrong_store, [], key="wrong"),
        ):
            with pytest.raises(PublicationConflict):
                operation()
        assert store.read_committed(TARGET) == store.read_registered(METRIC) == first


def test_count_contract_is_immutable_and_included_in_checksums(postgres):
    admin, _ = postgres
    with provisioned(postgres) as (make_store, _, state, _, _):
        store = make_store()
        first = publish(store, [])
        assert admin.execute(sql.SQL("SELECT measure_names FROM {}").format(state)).fetchone() == (list(NAMES),)
        for wrong_names in (NAMES[::-1], (NAMES[0], "Other count"), NAMES[:1]):
            wrong_store = make_store(wrong_names)
            with pytest.raises(PublicationConflict):
                wrong_store.read_committed(TARGET)
            with pytest.raises(PublicationConflict):
                wrong_store.read_rows(first, START, END)
            with pytest.raises(PublicationConflict):
                publish(wrong_store, [], key="wrong")
            with pytest.raises(psycopg.errors.CheckViolation):
                admin.execute(sql.SQL("UPDATE {} SET measure_names = %s").format(state), (list(wrong_names),))

    checksums = {first.checksum}
    for names in (NAMES[::-1], ("Other count",), ()):
        with provisioned(postgres, names) as (make_store, _, _, _, _):
            checksums.add(publish(make_store(), []).checksum)
    assert len(checksums) == 4


def test_single_count_contract(postgres):
    with provisioned(postgres, ("sessions",)) as (make_store, _, _, _, _):
        store = make_store()
        release = publish(store, [(START.isoformat(), {"sessions": 4})])
        assert store.read_rows(release, START, END) == [{"day": START, "sessions": 4}]


def unexpected_connection():
    pytest.fail("unexpected connection")


@pytest.mark.parametrize("names", [("day",), ("same", "same"), ("",), (" a",), (True,), ["sessions"]])
def test_invalid_count_names_fail_before_connecting(names):
    with pytest.raises(ValueError, match="measurement names"):
        provision_stage2_gold_store(
            ENROLLMENT, target=TARGET, metric_id=METRIC, measure_names=names, connect=unexpected_connection,
        )
    with pytest.raises(ValueError, match="measurement names"):
        create_stage2_gold_store(
            ENROLLMENT, target=TARGET, metric_id=METRIC, measure_names=names,
            connect_read=unexpected_connection, connect_write=unexpected_connection,
        )


@pytest.mark.parametrize("rows", [
    [(START.isoformat(), {NAMES[0]: 1})],
    [(START.isoformat(), dict.fromkeys((*NAMES, "extra"), 1))],
    [(START.isoformat(), dict.fromkeys((*NAMES, "day"), 1))],
    [(START.isoformat(), {NAMES[0]: -1, NAMES[1]: 0})],
    [(START.isoformat(), {NAMES[0]: True, NAMES[1]: 0})],
    [(START.isoformat(), {NAMES[0]: Decimal("1"), NAMES[1]: 0})],
    [(START.isoformat(), 1)],
    [(START, dict.fromkeys(NAMES, 1))],
    [("20260101", dict.fromkeys(NAMES, 1))],
    [ROWS[0], ROWS[0]],
])
def test_invalid_count_rows_fail_before_connecting(rows):
    store = create_stage2_gold_store(
        ENROLLMENT, target=TARGET, metric_id=METRIC, measure_names=NAMES,
        connect_read=unexpected_connection, connect_write=unexpected_connection,
    )
    with pytest.raises(ValueError):
        publish(store, rows)


def test_count_publication_requires_atomic_registration():
    store = create_stage2_gold_store(
        ENROLLMENT, target=TARGET, metric_id=METRIC, measure_names=NAMES,
        connect_read=unexpected_connection, connect_write=unexpected_connection,
    )
    with pytest.raises(ValueError, match="publish_and_register"):
        store.publish(TARGET, [], before_commit=allow, idempotency_key="separate")

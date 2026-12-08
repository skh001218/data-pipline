import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, replace
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from nl_mart.local_publication import MartTarget
from nl_mart.stage2_gold_store import (
    PublicationConflict,
    PublicationVersion,
    create_stage2_gold_store,
    provision_stage2_gold_store,
)
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource


# Hyphen and uppercase exercise literal identifier quoting. The mart and
# idempotency key exercise bound text containing punctuation.
ENROLLMENT = PublicationEnrollment(
    PublicationSource("Order-feed", 1, "silver.shipments", "snapshot-1"), "gold_Order-feed",
)
TARGET = MartTarget("Order-feed", "O'Reilly.daily")
METRIC = "example.daily_total"
START = date(2026, 1, 1)
END = date(2026, 1, 2)
ROWS = (
    (END.isoformat(), -10**35),
    (START.isoformat(), Decimal("123456789012345678901234567890.1234567890")),
    ("2026-01-03", Decimal("0.010")),
)


def allow():
    return True


@pytest.fixture(scope="module")
def postgres():
    """Start a fresh network-disabled PostgreSQL with a private Unix socket."""
    if shutil.which("docker") is None:
        pytest.skip("requires Docker on the local Unix socket and a cached postgres:18.7 image")
    docker = ["docker", "--host", "unix:///var/run/docker.sock"]
    image = "postgres:18.7"
    if subprocess.run(docker + ["image", "inspect", image], capture_output=True, timeout=5).returncode:
        pytest.skip("requires Docker on the local Unix socket and a cached postgres:18.7 image")

    with TemporaryDirectory(prefix="stage2-gold-") as directory:
        socket = Path(directory)
        socket.chmod(0o777)
        name = f"stage2-gold-{uuid4().hex}"
        try:
            subprocess.run(docker + [
                "run", "-d", "--rm", "--name", name, "--pull", "never", "--network", "none",
                "--user", "postgres", "--tmpfs", "/fixture:uid=999,gid=999",
                "--mount", f"type=bind,src={socket},dst=/socket",
                "--entrypoint", "sh", image, "-ceu",
                "initdb -D /fixture/data --no-locale --encoding=UTF8 "
                "--auth-local=trust --auth-host=reject >/dev/null; "
                "exec postgres -D /fixture/data -h '' -k /socket",
            ], check=True, capture_output=True, timeout=20)
            params = dict(host=str(socket), hostaddr="", port=5432, dbname="postgres",
                          sslmode="disable", connect_timeout=2)
            deadline = monotonic() + 15
            while True:
                try:
                    admin = psycopg.connect(**params, user="postgres", autocommit=True)
                    break
                except psycopg.OperationalError:
                    if monotonic() > deadline:
                        logs = subprocess.run(docker + ["logs", name], capture_output=True,
                                              text=True, timeout=5)
                        pytest.fail("Disposable PostgreSQL failed to start\n" + logs.stderr)
                    sleep(0.1)
            with admin:
                admin.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
                admin.execute("CREATE ROLE stage2_reader LOGIN")
                admin.execute("CREATE ROLE stage2_writer LOGIN")
                admin.execute("CREATE ROLE stage2_provisioner LOGIN")
                yield admin, params
        finally:
            subprocess.run(docker + ["rm", "-f", name], capture_output=True, timeout=15)


@pytest.fixture
def service(postgres):
    admin, params = postgres
    schema = sql.Identifier(ENROLLMENT.gold_target)
    state = sql.Identifier(ENROLLMENT.gold_target, "stage2_state")
    versions = sql.Identifier(ENROLLMENT.gold_target, "stage2_versions")
    daily = sql.Identifier(ENROLLMENT.gold_target, "stage2_daily")
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))
    try:
        provision_stage2_gold_store(
            ENROLLMENT, target=TARGET, metric_id=METRIC,
            connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
        )
        admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO stage2_reader, stage2_writer").format(schema))
        admin.execute(sql.SQL("GRANT SELECT ON {}, {}, {} TO stage2_reader").format(state, versions, daily))
        admin.execute(sql.SQL("GRANT SELECT ON {}, {} TO stage2_writer").format(state, versions))
        admin.execute(sql.SQL("GRANT INSERT ON {}, {} TO stage2_writer").format(versions, daily))
        admin.execute(sql.SQL("""
            GRANT UPDATE (committed_version, registered_version) ON {} TO stage2_writer
        """).format(state))

        def make_store(enrollment=ENROLLMENT, target=TARGET, metric_id=METRIC):
            return create_stage2_gold_store(
                enrollment, target=target, metric_id=metric_id,
                connect_read=lambda: psycopg.connect(**params, user="stage2_reader"),
                connect_write=lambda: psycopg.connect(**params, user="stage2_writer", autocommit=True),
            )

        yield make_store(), make_store, admin, versions, daily
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def test_publish_register_and_read_exact_release(service):
    store, _, _, _, _ = service
    assert store.read_committed(TARGET) is None
    assert store.read_registered(METRIC) is None
    with pytest.raises(PublicationConflict):
        store.read_rows(PublicationVersion(1, "guessed", "a" * 64), START, END)

    key = "review' -- 1"
    version = store.publish(TARGET, ROWS, before_commit=allow, idempotency_key=key)
    assert version.version == 1
    assert store.publish(TARGET, reversed(ROWS), before_commit=lambda: None, idempotency_key=key) == version
    with pytest.raises(FrozenInstanceError):
        version.ref = "changed"
    assert store.read_committed(TARGET) == version
    assert store.read_registered(METRIC) is None
    with pytest.raises(PublicationConflict):
        store.read_rows(version, START, END)

    for mismatched in (replace(version, version=2), replace(version, ref="other"),
                       replace(version, checksum="a" * 64)):
        with pytest.raises(PublicationConflict):
            store.register(TARGET, mismatched, before_commit=allow)

    assert store.register(TARGET, version, before_commit=allow) == version
    assert store.register(TARGET, version, before_commit=allow) == version
    assert store.read_registered(METRIC) == version
    assert store.read_registered("other.metric") is None
    assert store.read_rows(version, START, END) == [
        {"day": START, "total": ROWS[1][1]},
        {"day": END, "total": Decimal(ROWS[0][1])},
    ]
    assert store.read_rows(version, END, END) == [{"day": END, "total": Decimal(ROWS[0][1])}]
    assert store.read_rows(version, date(2026, 1, 4), date(2026, 1, 5)) == []
    with pytest.raises(PublicationConflict):
        store.read_rows(replace(version, checksum="a" * 64), START, END)


def test_commit_rechecks_and_rollback(service):
    store, _, admin, versions, daily = service
    initial = store.publish(TARGET, ROWS, before_commit=allow, idempotency_key="initial")
    store.register(TARGET, initial, before_commit=allow)

    def deny():
        # SQL writes have been staged, but the other connection sees the old head.
        assert store.read_committed(TARGET) == initial
        assert store.read_registered(METRIC) == initial
        return False

    with pytest.raises(PermissionError):
        store.publish(TARGET, [(START, 7)], before_commit=deny, idempotency_key="next")
    assert store.read_committed(TARGET) == initial
    assert store.read_registered(METRIC) == initial
    assert admin.execute(sql.SQL("SELECT version FROM {}").format(versions)).fetchall() == [(1,)]
    assert admin.execute(sql.SQL("SELECT count(*) FROM {}").format(daily)).fetchone() == (len(ROWS),)

    newer = store.publish(TARGET, [], before_commit=allow, idempotency_key="next")
    assert newer.version == 2
    assert store.read_registered(METRIC) is None
    assert store.publish(TARGET, ROWS, before_commit=allow, idempotency_key="initial") == initial
    assert store.read_committed(TARGET) == newer
    with pytest.raises(PermissionError):
        store.publish(TARGET, ROWS, before_commit=lambda: False, idempotency_key="initial")
    with pytest.raises(PublicationConflict):
        store.register(TARGET, initial, before_commit=allow)
    with pytest.raises(PublicationConflict):
        store.read_rows(initial, START, END)

    def revoked():
        raise PermissionError("authorization changed")

    with pytest.raises(PermissionError, match="authorization changed"):
        store.register(TARGET, newer, before_commit=revoked)
    assert store.read_registered(METRIC) is None
    with pytest.raises(PublicationConflict):
        store.read_rows(newer, START, END)
    store.register(TARGET, newer, before_commit=allow)
    assert store.read_rows(newer, START, END) == []
    assert admin.execute(sql.SQL("SELECT DISTINCT version FROM {}").format(daily)).fetchall() == [(1,)]


def test_idempotency_key_cannot_be_rebound(service):
    store, make_store, _, _, _ = service
    version = store.publish(TARGET, ROWS, before_commit=allow, idempotency_key="review")
    with pytest.raises(PublicationConflict, match="Idempotency"):
        store.publish(TARGET, [(START, 1)], before_commit=allow, idempotency_key="review")
    updated = replace(ENROLLMENT, source=replace(ENROLLMENT.source, version=2))
    with pytest.raises(PublicationConflict, match="Idempotency"):
        make_store(updated).publish(TARGET, ROWS, before_commit=allow, idempotency_key="review")
    assert store.read_committed(TARGET) == version


@pytest.mark.parametrize("stop_at", ["before_write", "before_commit"])
def test_publish_and_register_rechecks_and_rolls_back(service, stop_at):
    store, _, admin, versions, daily = service
    initial = store.publish_and_register(TARGET, ROWS, before_commit=allow, idempotency_key="initial")
    assert store.read_committed(TARGET) == store.read_registered(METRIC) == initial
    assert store.read_rows(initial, START, START) == [{"day": START, "total": ROWS[1][1]}]
    checks = []

    def authorize():
        assert store.read_committed(TARGET) == store.read_registered(METRIC) == initial
        checks.append(None)
        return stop_at == "before_commit" and len(checks) == 1

    if stop_at == "before_write":
        admin.execute(sql.SQL("REVOKE INSERT ON {} FROM stage2_writer").format(versions))
    with pytest.raises(PermissionError):
        store.publish_and_register(TARGET, [(START, 7)], before_commit=authorize, idempotency_key="next")
    assert len(checks) == (1 if stop_at == "before_write" else 2)
    assert store.read_committed(TARGET) == store.read_registered(METRIC) == initial
    assert admin.execute(sql.SQL("SELECT version FROM {}").format(versions)).fetchall() == [(1,)]
    assert admin.execute(sql.SQL("SELECT count(*) FROM {}").format(daily)).fetchone() == (len(ROWS),)

    if stop_at == "before_write":
        admin.execute(sql.SQL("GRANT INSERT ON {} TO stage2_writer").format(versions))
    release = store.publish_and_register(TARGET, [(START, 7)], before_commit=allow, idempotency_key="next")
    assert release.version == 2
    assert store.read_committed(TARGET) == store.read_registered(METRIC) == release
    assert store.read_rows(release, START, END) == [{"day": START, "total": Decimal(7)}]


def test_publish_and_register_rolls_back_on_registration_write_failure(service):
    store, _, admin, versions, daily = service
    initial = store.publish_and_register(TARGET, ROWS, before_commit=allow, idempotency_key="initial")
    state = sql.Identifier(ENROLLMENT.gold_target, "stage2_state")
    admin.execute(sql.SQL("REVOKE UPDATE (registered_version) ON {} FROM stage2_writer").format(state))
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        store.publish_and_register(TARGET, [(START, 7)], before_commit=allow, idempotency_key="next")
    assert store.read_committed(TARGET) == store.read_registered(METRIC) == initial
    assert admin.execute(sql.SQL("SELECT version FROM {}").format(versions)).fetchall() == [(1,)]
    assert admin.execute(sql.SQL("SELECT count(*) FROM {}").format(daily)).fetchone() == (len(ROWS),)


def test_publish_and_register_retry_does_not_move_superseded_pointers(service):
    store, _, admin, versions, _ = service
    initial = store.publish_and_register(TARGET, [], before_commit=allow, idempotency_key="initial")
    superseded = store.publish(TARGET, ROWS, before_commit=allow, idempotency_key="superseded")
    current_rows = [(START, 7)]
    current = store.publish(TARGET, current_rows, before_commit=allow, idempotency_key="current")
    state = sql.Identifier(ENROLLMENT.gold_target, "stage2_state")
    pointers = sql.SQL("SELECT committed_version, registered_version FROM {}").format(state)

    assert store.publish_and_register(TARGET, ROWS, before_commit=allow, idempotency_key="superseded") == superseded
    assert admin.execute(pointers).fetchone() == (current.version, initial.version)
    assert store.read_registered(METRIC) is None

    assert store.publish_and_register(TARGET, current_rows, before_commit=allow, idempotency_key="current") == current
    assert store.publish_and_register(TARGET, ROWS, before_commit=allow, idempotency_key="superseded") == superseded
    assert store.publish_and_register(TARGET, [], before_commit=allow, idempotency_key="initial") == initial
    assert admin.execute(pointers).fetchone() == (current.version, current.version)
    assert store.read_committed(TARGET) == store.read_registered(METRIC) == current
    with pytest.raises(PublicationConflict):
        store.read_rows(superseded, START, END)
    assert admin.execute(sql.SQL("SELECT count(*) FROM {}").format(versions)).fetchone() == (3,)


@pytest.mark.parametrize("change", [
    {"version": 2}, {"relation": "silver.shipments_v2"}, {"silver_identity": "snapshot-2"},
])
def test_reads_require_exact_enrollment_source_stamp(service, change):
    store, make_store, _, _, _ = service
    initial = store.publish_and_register(TARGET, ROWS, before_commit=allow, idempotency_key="initial")
    updated = replace(ENROLLMENT, source=replace(ENROLLMENT.source, **change))
    new_store = make_store(updated)
    assert new_store.read_committed(TARGET) is None
    assert new_store.read_registered(METRIC) is None
    with pytest.raises(PublicationConflict):
        new_store.read_rows(initial, START, END)
    with pytest.raises(PublicationConflict):
        new_store.register(TARGET, initial, before_commit=allow)

    current = new_store.publish_and_register(TARGET, ROWS, before_commit=allow, idempotency_key="current")
    assert current.version == initial.version + 1
    assert new_store.read_committed(TARGET) == new_store.read_registered(METRIC) == current
    assert new_store.read_rows(current, START, START) == [{"day": START, "total": ROWS[1][1]}]
    assert store.read_committed(TARGET) is None
    assert store.read_registered(METRIC) is None
    with pytest.raises(PublicationConflict):
        store.read_rows(current, START, END)


def test_concurrent_retry_and_registration_are_serialized(service):
    store, _, admin, _, _ = service
    initial = store.publish(TARGET, [], before_commit=allow, idempotency_key="initial")
    staged = Event()
    commit = Event()

    def pause():
        staged.set()
        assert commit.wait(10)

    def publish(before_commit):
        return store.publish(TARGET, ROWS, before_commit=before_commit, idempotency_key="next")

    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(publish, pause)
        try:
            assert staged.wait(10)
            retry = pool.submit(publish, allow)
            stale = pool.submit(store.register, TARGET, initial, before_commit=allow)
            deadline = monotonic() + 5
            while admin.execute("""
                SELECT count(*) FROM pg_catalog.pg_stat_activity
                WHERE usename = 'stage2_writer' AND wait_event_type = 'Lock'
            """).fetchone() != (2,):
                assert monotonic() < deadline, "Both writers should wait on the staged publication"
                sleep(0.02)
            assert store.read_committed(TARGET) == initial
        finally:
            commit.set()
        release = first.result(10)
        assert retry.result(10) == release
        with pytest.raises(PublicationConflict):
            stale.result(10)
    assert release.version == 2
    assert store.read_registered(METRIC) is None
    assert store.read_committed(TARGET) == release


def test_provisioning_collision_preserves_existing_relation(postgres):
    admin, params = postgres
    schema = sql.Identifier(ENROLLMENT.gold_target)
    existing = sql.Identifier(ENROLLMENT.gold_target, "stage2_state")
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))
    try:
        admin.execute(sql.SQL("CREATE TABLE {} (marker text)").format(existing))
        admin.execute(sql.SQL("ALTER TABLE {} OWNER TO stage2_provisioner").format(existing))
        admin.execute(sql.SQL("INSERT INTO {} VALUES (%s)").format(existing), ("pre-existing",))
        with pytest.raises(psycopg.errors.DuplicateTable):
            provision_stage2_gold_store(
                ENROLLMENT, target=TARGET, metric_id=METRIC,
                connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
            )
        assert admin.execute(sql.SQL("SELECT marker FROM {}").format(existing)).fetchall() == [("pre-existing",)]
        assert admin.execute("""
            SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = %s
        """, (ENROLLMENT.gold_target,)).fetchall() == [("stage2_state",)]
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def test_provisioned_binding_mismatch_fails_closed(service):
    store, make_store, _, _, _ = service
    other_target = replace(TARGET, name="different mart")
    with pytest.raises(PublicationConflict):
        make_store(target=other_target).publish(other_target, ROWS, before_commit=allow, idempotency_key="new")
    with pytest.raises(PublicationConflict):
        make_store(metric_id="other.metric").read_registered("other.metric")
    assert store.read_committed(TARGET) is None


def test_scope_and_invalid_rows_fail_before_connecting():
    def unexpected():
        pytest.fail("unexpected connection")

    kwargs = dict(target=TARGET, metric_id=METRIC, connect_read=unexpected, connect_write=unexpected)
    with pytest.raises(ValueError):
        create_stage2_gold_store({"source": ENROLLMENT.source}, **kwargs)
    with pytest.raises(ValueError):
        create_stage2_gold_store(ENROLLMENT, **(kwargs | {"target": MartTarget("other", TARGET.name)}))
    store = create_stage2_gold_store(ENROLLMENT, **kwargs)
    with pytest.raises(PublicationConflict):
        store.read_committed(replace(TARGET, name="other"))
    with pytest.raises(PublicationConflict):
        store.publish(replace(TARGET, name="other"), ROWS, before_commit=allow, idempotency_key="review")
    assert store.read_registered(METRIC + "' OR TRUE") is None
    with pytest.raises(ValueError):
        store.publish(TARGET, ROWS, before_commit=allow, idempotency_key="")
    for rows in ([(START, 1), (START.isoformat(), 2)], [(START, True)], [(START, 1.2)],
                 [(START, Decimal("NaN"))], [(datetime(2026, 1, 1), 1)], [("20260101", 1)]):
        with pytest.raises(ValueError):
            store.publish(TARGET, rows, before_commit=allow, idempotency_key="review")
    with pytest.raises(ValueError):
        store.read_rows(PublicationVersion(1, "ref", "a" * 64), END, START)

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier, Event
from unittest.mock import Mock

import pytest

from db_explorer import auth

ADMIN = "owner@example.test"
USER = "reader@example.test"
IP = "192.0.2.41"
SECRET = b"local-test-secret-with-no-production-value"


class Clock:
    now = 1_800_000_000

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


@pytest.fixture
def setup(tmp_path):
    clock = Clock()
    path = tmp_path / "auth.sqlite"
    store = auth.AuthStore(path, admin_email=ADMIN, secret=SECRET, clock=clock)
    return store, clock, path


def issue(store, email, ip=IP):
    enqueue = Mock()
    assert store.request_code(email, ip, enqueue) is None
    enqueue.assert_called_once()
    recipient, code = enqueue.call_args.args
    assert recipient == email.strip().lower()
    assert len(code) == 6 and code.isascii() and code.isdigit()
    return code


def login(store, email, ip=IP):
    token = store.verify_code(email, issue(store, email, ip), ip)
    assert isinstance(token, str)
    return token


def add_user(store):
    admin = login(store, ADMIN)
    assert store.set_user(admin, USER, "add")
    return admin


def test_active_enrollment_uses_immutable_subject_not_email(setup):
    store, clock, _ = setup
    admin = add_user(store)
    old_subject = store.connection_owner(login(store, USER))
    assert old_subject and store.enrollment_active(old_subject)
    assert store.set_user(admin, USER, 'suspend')
    assert not store.enrollment_active(old_subject)
    assert store.set_user(admin, USER, 'delete')
    assert store.set_user(admin, USER, 'add')
    clock.advance(70)
    new_subject = store.connection_owner(login(store, USER))
    assert new_subject != old_subject and store.enrollment_active(new_subject)
    assert not store.enrollment_active(old_subject)


def test_request_matches_database_path_and_response_for_all_account_states(setup, monkeypatch):
    store, _, _ = setup
    admin = add_user(store)
    suspended = "suspended@example.test"
    assert store.set_user(admin, suspended, "add")
    assert store.set_user(admin, suspended, "suspend")

    queries = []
    connect = store._connect

    def trace_connection():
        db = connect()
        db.set_trace_callback(lambda query: queries.append(query.strip().split()[0]))
        return db

    pause = Mock()
    monkeypatch.setattr(store, "_connect", trace_connection)
    monkeypatch.setattr(auth.time, "monotonic", lambda: 50)
    monkeypatch.setattr(auth.time, "sleep", pause)

    paths = []
    for email, ip, expected_delivery in (
        (" Reader@EXAMPLE.test ", "192.0.3.1", True),
        ("missing@example.test", "192.0.4.1", False),
        (suspended, "192.0.5.1", False),
    ):
        queries.clear()
        pause.reset_mock()
        enqueue = Mock()
        assert store.request_code(email, ip, enqueue) is None
        assert enqueue.called is expected_delivery
        if expected_delivery:
            assert enqueue.call_args.args[0] == USER
        paths.append(queries.copy())
        pause.assert_called_once_with(auth._REQUEST_MIN_SECONDS)
    assert paths[0] == paths[1] == paths[2]
    assert "COMMIT" in paths[0]


def test_enqueue_hands_off_delivery_after_commit(setup):
    store, _, path = setup
    started = Event()
    release = Event()
    jobs = []

    def deliver(email, code):
        started.set()
        assert release.wait(5)
        return email, code

    with ThreadPoolExecutor(max_workers=1) as worker:
        def enqueue(email, code):
            with closing(sqlite3.connect(path)) as db:
                assert db.execute("SELECT 1 FROM codes WHERE email = ?", (email,)).fetchone()
            jobs.append(worker.submit(deliver, email, code))

        try:
            assert store.request_code(ADMIN, IP, enqueue) is None
            assert started.wait(5)
            assert not jobs[0].done()
        finally:
            release.set()
        email, code = jobs[0].result()
    assert store.verify_code(email, code, IP)


def test_enqueue_failure_invalidates_code_without_exposing_diagnostics(setup, caplog, capsys):
    store, clock, _ = setup
    admin = login(store, ADMIN)
    clock.advance(60)
    queued = []
    diagnostic = "postgresql://fixture-user:fixture-password@internal/db"

    def broken_enqueue(email, code):
        queued.append(code)
        raise RuntimeError(diagnostic)

    assert store.request_code(ADMIN, IP, broken_enqueue) is None
    assert store.list_events(admin)[0]["result"] == "failed"
    assert store.verify_code(ADMIN, queued[0], IP) is None
    output = capsys.readouterr()
    assert output.out == output.err == caplog.text == ""


def test_code_single_use_resend_and_expiry(setup):
    store, clock, _ = setup
    code = issue(store, ADMIN)
    clock.advance(59)
    enqueue = Mock()
    assert store.request_code(ADMIN, IP, enqueue) is None
    enqueue.assert_not_called()
    clock.advance(1)
    replacement = issue(store, ADMIN)
    assert replacement != code
    assert store.verify_code(ADMIN, code, IP) is None
    clock.advance(599)
    assert store.verify_code(ADMIN, replacement, IP)
    assert store.verify_code(ADMIN, replacement, IP) is None
    expired = issue(store, ADMIN)
    clock.advance(600)
    assert store.verify_code(ADMIN, expired, IP) is None


def test_five_failures_invalidate_code_across_ip_prefixes(setup):
    store, clock, _ = setup
    code = issue(store, ADMIN)
    for attempt in range(5):
        assert store.verify_code(ADMIN, "0000000", f"192.0.{attempt}.1") is None
    assert store.verify_code(ADMIN, code, IP) is None
    clock.advance(60)
    assert login(store, ADMIN)


def test_rolling_email_request_cap_follows_email_across_ip_prefixes(setup):
    store, clock, _ = setup
    admin = login(store, ADMIN)
    assert store.set_user(admin, USER, "add")
    for attempt in range(5):
        issue(store, USER, f"192.0.{attempt}.1")
        clock.advance(60)

    enqueue = Mock()
    assert store.request_code(USER.upper(), "198.51.100.90", enqueue) is None
    enqueue.assert_not_called()
    assert store.list_events(admin)[0] == {
        "email": USER, "time": clock.now, "result": "locked", "ip_prefix": "198.51.100.0/24",
    }
    clock.advance(3299)
    assert store.request_code(USER, "198.51.100.90", enqueue) is None
    enqueue.assert_not_called()
    clock.advance(1)
    issue(store, USER, "198.51.100.90")


def test_request_cap_follows_ip_prefix_across_addresses(setup):
    store, clock, _ = setup
    admin = add_user(store)
    enqueue = Mock()
    for attempt in range(30):
        store.request_code(f"missing{attempt}@example.test", f"198.51.100.{attempt + 1}", enqueue)
    assert store.request_code(USER, "::ffff:198.51.100.128", enqueue) is None
    enqueue.assert_not_called()
    assert store.list_events(admin)[0]["result"] == "locked"
    issue(store, USER, "198.51.101.128")
    clock.advance(3600)
    issue(store, USER, "198.51.100.128")


def test_verify_lock_applies_to_email_and_ipv6_prefix(setup):
    store, clock, _ = setup
    admin = add_user(store)
    for attempt in range(25):
        assert store.verify_code(USER, "bad", f"198.51.{attempt}.5") is None
    code = issue(store, USER)
    assert store.verify_code(USER, code, IP) is None
    assert store.list_events(admin)[0]["result"] == "locked"
    clock.advance(3600)
    code = issue(store, USER)
    for attempt in range(50):
        assert store.verify_code(f"other{attempt}@example.test", "bad", f"2001:db8::1:{attempt:x}") is None
    assert store.verify_code(USER, code, "2001:db8::2:1") is None
    assert store.verify_code(USER, code, "2001:db8:0:1::1")
    assert {"email": USER, "time": clock.now, "result": "locked", "ip_prefix": "2001:db8::/64"} in (
        store.list_events(login(store, ADMIN))
    )
    with pytest.raises(PermissionError):
        store.list_events(admin)


def test_session_idle_absolute_and_logout(setup):
    store, clock, _ = setup
    token = login(store, ADMIN)
    clock.advance(1799)
    assert store.session(token) == {"email": ADMIN, "role": "admin"}
    clock.advance(1800)
    assert store.session(token) is None

    token = login(store, ADMIN)
    for _ in range(43):
        clock.advance(1000)
        assert store.session(token)
    clock.advance(200)
    assert store.session(token) is None

    token = login(store, ADMIN)
    store.logout(token)
    store.logout(token)
    assert store.session(token) is None


def test_admin_user_lifecycle_and_audit(setup):
    store, clock, path = setup
    admin = add_user(store)
    assert store.list_users(admin) == [
        {"email": USER, "status": "active", "registered_at": clock.now, "last_login": None},
    ]
    clock.advance(1)
    user = login(store, USER)
    assert store.session(user) == {"email": USER, "role": "user"}
    assert store.list_users(admin)[0]["last_login"] == clock.now
    for operation, args in ((store.list_users, ()), (store.list_events, ()), (store.set_user, (USER, "delete"))):
        with pytest.raises(PermissionError):
            operation(user, *args)
    for action in ("add", "suspend", "enable", "delete"):
        with pytest.raises(ValueError):
            store.set_user(admin, ADMIN.upper(), action)
    with pytest.raises(ValueError):
        store.set_user(admin, USER, "grant_admin")

    clock.advance(60)
    pending = issue(store, USER)
    assert store.set_user(admin, USER, "suspend")
    assert not store.set_user(admin, USER, "add")
    assert store.list_users(admin)[0]["status"] == "suspended"
    assert store.session(user) is None
    assert store.verify_code(USER, pending, IP) is None
    assert store.set_user(admin, USER, "enable")
    assert store.session(user) is None
    assert store.verify_code(USER, pending, IP) is None
    clock.advance(60)
    user = login(store, USER)
    assert store.set_user(admin, USER, "delete")
    assert store.list_users(admin) == []
    assert store.session(user) is None
    assert store.set_user(admin, USER, "add")
    assert store.session(user) is None

    events = store.list_events(admin)
    assert all(event.keys() == {"email", "time", "result", "ip_prefix"} for event in events)
    assert [event["result"] for event in events if event["result"].startswith("admin:")] == [
        "admin:add", "admin:delete", "admin:enable", "admin:add:unchanged", "admin:suspend", "admin:add",
    ]
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT DISTINCT actor_email FROM events WHERE actor_email IS NOT NULL").fetchall() == [
            (ADMIN,),
        ]


def test_configured_admin_change_revokes_old_admin_and_promoted_user_credentials(setup):
    store, clock, path = setup
    admin = add_user(store)
    user = login(store, USER)
    clock.advance(60)
    pending = issue(store, USER)
    updated = auth.AuthStore(path, admin_email=USER, secret=SECRET, clock=clock)
    assert updated.session(admin) is None
    assert store.session(admin) is None
    assert updated.session(user) is None
    assert updated.verify_code(USER, pending, IP) is None
    clock.advance(60)
    promoted = login(updated, USER)
    assert updated.session(promoted) == {"email": USER, "role": "admin"}
    assert updated.list_users(promoted) == []


def test_session_revalidates_account_on_next_request(setup):
    store, _, path = setup
    add_user(store)
    token = login(store, USER)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE accounts SET status = 'suspended' WHERE email = ?", (USER,))
    assert store.session(token) is None
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE accounts SET status = 'active' WHERE email = ?", (USER,))
    assert store.session(token) is None


def test_simultaneous_verification_consumes_code_once(setup):
    store, clock, path = setup
    other = auth.AuthStore(path, admin_email=ADMIN, secret=SECRET, clock=clock)
    code = issue(store, ADMIN)
    barrier = Barrier(2, timeout=5)

    def verify(instance):
        barrier.wait()
        return instance.verify_code(ADMIN, code, IP)

    with ThreadPoolExecutor(max_workers=2) as executor:
        tokens = [token for token in executor.map(verify, (store, other)) if token is not None]
    assert len(tokens) == 1
    assert store.session(tokens[0]) == {"email": ADMIN, "role": "admin"}


def test_failed_session_write_rolls_back_code_consumption(setup):
    store, _, path = setup
    code = issue(store, ADMIN)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""
            CREATE TRIGGER fail_session BEFORE INSERT ON sessions
            BEGIN
                SELECT RAISE(ABORT, 'test session write failure');
            END
        """)
    with pytest.raises(sqlite3.IntegrityError, match="test session write failure"):
        store.verify_code(ADMIN, code, IP)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TRIGGER fail_session")
    token = store.verify_code(ADMIN, code, IP)
    assert store.session(token) == {"email": ADMIN, "role": "admin"}
    assert [event["result"] for event in store.list_events(token)] == ["success", "sent"]


def test_simultaneous_requests_only_enqueue_once(setup):
    store, clock, path = setup
    other = auth.AuthStore(path, admin_email=ADMIN, secret=SECRET, clock=clock)
    barrier = Barrier(2, timeout=5)
    enqueue = Mock()

    def request(instance):
        barrier.wait()
        return instance.request_code(ADMIN, IP, enqueue)

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert list(executor.map(request, (store, other))) == [None, None]
    enqueue.assert_called_once()


def test_only_keyed_digests_and_coarse_ip_are_persisted(setup, monkeypatch, capsys, caplog):
    store, clock, path = setup
    monkeypatch.setattr(auth.secrets, "randbelow", lambda _: 12345)
    code = issue(store, ADMIN)
    assert code == "012345"
    with closing(sqlite3.connect(path)) as db:
        salt, digest = db.execute("SELECT salt, digest FROM codes WHERE email = ?", (ADMIN,)).fetchone()
        assert len(salt) == 16 and len(digest) == 32
        assert digest == auth.hmac.digest(
            SECRET, b"otp\0" + salt + ADMIN.encode() + b"\0" + code.encode(), "sha256",
        )
    token = store.verify_code(ADMIN, code, IP)
    diagnostic = "postgresql://fixture-user:fixture-password@internal/db"
    invalid = Mock()
    assert store.request_code(diagnostic, diagnostic, invalid) is None
    invalid.assert_not_called()
    assert store.verify_code(ADMIN, diagnostic, IP) is None
    with pytest.raises(ValueError):
        store.set_user(token, diagnostic, "add")

    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT digest FROM sessions WHERE email = ?", (ADMIN,)).fetchone() == (
            auth.hmac.digest(SECRET, b"session\0" + token.encode(), "sha256"),
        )
    database = path.read_bytes()
    for raw in (SECRET, code.encode(), token.encode(), IP.encode(), diagnostic.encode(), b"fixture-password"):
        assert raw not in database
    output = capsys.readouterr()
    assert output.out == output.err == caplog.text == ""

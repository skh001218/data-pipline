"""Verify connection lease separation, expiry, and revocation without real secrets."""
from db_explorer.auth import AuthStore
from db_explorer.connections import Connections


class Handle:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def test_leases_are_separated_and_revoked():
    leases = Connections()
    a, b, replacement = Handle(), Handle(), Handle()
    leases.replace(b'a', 'first@example.test', 'source', a)
    leases.replace(b'b', 'second@example.test', 'source', b)
    with leases.borrow(b'a', 'source') as handle:
        assert handle is a
        with leases.borrow(b'a', 'source') as busy:
            assert busy is None
        with leases.borrow(b'a', 'other') as other:
            assert other is None
    leases.replace(b'a', 'first@example.test', 'source', replacement)
    assert a.closed and not replacement.closed and not b.closed
    leases.revoke_account('first@example.test')
    assert replacement.closed and not b.closed
    leases.revoke_session(b'b')
    assert b.closed


def test_reaper_does_not_extend_session(tmp_path):
    tick = [1_000.0]
    admin, reader = 'admin@example.test', 'reader@example.test'
    store = AuthStore(tmp_path / 'auth.sqlite3', admin_email=admin, secret=b'test-only', clock=lambda: tick[0])
    captured = {}

    def login(email):
        store.request_code(email, '127.0.0.1', captured.__setitem__)
        token = store.verify_code(email, captured.pop(email), '127.0.0.1')
        assert token is not None
        return token

    admin_token = login(admin)
    admin_session = store.session_key(admin_token)
    assert admin_session is not None and not store.user_session_active(admin_session)
    assert store.set_user(admin_token, reader, 'add')
    session = store.session_key(login(reader))
    assert session is not None
    leases = Connections()
    handle = Handle()
    leases.replace(session, reader, 'source', handle)
    tick[0] += 1_700
    leases.expire(store.user_session_active)
    assert not handle.closed
    tick[0] += 100
    leases.expire(store.user_session_active)
    assert handle.closed
    with leases.borrow(session, 'source') as expired:
        assert expired is None

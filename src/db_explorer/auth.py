"""Local email-code authentication and administrator account management."""

import hashlib
import hmac
import ipaddress
import re
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path

_CODE_TTL = 600
_CODE_FAILURES = 5
_RESEND_DELAY = 60
_RATE_WINDOW = 3600
# Hourly limits, per email and per IP prefix respectively.
_REQUEST_LIMITS = (5, 30)
_VERIFY_LIMITS = (25, 50)
_IDLE_TTL = 1800
_SESSION_TTL = 43200
_REQUEST_MIN_SECONDS = 0.025
_EMAIL = re.compile(
    r"[a-z0-9_+!#$%&'*=/^.`{|}~?-]+@"
    r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*"
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    email TEXT PRIMARY KEY,
    role TEXT NOT NULL CHECK (role IN ('admin', 'user')),
    status TEXT NOT NULL CHECK (status IN ('active', 'suspended')),
    registered_at REAL NOT NULL,
    last_login REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS only_admin ON accounts(role) WHERE role = 'admin';
-- A deleted and re-enrolled mailbox must not inherit the old enrollment's DB secrets.
CREATE TABLE IF NOT EXISTS connection_owners (
    email TEXT PRIMARY KEY REFERENCES accounts(email) ON DELETE CASCADE,
    subject TEXT NOT NULL UNIQUE
);
INSERT OR IGNORE INTO connection_owners SELECT email, lower(hex(randomblob(32))) FROM accounts WHERE role = 'user';
CREATE TRIGGER IF NOT EXISTS assign_connection_owner AFTER INSERT ON accounts WHEN new.role = 'user'
BEGIN
    INSERT INTO connection_owners (email, subject) VALUES (new.email, lower(hex(randomblob(32))));
END;
CREATE TABLE IF NOT EXISTS codes (
    email TEXT PRIMARY KEY,
    salt BLOB NOT NULL,
    digest BLOB NOT NULL,
    expires REAL NOT NULL,
    failures INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS codes_expiry ON codes(expires);
CREATE TABLE IF NOT EXISTS sessions (
    digest BLOB PRIMARY KEY,
    email TEXT NOT NULL REFERENCES accounts(email) ON DELETE CASCADE,
    role TEXT NOT NULL,
    issued_at REAL NOT NULL,
    last_seen REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS sessions_email ON sessions(email);
CREATE INDEX IF NOT EXISTS sessions_issued ON sessions(issued_at);
CREATE INDEX IF NOT EXISTS sessions_seen ON sessions(last_seen);
CREATE TABLE IF NOT EXISTS rate_attempts (
    operation TEXT NOT NULL,
    principal TEXT NOT NULL,
    time REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS rate_principal ON rate_attempts(operation, principal, time);
CREATE INDEX IF NOT EXISTS rate_time ON rate_attempts(time);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    email TEXT NOT NULL,
    time REAL NOT NULL,
    result TEXT NOT NULL,
    ip_prefix TEXT,
    actor_email TEXT
);
"""


def _email(value: str) -> str:
    if not isinstance(value, str) or not value.isascii():
        return ""
    value = value.strip(" ").lower()
    local, _, domain = value.partition("@")
    if (
        len(value) > 254 or len(local) > 64 or local.startswith(".")
        or local.endswith(".") or ".." in local or any(len(s) > 63 for s in domain.split("."))
        or not _EMAIL.fullmatch(value)
    ):
        return ""
    return value


def _ip_prefix(ip: str) -> str:
    try:
        address = ipaddress.ip_address(ip)
    except ValueError:
        return "unknown"
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    bits = 24 if address.version == 4 else 64
    return str(ipaddress.ip_network((int(address), bits), strict=False))


class AuthStore:
    """SQLite-backed auth state. The configured mailbox is the sole administrator."""

    def __init__(self, path: Path, *, admin_email: str, secret: bytes, clock=time.time,
                 approved_user_emails: list[str] | None = None):
        self._admin_email = _email(admin_email)
        if not self._admin_email:
            raise ValueError("A valid administrator email is required.")
        if not isinstance(secret, bytes) or not secret:
            raise ValueError("An authentication secret is required.")
        self._approved_users = None
        if approved_user_emails is not None:
            if type(approved_user_emails) is not list or len(approved_user_emails) > 256:
                raise ValueError("Invalid approved user email list.")
            approved = frozenset(map(_email, approved_user_emails))
            if "" in approved or self._admin_email in approved or len(approved) != len(approved_user_emails):
                raise ValueError("Invalid approved user email list.")
            self._approved_users = approved
        self._path = path
        self._secret = secret
        self._clock = clock
        with closing(self._connect()) as db:
            db.executescript("BEGIN IMMEDIATE;" + _SCHEMA + "COMMIT;")
        with self._transaction() as db:
            db.execute(
                "DELETE FROM codes WHERE email IN "
                "(SELECT email FROM accounts WHERE role = 'admin' AND email <> ?)",
                (self._admin_email,),
            )
            db.execute("DELETE FROM accounts WHERE role = 'admin' AND email <> ?", (self._admin_email,))
            if self._account_role(db, self._admin_email) != "admin":
                self._revoke(db, self._admin_email)
                db.execute(
                    """
                    INSERT INTO accounts (email, role, status, registered_at)
                    VALUES (?, 'admin', 'active', ?)
                    ON CONFLICT(email) DO UPDATE SET role = 'admin', status = 'active', last_login = NULL
                    """,
                    (self._admin_email, self._clock()),
                )

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self._path)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        return db

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    def _digest(self, purpose: bytes, payload: bytes) -> bytes:
        return hmac.digest(self._secret, purpose + b"\0" + payload, hashlib.sha256)

    def _code_digest(self, email: str, salt: bytes, code: str, *, deliverable: bool) -> bytes:
        purpose = b"otp" if deliverable else b"decoy"
        return self._digest(purpose, salt + email.encode("ascii") + b"\0" + code.encode("ascii"))

    def _account_role(self, db: sqlite3.Connection, email: str) -> str | None:
        row = db.execute("SELECT role, status FROM accounts WHERE email = ?", (email,)).fetchone()
        expected = "admin" if email == self._admin_email else "user"
        if expected == "user" and self._approved_users is not None and email not in self._approved_users:
            return None
        if row and row["status"] == "active" and row["role"] == expected:
            return expected
        return None

    @staticmethod
    def _event(db, email, now, result, prefix=None, actor=None):
        return db.execute(
            "INSERT INTO events (email, time, result, ip_prefix, actor_email) VALUES (?, ?, ?, ?, ?)",
            (email, now, result, prefix, actor),
        ).lastrowid

    @staticmethod
    def _rate(db, operation, principal, now, limit, *, cooldown=0):
        count, latest = db.execute(
            "SELECT count(*), max(time) FROM rate_attempts WHERE operation = ? AND principal = ?",
            (operation, principal),
        ).fetchone()
        if count >= limit:
            return "locked"
        if latest is not None and now < latest + cooldown:
            return "cooldown"
        db.execute(
            "INSERT INTO rate_attempts (operation, principal, time) VALUES (?, ?, ?)",
            (operation, principal, now),
        )
        return None

    def _check_rate(self, db, operation, email, prefix, now, limits, *, cooldown=0):
        db.execute("DELETE FROM rate_attempts WHERE time <= ?", (now - _RATE_WINDOW,))
        result = self._rate(db, operation, "ip:" + prefix, now, limits[1])
        if result is None:
            result = self._rate(db, operation, "email:" + email, now, limits[0], cooldown=cooldown)
        if result:
            self._event(db, email, now, "locked" if result == "locked" else "failed", prefix)
        return result

    def request_code(self, email: str, ip: str, enqueue: Callable[[str, str], None]) -> None:
        """Return uniformly. Enqueue must hand off delivery without waiting for it."""
        started = time.monotonic()
        try:
            email, prefix = _email(email), _ip_prefix(ip)
            code = f"{secrets.randbelow(1_000_000):06d}"
            salt = secrets.token_bytes(16)
            with self._transaction() as db:
                now = self._clock()
                db.execute("DELETE FROM codes WHERE expires <= ?", (now,))
                if self._check_rate(db, "request", email, prefix, now, _REQUEST_LIMITS, cooldown=_RESEND_DELAY):
                    return
                deliverable = self._account_role(db, email) is not None
                previous = db.execute("SELECT salt, digest FROM codes WHERE email = ?", (email,)).fetchone()
                while previous and hmac.compare_digest(
                    self._code_digest(email, previous["salt"], code, deliverable=deliverable), previous["digest"],
                ):
                    code = f"{secrets.randbelow(1_000_000):06d}"
                digest = self._code_digest(email, salt, code, deliverable=deliverable)
                # Match the database work for registered, suspended and missing mailboxes.
                db.execute(
                    """
                    INSERT INTO codes (email, salt, digest, expires) VALUES (?, ?, ?, ?)
                    ON CONFLICT(email) DO UPDATE SET salt = excluded.salt, digest = excluded.digest,
                        expires = excluded.expires, failures = 0
                    """,
                    (email, salt, digest, now + _CODE_TTL),
                )
                event_id = self._event(db, email, now, "sent" if deliverable else "failed", prefix)
            if deliverable:
                try:
                    enqueue(email, code)
                except Exception:
                    with self._transaction() as db:
                        db.execute("DELETE FROM codes WHERE email = ? AND digest = ?", (email, digest))
                        db.execute("UPDATE events SET result = 'failed' WHERE id = ?", (event_id,))
        finally:
            remaining = _REQUEST_MIN_SECONDS - (time.monotonic() - started)
            if remaining > 0:
                time.sleep(remaining)

    def can_deliver_code(self, email: str, code: str) -> bool:
        """Drop revoked, expired, used or superseded jobs before sending to the provider."""
        with self._transaction() as db:
            row = db.execute("SELECT salt, digest, expires FROM codes WHERE email = ?", (email,)).fetchone()
            return bool(row and row['expires'] > self._clock() and self._account_role(db, email)
                        and hmac.compare_digest(self._code_digest(email, row['salt'], code, deliverable=True),
                                                row['digest']))

    def delivery_failed(self, email: str, code: str) -> None:
        """Invalidate only the queued challenge that failed, not a later resend."""
        with self._transaction() as db:
            row = db.execute("SELECT salt, digest FROM codes WHERE email = ?", (email,)).fetchone()
            if row and hmac.compare_digest(self._code_digest(email, row['salt'], code, deliverable=True), row['digest']):
                db.execute("DELETE FROM codes WHERE email = ?", (email,))
                db.execute("UPDATE events SET result = 'failed' WHERE id = ("
                           "SELECT max(id) FROM events WHERE email = ? AND result = 'sent')", (email,))

    def verify_code(self, email: str, code: str, ip: str) -> str | None:
        email, prefix = _email(email), _ip_prefix(ip)
        if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdigit():
            code = ""
        with self._transaction() as db:
            now = self._clock()
            db.execute("DELETE FROM codes WHERE expires <= ?", (now,))
            if self._check_rate(db, "verify", email, prefix, now, _VERIFY_LIMITS):
                return None
            row = db.execute("SELECT salt, digest, failures FROM codes WHERE email = ?", (email,)).fetchone()
            role = self._account_role(db, email)
            digest = self._code_digest(email, row["salt"] if row else bytes(16), code, deliverable=True)
            matches = hmac.compare_digest(digest, row["digest"] if row else bytes(32))
            if not (role and row and matches):
                if row:
                    if row["failures"] + 1 >= _CODE_FAILURES:
                        db.execute("DELETE FROM codes WHERE email = ?", (email,))
                    else:
                        db.execute("UPDATE codes SET failures = failures + 1 WHERE email = ?", (email,))
                self._event(db, email, now, "failed", prefix)
                return None

            token = secrets.token_urlsafe(32)
            db.execute("DELETE FROM codes WHERE email = ?", (email,))
            db.execute("DELETE FROM sessions WHERE issued_at <= ?", (now - _SESSION_TTL,))
            db.execute("DELETE FROM sessions WHERE last_seen <= ?", (now - _IDLE_TTL,))
            db.execute(
                "INSERT INTO sessions (digest, email, role, issued_at, last_seen) VALUES (?, ?, ?, ?, ?)",
                (self._digest(b"session", token.encode("ascii")), email, role, now, now),
            )
            db.execute("UPDATE accounts SET last_login = ? WHERE email = ?", (now, email))
            self._event(db, email, now, "success", prefix)
            return token

    def _token_digest(self, token: str) -> bytes | None:
        if isinstance(token, str) and len(token) == 43 and token.isascii():
            return self._digest(b"session", token.encode("ascii"))
        return None

    def _session(self, db, token, now):
        return self._session_by_digest(db, self.session_key(token), now, touch=True)

    def _session_by_digest(self, db, digest, now, *, touch):
        if digest is None:
            return None
        row = db.execute(
            "SELECT email, role, issued_at, last_seen FROM sessions WHERE digest = ?", (digest,),
        ).fetchone()
        if row is None:
            return None
        if (
            now >= row["issued_at"] + _SESSION_TTL or now >= row["last_seen"] + _IDLE_TTL
            or self._account_role(db, row["email"]) != row["role"]
        ):
            db.execute("DELETE FROM sessions WHERE digest = ?", (digest,))
            return None
        if touch:
            db.execute("UPDATE sessions SET last_seen = ? WHERE digest = ?", (now, digest))
        return {"email": row["email"], "role": row["role"]}

    def session(self, token: str) -> dict | None:
        with self._transaction() as db:
            return self._session(db, token, self._clock())

    def session_key(self, token: str) -> bytes | None:
        """Bind process-local state without retaining a reusable session token."""
        return self._token_digest(token)

    def user_session_active(self, digest: bytes) -> bool:
        """Check a DB lease without renewing idle expiry."""
        with self._transaction() as db:
            session = self._session_by_digest(db, digest, self._clock(), touch=False)
            return session is not None and session['role'] == 'user'

    def connection_owner(self, token: str) -> str | None:
        """Resolve the active enrollment subject, not an untrusted email or request-supplied owner."""
        with self._transaction() as db:
            session = self._session_by_digest(db, self.session_key(token), self._clock(), touch=False)
            if session is None or session['role'] != 'user':
                return None
            row = db.execute('SELECT subject FROM connection_owners WHERE email = ?', (session['email'],)).fetchone()
            return row['subject'] if row is not None else None

    def enrollment_active(self, subject: str) -> bool:
        """Reject withdrawn enrollments before a service consumes delegated permissions."""
        with self._transaction() as db:
            return db.execute(
                """SELECT 1 FROM connection_owners JOIN accounts USING (email)
                   WHERE subject = ? AND accounts.role = 'user' AND accounts.status = 'active'""",
                (subject,),
            ).fetchone() is not None

    def logout(self, token: str) -> None:
        digest = self._token_digest(token)
        if digest is not None:
            with self._transaction() as db:
                db.execute("DELETE FROM sessions WHERE digest = ?", (digest,))

    def _require_admin(self, db, token, now):
        session = self._session(db, token, now)
        if session is None or session["role"] != "admin":
            raise PermissionError("Administrator session required.")
        return session["email"]

    def list_users(self, actor_token: str) -> list[dict]:
        with self._transaction() as db:
            self._require_admin(db, actor_token, self._clock())
            rows = db.execute(
                "SELECT email, status, registered_at, last_login FROM accounts WHERE role = 'user' ORDER BY email"
            )
            return [dict(row) for row in rows]

    def list_events(self, actor_token: str) -> list[dict]:
        with self._transaction() as db:
            self._require_admin(db, actor_token, self._clock())
            rows = db.execute("SELECT email, time, result, ip_prefix FROM events ORDER BY id DESC")
            return [dict(row) for row in rows]

    @staticmethod
    def _revoke(db, email):
        db.execute("DELETE FROM codes WHERE email = ?", (email,))
        db.execute("DELETE FROM sessions WHERE email = ?", (email,))

    def set_user(self, actor_token: str, email: str, action: str) -> bool:
        with self._transaction() as db:
            now = self._clock()
            actor = self._require_admin(db, actor_token, now)
            email = _email(email)
            if not email:
                raise ValueError("A valid user email is required.")
            if email == self._admin_email:
                raise ValueError("The administrator is managed through installation settings.")
            if action in ("add", "enable") and self._approved_users is not None and email not in self._approved_users:
                raise ValueError("User email is outside installation approval.")
            if action == "add":
                change = db.execute(
                    """
                    INSERT INTO accounts (email, role, status, registered_at)
                    VALUES (?, 'user', 'active', ?) ON CONFLICT(email) DO NOTHING
                    """,
                    (email, now),
                )
            elif action == "delete":
                change = db.execute("DELETE FROM accounts WHERE email = ? AND role = 'user'", (email,))
            elif action in ("suspend", "enable"):
                status = "suspended" if action == "suspend" else "active"
                change = db.execute(
                    "UPDATE accounts SET status = ? WHERE email = ? AND role = 'user' AND status <> ?",
                    (status, email, status),
                )
            else:
                raise ValueError("Unsupported user action.")
            if change.rowcount:
                self._revoke(db, email)
                self._event(db, email, now, f"admin:{action}", actor=actor)
                return True
            self._event(db, email, now, f"admin:{action}:unchanged", actor=actor)
            return False

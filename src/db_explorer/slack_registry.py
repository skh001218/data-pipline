"""Installation Slack membership and metadata-only history, shared through SQLite."""

import re
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path


_USER_ID = re.compile(r"[UW][A-Z0-9]{8,63}")
_WORKSPACE_ID = re.compile(r"T[A-Z0-9]{1,63}")
_CHANNEL_ID = re.compile(r"[CGD][A-Z0-9]{1,63}")
_EMAIL_ATOM = r"[a-zA-Z0-9!#$%&'*+/=?^_`{|}~-]+"
_EMAIL_LOCAL = re.compile(rf"{_EMAIL_ATOM}(?:\.{_EMAIL_ATOM})*")
_EMAIL_DOMAIN_LABEL = r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?"
_EMAIL_DOMAIN = re.compile(rf"{_EMAIL_DOMAIN_LABEL}(?:\.{_EMAIL_DOMAIN_LABEL})+")
PERMISSIONS = ("query", "query_create")
REQUEST_KINDS = ("query", "create", "approval")
USAGE_RESULTS = ("processed", "unregistered", "suspended", "permission_denied", "channel_not_allowed")

_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS slack_registry_workspace (
    installation INTEGER PRIMARY KEY CHECK (installation = 1),
    workspace_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slack_users (
    slack_user_id TEXT NOT NULL PRIMARY KEY,
    display_name TEXT NOT NULL,
    permission TEXT NOT NULL CHECK (permission IN {PERMISSIONS}),
    status TEXT NOT NULL CHECK (status IN ('active', 'suspended')),
    registered_at REAL NOT NULL,
    registered_by TEXT NOT NULL,
    updated_by TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slack_user_changes (
    id INTEGER PRIMARY KEY,
    time REAL NOT NULL,
    actor_email TEXT NOT NULL,
    slack_user_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('register', 'change', 'suspend', 'resume', 'delete')),
    previous_permission TEXT CHECK (previous_permission IN {PERMISSIONS}),
    permission TEXT CHECK (permission IN {PERMISSIONS})
);
CREATE TABLE IF NOT EXISTS slack_usage (
    id INTEGER PRIMARY KEY,
    time REAL NOT NULL,
    slack_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    request_kind TEXT NOT NULL CHECK (request_kind IN {REQUEST_KINDS}),
    result TEXT NOT NULL CHECK (result IN {USAGE_RESULTS})
);
CREATE INDEX IF NOT EXISTS slack_usage_last_processed ON slack_usage(slack_user_id, time)
    WHERE result = 'processed';
CREATE INDEX IF NOT EXISTS slack_usage_result ON slack_usage(result, id);
CREATE TABLE IF NOT EXISTS slack_email_allowlist (
    workspace_id TEXT NOT NULL,
    owner_subject TEXT NOT NULL,
    email TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'revoked')),
    registered_at REAL NOT NULL,
    revoked_at REAL,
    PRIMARY KEY (workspace_id, owner_subject, email),
    CHECK ((status = 'active' AND revoked_at IS NULL) OR (status = 'revoked' AND revoked_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS slack_email_active_lookup ON slack_email_allowlist(workspace_id, email, owner_subject)
    WHERE status = 'active';
"""


class SlackRegistryError(ValueError):
    """The message is a fixed error code suitable for mapping at the caller boundary."""


@dataclass(frozen=True)
class SlackDirectoryUser:
    """Verified fields supplied by the installation's directory adapter."""

    slack_user_id: str
    workspace_id: str
    display_name: str
    is_bot: bool
    deleted: bool
    is_app_user: bool = False
    is_stranger: bool = False


def _matches(pattern: re.Pattern, value: object) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _require_id(pattern: re.Pattern, value: object, error: str) -> None:
    if not _matches(pattern, value):
        raise SlackRegistryError(error)


def _require_owner_subject(owner_subject: str) -> None:
    if (not isinstance(owner_subject, str) or not 1 <= len(owner_subject) <= 255
            or not owner_subject.isprintable() or " " in owner_subject):
        raise SlackRegistryError("invalid_owner_subject")


def _normalized_email(email: str) -> str:
    if not isinstance(email, str) or len(email) > 512:
        raise SlackRegistryError("invalid_email")
    email = email.strip(" \t")
    local, _, domain = email.partition("@")
    if (len(email) > 254 or len(local) > 64
            or not _EMAIL_LOCAL.fullmatch(local) or not _EMAIL_DOMAIN.fullmatch(domain)):
        raise SlackRegistryError("invalid_email")
    return email.lower()


class SlackRegistry:
    """Open the same database path in the web service and Slack worker.

    Management callers authenticate the company user and supply the session
    email as actor_email. Worker callers supply identity and channel metadata
    from verified Slack events. Each permission lookup reads current SQLite state.
    Email allowlist management uses the authenticated web enrollment subject.
    """

    def __init__(
        self, path: Path, *, workspace_id: str,
        directory: Callable[[str], SlackDirectoryUser | None] | None = None,
        clock: Callable[[], float] = time.time,
    ):
        _require_id(_WORKSPACE_ID, workspace_id, "invalid_workspace_id")
        self._path = Path(path).absolute()
        self._workspace_id = workspace_id
        self._directory = directory
        self._clock = clock
        with closing(self._connect()) as db, db:
            db.executescript("BEGIN IMMEDIATE;" + _SCHEMA)
            db.execute(
                "INSERT INTO slack_registry_workspace VALUES (1, ?) ON CONFLICT DO NOTHING",
                (workspace_id,),
            )
            binding = db.execute("SELECT workspace_id FROM slack_registry_workspace").fetchone()
            if binding["workspace_id"] != workspace_id:
                raise SlackRegistryError("workspace_mismatch")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self._path)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    def register_email(self, owner_subject: str, email: str) -> bool:
        """Activate an address for the owner. An active duplicate returns False."""
        _require_owner_subject(owner_subject)
        email = _normalized_email(email)
        with self._transaction() as db:
            changed = db.execute(
                """
                INSERT INTO slack_email_allowlist (workspace_id, owner_subject, email, status, registered_at)
                VALUES (?, ?, ?, 'active', ?)
                ON CONFLICT(workspace_id, owner_subject, email) DO UPDATE SET
                    status = 'active', registered_at = excluded.registered_at, revoked_at = NULL
                WHERE slack_email_allowlist.status = 'revoked'
                """,
                (self._workspace_id, owner_subject, email, self._clock()),
            ).rowcount
        return bool(changed)

    def revoke_email(self, owner_subject: str, email: str) -> bool:
        """Revoke an active address for the owner and retain its row."""
        _require_owner_subject(owner_subject)
        email = _normalized_email(email)
        with self._transaction() as db:
            changed = db.execute(
                """
                UPDATE slack_email_allowlist SET status = 'revoked', revoked_at = ?
                WHERE workspace_id = ? AND owner_subject = ? AND email = ? AND status = 'active'
                """,
                (self._clock(), self._workspace_id, owner_subject, email),
            ).rowcount
        return bool(changed)

    def list_emails(self, owner_subject: str) -> list[dict]:
        """Return the owner's active and revoked records in email order."""
        _require_owner_subject(owner_subject)
        with closing(self._connect()) as db:
            return [dict(row) for row in db.execute(
                """
                SELECT workspace_id, owner_subject, email, status, registered_at, revoked_at
                FROM slack_email_allowlist WHERE workspace_id = ? AND owner_subject = ? ORDER BY email
                """,
                (self._workspace_id, owner_subject),
            )]

    def email_owners(self, email: str, *, workspace_id: str) -> tuple[str, ...]:
        """Return all active owners so the caller can decide admission.

        The caller must obtain the verified email and exact workspace from an
        authenticated Slack users.info lookup. Invalid emails and workspace
        mismatches return an empty tuple.
        """
        if workspace_id != self._workspace_id:
            return ()
        try:
            email = _normalized_email(email)
        except SlackRegistryError:
            return ()
        with closing(self._connect()) as db:
            return tuple(row["owner_subject"] for row in db.execute(
                """
                SELECT owner_subject FROM slack_email_allowlist
                WHERE workspace_id = ? AND email = ? AND status = 'active' ORDER BY owner_subject
                """,
                (workspace_id, email),
            ))

    def lookup_user(self, slack_user_id: str) -> dict:
        """Return only the ID and display name of a verifiable human member."""
        _require_id(_USER_ID, slack_user_id, "invalid_user_id")
        if slack_user_id == "USLACKBOT":
            raise SlackRegistryError("ineligible_user")
        if self._directory is None:
            raise SlackRegistryError("directory_unavailable")
        try:
            user = self._directory(slack_user_id)
        except Exception:
            raise SlackRegistryError("directory_unavailable") from None
        if user is None:
            raise SlackRegistryError("user_not_found")
        if not isinstance(user, SlackDirectoryUser):
            raise SlackRegistryError("directory_unavailable")
        if user.slack_user_id != slack_user_id or user.workspace_id != self._workspace_id:
            raise SlackRegistryError("user_not_found")
        if (
            any(flag is not False for flag in (user.is_bot, user.deleted, user.is_app_user, user.is_stranger))
            or not isinstance(user.display_name, str) or not user.display_name.strip()
        ):
            raise SlackRegistryError("ineligible_user")
        return {"user_id": slack_user_id, "display_name": user.display_name}

    def register_user(self, actor_email: str, slack_user_id: str, permission: str) -> bool:
        """Verify directory membership again at save time; return False on duplicate."""
        if permission not in PERMISSIONS:
            raise SlackRegistryError("invalid_permission")
        user = self.lookup_user(slack_user_id)
        with self._transaction() as db:
            now = self._clock()
            changed = db.execute(
                """
                INSERT INTO slack_users VALUES (?, ?, ?, 'active', ?, ?, ?)
                ON CONFLICT(slack_user_id) DO NOTHING
                """,
                (slack_user_id, user["display_name"], permission, now, actor_email, actor_email),
            ).rowcount
            if changed:
                self._audit(db, now, actor_email, slack_user_id, "register", None, permission)
            return bool(changed)

    def change_user(
        self, actor_email: str, slack_user_id: str, action: str, *, permission: str | None = None,
    ) -> bool:
        """Set permission, suspend, resume or delete. Missing rows and no-ops return False."""
        _require_id(_USER_ID, slack_user_id, "invalid_user_id")
        if action not in ("change", "suspend", "resume", "delete"):
            raise SlackRegistryError("invalid_action")
        if (action == "change" and permission not in PERMISSIONS
                or action != "change" and permission is not None):
            raise SlackRegistryError("invalid_permission")
        with self._transaction() as db:
            current = db.execute(
                "SELECT permission, status FROM slack_users WHERE slack_user_id = ?", (slack_user_id,),
            ).fetchone()
            if current is None:
                return False
            previous = current["permission"]
            if action == "delete":
                db.execute("DELETE FROM slack_users WHERE slack_user_id = ?", (slack_user_id,))
            else:
                permission = permission if action == "change" else previous
                status = {"suspend": "suspended", "resume": "active"}.get(action, current["status"])
                if permission == previous and status == current["status"]:
                    return False
                db.execute(
                    "UPDATE slack_users SET permission = ?, status = ?, updated_by = ? WHERE slack_user_id = ?",
                    (permission, status, actor_email, slack_user_id),
                )
            self._audit(db, self._clock(), actor_email, slack_user_id, action, previous, permission)
            return True

    @staticmethod
    def _audit(db, now, actor_email, slack_user_id, action, previous, permission):
        db.execute(
            """
            INSERT INTO slack_user_changes (time, actor_email, slack_user_id, action, previous_permission, permission)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (now, actor_email, slack_user_id, action, previous, permission),
        )

    def list_users(self) -> list[dict]:
        with closing(self._connect()) as db:
            return [dict(row) for row in db.execute("""
                SELECT u.slack_user_id AS user_id, u.display_name, u.permission, u.status,
                    u.registered_at, u.registered_by, u.updated_by AS changed_by, (
                    SELECT MAX(time) FROM slack_usage s
                    WHERE s.slack_user_id = u.slack_user_id AND s.result = 'processed'
                ) AS last_used_at
                FROM slack_users u ORDER BY u.slack_user_id
            """)]

    def list_changes(self) -> list[dict]:
        with closing(self._connect()) as db:
            return [dict(row) for row in db.execute("""
                SELECT time, actor_email AS actor, slack_user_id AS user_id, action, previous_permission, permission
                FROM slack_user_changes ORDER BY id DESC
            """)]

    def read_permission(self, slack_user_id: str, *, workspace_id: str) -> dict | None:
        """Return permission and active state, scoped to the verified event workspace."""
        if workspace_id != self._workspace_id or not _matches(_USER_ID, slack_user_id):
            return None
        with closing(self._connect()) as db:
            user = db.execute(
                "SELECT permission, status FROM slack_users WHERE slack_user_id = ?", (slack_user_id,),
            ).fetchone()
        if user is None:
            return None
        return {"permission": user["permission"], "active": user["status"] == "active"}

    def record_usage(self, slack_user_id: str, channel_id: str, request_kind: str, result: str) -> None:
        """Record the final outcome once. Use permission_denied for detailed permission denials."""
        _require_id(_USER_ID, slack_user_id, "invalid_user_id")
        _require_id(_CHANNEL_ID, channel_id, "invalid_channel_id")
        if request_kind not in REQUEST_KINDS:
            raise SlackRegistryError("invalid_request_kind")
        if result not in USAGE_RESULTS:
            raise SlackRegistryError("invalid_usage_result")
        with self._transaction() as db:
            db.execute(
                "INSERT INTO slack_usage (time, slack_user_id, channel_id, request_kind, result) VALUES (?, ?, ?, ?, ?)",
                (self._clock(), slack_user_id, channel_id, request_kind, result),
            )

    def list_usage(self, *, result: str | None = None) -> list[dict]:
        """Filter by a fixed result code. Denials expose a result and reason."""
        if result is not None and result not in USAGE_RESULTS:
            raise SlackRegistryError("invalid_usage_result")
        select = """
            SELECT time, slack_user_id AS user_id, channel_id, request_kind AS kind,
                CASE WHEN result = 'processed' THEN 'processed' ELSE 'denied' END AS result,
                NULLIF(result, 'processed') AS reason
            FROM slack_usage
        """
        with closing(self._connect()) as db:
            if result is None:
                rows = db.execute(select + "ORDER BY id DESC")
            else:
                rows = db.execute(select + "WHERE slack_usage.result = ? ORDER BY id DESC", (result,))
            return [dict(row) for row in rows]

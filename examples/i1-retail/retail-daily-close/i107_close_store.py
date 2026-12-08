"""I1-07 ClickHouse publication and Redis projection under the R5 day lock."""

from base64 import urlsafe_b64encode
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener

from redis import Redis

from ingest.realtime_close_store import CloseStore, prepare_final
from ingest.realtime_final_cache import sync_final_cache


class _RejectRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _endpoint(value, schemes):
    url = urlsplit(value)
    if (url.scheme not in schemes or not url.hostname or not url.port
            or url.username is not None or url.password is not None
            or url.path not in ("", "/") or url.query or url.fragment
            or any(char.isspace() for char in value)):
        raise ValueError("I1-07 requires an explicit service endpoint with a port")
    return url


def _credentials(prefix):
    user = os.environ[prefix + "_USER"]
    path = Path(os.environ[prefix + "_PASSWORD_FILE"])
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", user) or not path.is_absolute():
        raise ValueError("I1-07 requires an account name and an absolute password file")
    password = path.read_text(encoding="utf-8").rstrip("\r\n")
    if not password or any(ord(char) < 32 or ord(char) > 126 for char in password):
        raise ValueError("I1-07 requires a nonempty printable ASCII password")
    return user, password


def _verify_cache(rows, client):
    latest = {}
    for row in rows:
        key = "rt:latest:" + row["metric"]
        if row["dimension"]:
            key += ":" + urlsafe_b64encode(row["dimension"].encode()).decode().rstrip("=")
        order = (row["window_start"], row["revision"])
        if key not in latest or order > latest[key][0]:
            latest[key] = order, row

    for key, (expected_order, expected) in latest.items():
        start, revision, payload = client.hmget(key, ("window_start", "revision", "row"))
        try:
            current = json.loads(payload)
            current["result"] = json.loads(current["result"])
            order = (current["window_start"], current["revision"])
            if (current.keys() != expected.keys()
                    or (current["metric"], current["dimension"]) != (expected["metric"], expected["dimension"])
                    or not isinstance(current["result"], dict)
                    or any(type(value) is not int or not 0 <= value < 1 << 64 for value in order)
                    or (start, revision) != tuple(str(value) for value in order)
                    or current["window_end"] - order[0] != expected["window_end"] - expected_order[0]
                    or order[0] % (expected["window_end"] - expected_order[0])
                    or current["status"] != ("final" if order[1] >= 1 << 63 else "provisional")
                    or order < expected_order or (order == expected_order and current != expected)):
                raise ValueError("cache row disagrees with its ordering or final row")
        except (TypeError, ValueError, KeyError) as exc:
            raise RuntimeError(f"I1-07 Redis readback failed for {key}") from exc


class I107CloseStore(CloseStore):
    """Use the pinned R5 SQL and publication rules with authenticated transport."""

    def __init__(self, clickhouse, user, password, redis_options):
        self.endpoint = f"{clickhouse.scheme}://{clickhouse.netloc}/"
        self.user = user
        opener = build_opener(ProxyHandler({}), _RejectRedirect())
        opener.addheaders = [("X-ClickHouse-Key", password)]
        self._open = opener.open
        self._redis_options = redis_options

    def publish_day(self, day, rows):
        expected = prepare_final(day, rows)
        inserted = super().publish_day(day, rows)
        written = self.read_day(day)
        if written != expected:
            raise RuntimeError("I1-07 Redis requires an exact ClickHouse final readback")
        if written:
            with Redis(**self._redis_options) as client:
                sync_final_cache(written, client)
                _verify_cache(written, client)
        return inserted


def create_store():
    """Create a store using explicit worker service endpoints and mounted secrets."""
    clickhouse = _endpoint(os.environ["ELP_I107_CLICKHOUSE_URL"], {"http", "https"})
    ch_user, ch_password = _credentials("ELP_I107_CLICKHOUSE")
    redis = _endpoint(os.environ["ELP_I107_REDIS_URL"], {"redis", "rediss"})
    redis_user, redis_password = _credentials("ELP_I107_REDIS")
    return I107CloseStore(clickhouse, ch_user, ch_password, {
        "host": redis.hostname,
        "port": redis.port,
        "username": redis_user,
        "password": redis_password,
        "ssl": redis.scheme == "rediss",
        "ssl_check_hostname": True,
        "socket_connect_timeout": 3,
        "socket_timeout": 3,
        "decode_responses": True,
    })

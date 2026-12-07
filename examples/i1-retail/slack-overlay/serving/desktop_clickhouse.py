"""Direct loopback ClickHouse transport for the Desktop realtime query adapter."""

from base64 import b64encode
from collections.abc import Mapping
from http.client import HTTPConnection
import json
import re
from urllib.parse import urlencode, urlsplit

from serving.realtime_query import MAX_ROWS, Fetch

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
READONLY_USER = "rt_readonly"


def clickhouse_fetcher(endpoint: str, user: str, *, password: str = "") -> Fetch:
    """Create a fetcher for the dedicated loopback reader."""
    if not re.fullmatch(r"http://(?:127\.0\.0\.1|\[::1\]):[0-9]{1,5}", endpoint):
        raise ValueError("expected an HTTP loopback IP with an explicit port")
    address = urlsplit(endpoint)
    port = address.port
    if not port:
        raise ValueError("expected a nonzero ClickHouse port")
    if user != READONLY_USER:
        raise ValueError(f"expected the dedicated {READONLY_USER} ClickHouse account")
    credential = b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")

    def read_rows(sql: str, params: Mapping[str, int | str], timeout: int) -> list[dict]:
        # ClickHouse parses bound HTTP parameters as escaped text.
        query_params = {
            f"param_{key}": value.replace("\\", "\\\\") if isinstance(value, str) else value
            for key, value in params.items()
        }
        path = "/?" + urlencode({"wait_end_of_query": 1, **query_params})
        # HTTPConnection connects directly and returns redirects as ordinary responses.
        connection = HTTPConnection(address.hostname, port, timeout=timeout)
        try:
            connection.request(
                "POST", path, body=(sql + "\nFORMAT JSONEachRow").encode("utf-8"),
                headers={"Authorization": f"Basic {credential}", "Content-Type": "text/plain"},
            )
            response = connection.getresponse()
            if response.status != 200 or response.getheader("X-ClickHouse-Exception-Code"):
                raise RuntimeError("ClickHouse rejected the request")
            content_length = response.getheader("Content-Length")
            payload = response.read(MAX_RESPONSE_BYTES + 1)
        finally:
            connection.close()

        if len(payload) > MAX_RESPONSE_BYTES:
            raise ValueError("ClickHouse response exceeded the byte cap")
        if content_length is not None and int(content_length) != len(payload):
            raise ValueError("incomplete ClickHouse response")
        lines = payload.removesuffix(b"\n").split(b"\n", MAX_ROWS) if payload else []
        if len(lines) > MAX_ROWS:
            raise ValueError("ClickHouse response exceeded the row cap")
        rows = [json.loads(line) for line in lines]
        if any(not isinstance(row, dict) for row in rows):
            raise ValueError("expected JSONEachRow objects from ClickHouse")
        return rows

    def fetch(sql: str, params: Mapping[str, int | str], timeout: int) -> list[dict]:
        profile = read_rows("SELECT getSetting('readonly') AS readonly", {}, timeout)
        if len(profile) != 1 or str(profile[0].get("readonly")) != "1":
            raise RuntimeError("ClickHouse account must have readonly=1")
        return read_rows(sql, params, timeout)

    return fetch

r"""Compare the four provisional menu marts with independent ClickHouse SQL.

Run from the repo root after the lead loads realtime/clickhouse.sql into an
isolated loopback ClickHouse fixture. Use a dedicated read-only account with
SELECT on the four rt views and rt.window_revisions (the views use INVOKER).
Preset max_execution_time=10, timeout_before_checking_execution_speed=0,
max_result_rows=1000 and result_overflow_mode=throw on the read-only profile.

The explicit UTC epoch-ms range is half-open and aligned to five minutes.
Seed at least one latest provisional key per mart, two provisional revisions
of one key, and a latest final key in that range. Keep the fixture static
during the run, with background merges paused so both revisions remain visible.
The verifier issues SELECTs only. Example for the lead's lab fixture:

    PYTHONPATH=src .venv/bin/python -m realtime.verify_query \
        --endpoint http://127.0.0.1:28123 --user rt_readonly \
        --start-ms 1704067200000 --end-ms 1704067500000

The explicit lab account can use an empty password. Supply --password-stdin
to read a nonempty test password from one line on standard input.
"""

import argparse
from base64 import b64encode
from datetime import UTC, datetime, timedelta
from http.client import HTTPConnection, HTTPException
import json
import re
import sys
from urllib.parse import urlencode, urlsplit

from serving.realtime_query import MenuSelection, query_menu

MARTS = (
    ("rt.events_1m", 1, "event_type"),
    ("rt.revenue_1m", 1, "category_top"),
    ("rt.active_users_5m", 5, None),
    ("rt.top_products_5m", 5, None),
)
CAPS = (
    "SETTINGS max_execution_time = 10, timeout_before_checking_execution_speed = 0, "
    "max_result_rows = 1000, result_overflow_mode = 'throw'"
)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MAX_RESPONSE_BYTES = 8 * 1024 * 1024


def _endpoint(value):
    if not re.fullmatch(r"http://(?:127\.0\.0\.1|\[::1\]):[0-9]{1,5}", value):
        raise argparse.ArgumentTypeError("expected http://127.0.0.1:PORT or http://[::1]:PORT")
    endpoint = urlsplit(value)
    try:
        if not endpoint.port:
            raise ValueError
    except ValueError as error:
        raise argparse.ArgumentTypeError("invalid test endpoint port") from error
    return endpoint.hostname, endpoint.port


def _fetcher(endpoint, user, password):
    credential = b64encode(f"{user}:{password}".encode()).decode("ascii")

    def fetch(sql, params, timeout):
        # ClickHouse reads HTTP query parameters in its escaped text format.
        query_params = {
            f"param_{key}": value.replace("\\", "\\\\") if isinstance(value, str) else value
            for key, value in params.items()
        }
        path = "/?" + urlencode(query_params)
        connection = HTTPConnection(*endpoint, timeout=timeout)
        try:
            connection.request(
                "POST", path, body=(sql + "\nFORMAT JSONEachRow").encode(),
                headers={"Authorization": f"Basic {credential}", "Content-Type": "text/plain"},
            )
            response = connection.getresponse()
            payload = response.read(MAX_RESPONSE_BYTES + 1)
            if response.status != 200:
                error_code = response.getheader("X-ClickHouse-Exception-Code")
                raise RuntimeError(f"ClickHouse HTTP {response.status} (exception code {error_code})")
            if len(payload) > MAX_RESPONSE_BYTES:
                raise RuntimeError("ClickHouse response exceeded the verifier byte cap")
            return [json.loads(line) for line in payload.splitlines()]
        finally:
            connection.close()

    return fetch


def _utc(epoch_ms):
    return EPOCH + timedelta(milliseconds=int(epoch_ms))


def _iso(epoch_ms):
    return _utc(epoch_ms).isoformat(timespec="milliseconds").removesuffix("+00:00") + "Z"


def _direct_rows(fetch, mart, start_ms, end_ms):
    return fetch(
        "SELECT window_start, tupleElement(winner, 1) AS window_end, dimension, "
        "tupleElement(winner, 2) AS revision, tupleElement(winner, 3) AS result, "
        "tupleElement(winner, 5) AS updated_at, tupleElement(winner, 6) AS job_version FROM ("
        "SELECT window_start, dimension, "
        "argMax(tuple(window_end, revision, result, status, updated_at, job_version), revision) AS winner "
        "FROM rt.window_revisions "
        "WHERE metric = {metric:String} "
        "AND window_start >= {start_ms:UInt64} AND window_start < {end_ms:UInt64} "
        "GROUP BY window_start, dimension) "
        "WHERE tupleElement(winner, 4) = 'provisional' "
        "ORDER BY window_start, dimension LIMIT 1000 " + CAPS,
        {"metric": mart.removeprefix("rt."), "start_ms": start_ms, "end_ms": end_ms},
        10,
    )


def _fixture_evidence(fetch, start_ms, end_ms):
    [evidence] = fetch(
        "SELECT countIf(versions > 1 AND latest_status = 'provisional') AS revised_keys, "
        "countIf(latest_status = 'final') AS final_keys FROM ("
        "SELECT uniqExact(revision) AS versions, argMax(status, revision) AS latest_status "
        "FROM rt.window_revisions "
        "WHERE metric IN ('events_1m', 'revenue_1m', 'active_users_5m', 'top_products_5m') "
        "AND window_start >= {start_ms:UInt64} AND window_start < {end_ms:UInt64} "
        "GROUP BY metric, window_start, dimension) " + CAPS,
        {"start_ms": start_ms, "end_ms": end_ms},
        10,
    )
    counts = int(evidence["revised_keys"]), int(evidence["final_keys"])
    if min(counts) < 1:
        raise ValueError("fixture requires a revised provisional key and a latest final key")
    return counts


def _check_response(response, raw_rows, mart, minutes, dimension):
    expected = [
        {
            "window_start": _iso(row["window_start"]),
            "window_end": _iso(row["window_end"]),
            "dimension_value": row["dimension"] if dimension else None,
            "revision": int(row["revision"]),
            "result": json.loads(row["result"]),
            "updated_at": _iso(row["updated_at"]),
            "job_version": row["job_version"],
        }
        for row in raw_rows
    ]
    as_of = max((row["updated_at"] for row in expected), default=None)
    if response["rows"] != expected or response["data_as_of"] != as_of:
        raise ValueError(f"{mart}: menu rows or data cutoff differ from direct argMax SQL")
    if (
        response["metric"] != mart or response["status"] != "provisional"
        or response["status_label"] != "잠정" or response["window_minutes"] != minutes
        or response["dimension"] != dimension or response["source"] != "ClickHouse 실시간 마트"
        or not response["definition"] or response["row_limit_reached"] != (len(expected) == 1000)
    ):
        raise ValueError(f"{mart}: menu metadata does not match the ClickHouse contract")


def verify(fetch, start_ms, end_ms):
    revised, final = _fixture_evidence(fetch, start_ms, end_ms)
    start, end = _utc(start_ms), _utc(end_ms)
    for mart, minutes, dimension in MARTS:
        raw_rows = _direct_rows(fetch, mart, start_ms, end_ms)
        if not 0 < len(raw_rows) < 1000:
            raise ValueError(f"{mart}: fixture must return 1–999 provisional rows")
        response = query_menu(MenuSelection(mart, start, end, minutes), fetch=fetch)
        _check_response(response, raw_rows, mart, minutes, dimension)
        detail = ""
        if dimension:
            value = raw_rows[0]["dimension"]
            filtered = [row for row in raw_rows if row["dimension"] == value]
            response = query_menu(
                MenuSelection(mart, start, end, minutes, dimension, value), fetch=fetch,
            )
            _check_response(response, filtered, mart, minutes, dimension)
            detail = f"; {len(filtered)} with dimension filter"
        print(f"PASS {mart}: {len(raw_rows)} provisional rows matched direct argMax SQL{detail}")
    print(f"PASS fixture: {revised} revised keys, {final} latest final keys excluded")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", type=_endpoint, required=True)
    parser.add_argument("--user", required=True, help="explicit dedicated read-only test username")
    parser.add_argument("--password-stdin", action="store_true")
    parser.add_argument("--start-ms", type=int, required=True)
    parser.add_argument("--end-ms", type=int, required=True)
    args = parser.parse_args()
    if args.user == "default" or not re.fullmatch(r"[A-Za-z0-9_-]+", args.user):
        parser.error("supply a dedicated read-only test username")
    if (
        not 0 <= args.start_ms < args.end_ms <= 253402300799999
        or args.start_ms % 300_000 or args.end_ms % 300_000
        or args.end_ms - args.start_ms > 86_400_000
    ):
        parser.error("supply a UTC five-minute-aligned range of at most 24 hours")
    password = ""
    if args.password_stdin:
        password = sys.stdin.readline().rstrip("\r\n")
        if not password:
            parser.error("--password-stdin requires a nonempty password")
    try:
        verify(_fetcher(args.endpoint, args.user, password), args.start_ms, args.end_ms)
    except (HTTPException, OSError, RuntimeError, ValueError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    main()

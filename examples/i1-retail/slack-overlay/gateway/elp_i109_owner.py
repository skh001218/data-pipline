"""Trusted fixed-query reader for the accepted v21.14 Retail publication."""
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import stat
from zoneinfo import ZoneInfo

import psycopg

from gateway.elp_i1_game_owner import _private_file
from serving.desktop_clickhouse import READONLY_USER, clickhouse_fetcher
from serving.l6_realtime_backend import RealtimeBackend
from serving.realtime_query import METRICS

ROLE = "retail_i104_reader"
APPROVAL = "8e5ac7ee9d1f7c9e32422baa9d2f1c73694f948096b0ad6801908d4d5fe76c08"
LONDON = ZoneInfo("Europe/London")
MAX_DAYS = 31
MAX_ROWS = 32
HEAD = """
SELECT h.version,h.receipt->>'publication_ref',h.receipt->'input'->>'interval_end'
FROM retail_gold_ctl.head h JOIN retail_gold_ctl.publication p
  ON p.version=h.version AND p.receipt=h.receipt
WHERE h.singleton AND h.version>0
  AND h.receipt->'quality'->'passed'='true'::jsonb
  AND h.receipt->'quality'->>'approval_sha256'=%s
"""
GOLD_QUERIES = {
    "daily_sales": """
        SELECT row_key,value::text FROM gold_online_retail_ii.rows
        WHERE model='daily_sales' AND row_key >= %s AND row_key < %s
        ORDER BY row_key LIMIT 33
    """,
    "order_tier": """
        SELECT value->>1, jsonb_build_array(count(*))::text
        FROM gold_online_retail_ii.rows WHERE model='order_tier'
          AND (value->>0)::timestamptz >= %s AND (value->>0)::timestamptz < %s
        GROUP BY 1 ORDER BY 1 LIMIT 33
    """,
    "orders_by_tier": """
        SELECT row_key,value::text FROM gold_online_retail_ii.rows
        WHERE model='orders_by_tier' ORDER BY row_key LIMIT 33
    """,
}
RT_SETTINGS = (
    "SETTINGS max_execution_time = 10, timeout_before_checking_execution_speed = 0, "
    "max_result_rows = 1000, result_overflow_mode = 'throw'"
)


def readonly_rt_fetch(fetch):
    """Keep the shared parameterized SQL. Enforce settings at account level."""
    def read(sql, params, timeout):
        statement, marker, settings = sql.partition("\nSETTINGS ")
        if not marker or "SETTINGS " + settings != RT_SETTINGS:
            raise ValueError("i109_rt_sql_held")
        return fetch(statement, params, timeout)
    return read


class Gold:
    def __init__(self, **settings):
        self.settings = settings

    @contextmanager
    def cursor(self):
        try:
            with psycopg.connect(
                **self.settings, host="127.0.0.1", hostaddr="127.0.0.1",
                user=ROLE, dbname="elp_mart", connect_timeout=4, sslmode="disable",
                gssencmode="disable", require_auth="scram-sha-256",
                options="-c search_path=pg_catalog -c default_transaction_read_only=on "
                        "-c statement_timeout=5000 -c timezone=UTC",
                application_name="elp_i109_retail_read",
            ) as conn:
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                observed = conn.execute("""
                    SELECT current_database(), session_user, current_user,
                        current_setting('transaction_read_only'),
                        has_table_privilege(current_user,'gold_online_retail_ii.rows',
                            'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'),
                        has_schema_privilege(current_user,'retail_gold_work','USAGE'),
                        has_schema_privilege(current_user,'gold_online_retail_ii','CREATE'),
                        has_table_privilege(current_user,'retail_gold_ctl.head','UPDATE')
                """).fetchone()
                if observed != ("elp_mart", ROLE, ROLE, "on", False, False, False, False):
                    raise ValueError("i109_gold_identity_held")
                with conn.cursor() as cursor:
                    yield cursor
        except psycopg.Error:
            raise RuntimeError("i109_gold_read_failed") from None

    def query(self, metric, start=None, end=None):
        if type(metric) is not str or metric not in GOLD_QUERIES:
            raise ValueError("i109_gold_metric_held")
        if metric == "orders_by_tier":
            if start is not None or end is not None:
                raise ValueError("i109_gold_scope_held")
            params = ()
        else:
            if (type(start) is not date or type(end) is not date or end == date.max
                    or not 1 <= (end - start).days + 1 <= MAX_DAYS):
                raise ValueError("i109_gold_scope_held")
            stop = end + timedelta(days=1)
            if metric == "order_tier":
                params = tuple(datetime.combine(day, time.min, LONDON) for day in (start, stop))
            else:
                params = (start.isoformat(), stop.isoformat())
        with self.cursor() as cursor:
            cursor.execute(HEAD, (APPROVAL,))
            head = cursor.fetchone()
            if head is None or not all(head):
                raise ValueError("i109_gold_publication_held")
            cursor.execute(GOLD_QUERIES[metric], params)
            rows = cursor.fetchall()
        if len(rows) > MAX_ROWS:
            raise ValueError("i109_gold_row_cap")
        return head, [(key, json.loads(raw, parse_float=Decimal)) for key, raw in rows]


def open_readers():
    """Resolve operator-owned inputs from the dedicated service, without a fallback."""
    path = Path(os.environ["ELP_I109_READ_BINDING"])
    directory = path.parent.lstat()
    if (not path.is_absolute() or path.name != "binding.json"
            or not stat.S_ISDIR(directory.st_mode) or stat.S_IMODE(directory.st_mode) != 0o700
            or directory.st_uid != os.geteuid()):
        raise ValueError("i109_binding_directory_held")
    binding = json.loads(_private_file(path, read_text=True))
    if (type(binding) is not dict or binding.keys() != {"release", "gold_port", "rt_endpoint"}
            or binding["release"] != "8dc73e056d0abab958b2095d8dbe68fce15a211d"
            or type(binding["gold_port"]) is not int or not 1 <= binding["gold_port"] <= 65535):
        raise ValueError("i109_binding_held")
    passfile = path.with_name("reader.pgpass")
    _private_file(passfile)
    gold = Gold(port=binding["gold_port"], passfile=str(passfile), password="")
    with gold.cursor() as cursor:
        cursor.execute(HEAD, (APPROVAL,))
        head = cursor.fetchone()
        if head is None or not all(head):
            raise ValueError("i109_gold_publication_held")

    rt_password = _private_file(path.with_name("rt.password"), read_text=True).removesuffix("\n")
    if not rt_password or any(ord(char) < 32 for char in rt_password):
        raise ValueError("i109_rt_credentials_held")
    return gold, open_rt(binding["rt_endpoint"], rt_password)


def open_rt(endpoint, password):
    fetch = clickhouse_fetcher(endpoint, READONLY_USER, password=password)
    identity = fetch("""
        SELECT currentUser() AS account, timezone() AS tz,
               toUInt64(getSetting('max_execution_time')) AS seconds,
               toUInt64(getSetting('max_result_rows')) AS rows,
               getSetting('result_overflow_mode') AS overflow
    """, {}, 4)
    if len(identity) != 1 or (
        identity[0].get("account"), identity[0].get("tz"), str(identity[0].get("seconds")),
        str(identity[0].get("rows")), identity[0].get("overflow"),
    ) != (READONLY_USER, "UTC", "10", "1000", "throw"):
        raise ValueError("i109_rt_profile_held")
    rt = RealtimeBackend(
        fetch=readonly_rt_fetch(fetch), category_values=("", "appliances", "electronics", "furniture"),
    )
    for metric, definition in METRICS.items():
        rt.query({"source_id": "rt", "metric": metric, "from": "1970-01-01T00:00:00Z",
                  "to": f"1970-01-01T00:0{definition.window_minutes}:00Z"})
    return rt

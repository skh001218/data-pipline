"""Read the adjusted sales measure from the registered Retail publication head."""

from contextlib import closing
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import sqlite3

from gateway import elp_standing_inputs as game
from tool_contract import allowed, obj

# The public contract is available even when the optional country runtime is absent.
SOURCE = "online_retail_ii"
SCHEMA = "gold_retail_slack"
METRIC = "country_daily_sales"
MEASURE = "sales_excluding_cancellations"
COUNTRY = "United Kingdom"
MAX_DAYS = 31
LABEL = "국가별 일 매출 (취소 제외)"
DEFINITION = "Europe/London 일자·국가별 취소 제외 매출 (sales_excluding_cancellations = net_amount − cancel_amount)"
COLUMNS = {"business_date": "date", "country": "text", MEASURE: "numeric"}

HEAD_SQL = """
SELECT p.version, p.ref, p.checksum
FROM gold_retail_slack.country_daily_head h
JOIN gold_retail_slack.country_daily_publication p USING (version)
WHERE h.singleton AND p.actor_id = %s
"""
ROWS_SQL = """
SELECT business_date, sales_excluding_cancellations
FROM gold_retail_slack.country_daily_sales
WHERE country = %s AND business_date BETWEEN %s AND %s
ORDER BY business_date LIMIT %s
"""
REGISTRATION_SQL = """
SELECT r.ref, r.checksum
FROM country_sales_binding b CROSS JOIN country_sales_release r
WHERE b.registration_id = ? AND b.approved_identity = ?
  AND b.measure = ? AND b.unit = 'GBP' AND r.version = ? AND r.published = 1
"""


def metadata():
    return {"source_id": SOURCE, "metric": METRIC, "label": LABEL,
            "definition": DEFINITION, "unit": "GBP", "grains": ["day"],
            "dimension_values": {"country": [COUNTRY]}}


def query_schema(date_input):
    return obj({
        "source_id": allowed(SOURCE), "metric": allowed(METRIC), "grain": allowed("day"),
        "from": date_input, "to": date_input, "dimension_filters": obj({"country": allowed(COUNTRY)}),
    }, ("source_id", "metric", "from", "to", "dimension_filters"))


def registered(path, head):
    # Open the existing registry without creating or reconciling state.
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        row = db.execute(REGISTRATION_SQL, (METRIC, game.USER, MEASURE, head.version)).fetchone()
        return row == (head.ref, head.checksum)


def read_rows(country, start, end):
    from gateway.elp_country_daily import operating
    from nl_mart.retail_country_registry import Release
    from nl_mart.retail_slack_publisher import CountryDailyPublisher, _LOCK_KEY

    if not operating.approval_current():
        raise ValueError("Retail read binding expired")
    settings = json.loads((operating.CONFIG / "launch.json").read_text())
    registry = Path(settings["ledger_directory"]) / "registration.sqlite"
    with operating.publisher_connection(Path(settings["passfile"]), read_only=True) as conn:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            CountryDailyPublisher._check_storage(conn)
            # The publisher takes the exclusive form before changing the head.
            conn.execute("SELECT pg_catalog.pg_advisory_xact_lock_shared(%s, %s)", _LOCK_KEY)
            row = conn.execute(HEAD_SQL, (game.USER,)).fetchone()
            if row is None:
                raise ValueError("Retail publication head unavailable")
            head = Release(*row)
            if (head.ref != f"postgres:{SCHEMA}.{METRIC}:v{head.version}"
                    or not registered(registry, head)):
                raise ValueError("Retail publication head is unregistered")
            rows = conn.execute(ROWS_SQL, (country, start, end, MAX_DAYS + 1)).fetchall()
    return head, rows


class CountryCards(game.Boundary):
    def __init__(self, post, data):
        super().__init__(post, data, read_rows)

    def prepare(self, args, context):
        required = {"source_id", "metric", "from", "to", "dimension_filters"}
        if (not required <= args.keys() <= required | {"grain"}
                or args["source_id"] != SOURCE or args["metric"] != METRIC
                or args.get("grain", "day") != "day"
                or args["dimension_filters"] != {"country": COUNTRY}):
            return {"status": "rejected"}
        try:
            start, end = (game.calendar_day(args[key]) for key in ("from", "to"))
            if not 1 <= (end - start).days + 1 <= MAX_DAYS:
                raise ValueError
        except ValueError:
            return {"status": "rejected"}
        spec = {"source_id": SOURCE, "metric": METRIC, "grain": "day",
                "from": start.isoformat(), "to": end.isoformat(),
                "dimension_filters": {"country": COUNTRY}}
        return self.card(context, "query_confirmation", {"query": dict(
            spec, label=LABEL, dimension_label=COUNTRY, chart="line",
        )}, "confirmation_required", spec)

    def query_result(self, spec, context):
        from gateway.elp_country_daily.graph import render_graph
        from nl_mart.country_daily_demo import CountryDailyQuery

        country = spec["dimension_filters"]["country"]
        start, end = (game.calendar_day(spec[key]) for key in ("from", "to"))
        head, rows = self.read(country, start, end)
        if len(rows) > MAX_DAYS:
            raise ValueError("Retail country-day row cap exceeded")
        previous = None
        for day, value in rows:
            if (type(day) is not date or not start <= day <= end
                    or (previous is not None and day <= previous)
                    or type(value) is not Decimal or not value.is_finite()):
                raise ValueError("Invalid Retail country-day row")
            previous = day
        query = CountryDailyQuery(
            source=SOURCE, schema=SCHEMA, metric=METRIC, country=country,
            first_day=start, last_day=end, timezone="Europe/London",
            version=head.version, ref=head.ref, checksum=head.checksum,
        )
        png = render_graph(query, rows)
        return self.deliver_query_result(context, {
            "summary": f"{LABEL} · {country}",
            "definition": f"{DEFINITION} (GBP)",
            "source_label": f"{SCHEMA}.{METRIC} · 버전 {head.version}",
            "display_columns": ["일자 (Europe/London)", "취소 제외 매출 (GBP)"],
            "display_rows": rows,
        }, png=png)

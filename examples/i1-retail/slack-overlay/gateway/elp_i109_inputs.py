"""Add Retail Gold and ClickHouse views to the standing Data-Pipline tools."""
from copy import deepcopy
from datetime import date
import re

from gateway import elp_standing_inputs as game
from gateway.elp_country_daily import registered_query as country
from gateway.elp_i109_owner import MAX_DAYS, open_readers
from serving.l6_realtime_backend import SOURCE_ID as RT
from serving.realtime_query import METRICS as RT_METRICS
from tool_contract import allowed, obj, string

RETAIL = "online_retail_ii"
PREVIEW_ROWS = 5
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})"
)
GOLD = {
    "daily_sales": ("일별 판매 집계", "Europe/London 일자별 품목 행·취소·순액·취소액·판매 주문",
                    "건·원본 가격 단위", "day"),
    "order_tier": ("조회 기간 등급별 주문 수", "Europe/London 일자 범위 내 판매 주문의 결제 시점 등급 집계",
                   "건", "day"),
    "orders_by_tier": ("게시본 등급별 주문 수", "게시본 전체 판매 주문 등급 집계", "건", "snapshot"),
}
RT_COLUMNS = {
    "window_start": "UInt64", "window_end": "UInt64", "dimension": "String", "revision": "UInt64",
    "result": "String", "status": "LowCardinality(String)", "updated_at": "UInt64",
    "job_version": "LowCardinality(String)",
}
GOLD_COLUMNS = {
    "daily_sales": dict(day="date", item_rows="bigint", cancel_rows="bigint",
                        net_amount="numeric", cancel_amount="numeric", sale_orders="bigint"),
    "order_tier": dict(tier="text", orders="bigint"),
    "orders_by_tier": dict(tier="text", orders="bigint", tier_origin="text"),
}


def tool_contract(rt):
    tools = deepcopy(game.tool_contract())
    operations, _, game_query = tools["query"]
    date_input = game_query["properties"]["from"]
    timestamp = string(format="date-time", pattern="^" + TIMESTAMP.pattern + "$")
    rt_catalog = rt.catalog()["sources"][RT]
    variants = [game_query]
    for metric, (_, _, _, grain) in GOLD.items():
        fields = {"source_id": allowed(RETAIL), "metric": allowed(metric), "grain": allowed(grain),
                  "dimension_filters": obj({})}
        required = ["source_id", "metric"]
        if grain == "day":
            fields.update({"from": date_input, "to": date_input})
            required.append("from")
        variants.append(obj(fields, required))
    for metric, meta in rt_catalog["metrics"].items():
        dimensions = {name: allowed(*rt_catalog["dimension_values"][name]) for name in meta["dimensions"]}
        variants.append(obj({
            "source_id": allowed(RT), "metric": allowed(metric), "grain": allowed(*meta["grains"]),
            "from": timestamp, "to": timestamp, "dimension_filters": obj(dimensions, ()),
        }, ("source_id", "metric", "from", "to")))
    variants.append(country.query_schema(date_input))
    sources = (game.SOURCE, RETAIL, RT)
    schema = obj({
        "source_id": allowed(*sources), "metric": allowed(*game.METRICS, *GOLD, *RT_METRICS, country.METRIC),
        "grain": allowed("day", "snapshot", "1m", "5m"), "from": string(),
        "to": {"type": ["string", "null"]}, "dimension_filters": {"type": "object"},
    }, ("source_id", "metric"))
    schema["oneOf"] = variants
    tools["query"] = (operations,
        "Prepare a same-thread View confirmation for a registered metric. Use metrics_list first. "
        "Gold day ranges are inclusive. Retail uses Europe/London. Game uses UTC. "
        "Snapshot takes no dates. Realtime uses both offset-bearing, window-aligned timestamps and excludes the end. "
        "country_daily_sales reads sales_excluding_cancellations in GBP from the registered head. "
        "Supply both inclusive dates and dimension_filters.country = United Kingdom for that metric.",
        schema)
    tools["source_describe"] = ("source describe", "Describe a registered read-only source.",
                                obj({"source_id": allowed(*sources)}))
    return tools


def preview(lines, total):
    if not lines:
        return "해당 조건에 조회할 데이터가 없습니다."
    shown = []
    for line in lines[:PREVIEW_ROWS]:
        if sum(len(item) + 1 for item in shown) + len(line) > 2500:
            break
        shown.append(line)
    if not shown:
        return "한 행이 메시지 표시 한도를 초과했습니다."
    if len(shown) < total:
        shown.append(f"처음 {len(shown)}행을 표시합니다. 조회 범위를 좁혀 주세요.")
    return "\n".join(shown)


def retail_spec(args):
    if args.get("source_id") != RETAIL or type(args.get("metric")) is not str:
        raise ValueError
    metric = args["metric"]
    if metric not in GOLD or args.get("dimension_filters", {}) != {}:
        raise ValueError
    grain = GOLD[metric][3]
    if args.get("grain", grain) != grain:
        raise ValueError
    spec = {"source_id": RETAIL, "metric": metric, "grain": grain}
    extra = args.keys() - {"source_id", "metric", "grain", "dimension_filters"}
    if grain == "day":
        if "from" not in extra or extra - {"from", "to"}:
            raise ValueError
        start = game.calendar_day(args["from"])
        end = game.calendar_day(args.get("to", args["from"]))
        if not 1 <= (end - start).days + 1 <= MAX_DAYS or end == date.max:
            raise ValueError
        spec.update({"from": start.isoformat(), "to": end.isoformat()})
    elif extra:
        raise ValueError
    return spec


class ReadCards(game.Boundary):
    def __init__(self, post, data, reader, realtime=False):
        super().__init__(post, data, reader.query)
        self.reader, self.realtime = reader, realtime

    def prepare(self, args, context):
        try:
            if self.realtime and any(not game.matches(TIMESTAMP, args.get(key)) for key in ('from', 'to')):
                raise ValueError
            spec = self.reader.query_spec(args) if self.realtime else retail_spec(args)
        except (ValueError, TypeError, OverflowError):
            return {"status": "rejected"}
        label = RT_METRICS[spec["metric"]].name if self.realtime else GOLD[spec["metric"]][0]
        kind = "realtime_query_confirmation" if self.realtime else "query_confirmation"
        return self.card(context, kind, {"query": dict(spec, label=label)}, "confirmation_required", spec)

    def cancel(self, args, context):
        token = context["event"].get("token")
        if args or type(token) is not str:
            return {"status": "denied"}
        with self.lock:
            self.prune()
            card = self.cards.get(token)
            if card is None or card[1] != context["thread"]:
                return {"status": "denied"}
            del self.cards[token]
        return {"status": "cancelled"}

    def query_result(self, spec, context):
        if self.realtime:
            data = self.reader.query(spec)
            rows = data["rows"]
            lines = []
            for row in rows[:PREVIEW_ROWS]:
                result = row["result"]
                dim = row["dimension_value"]
                dimension = "" if dim is None else f" · {dim or '미분류'}"
                if "products" in result:
                    value = " · ".join(f"{p['product_id']} {p['purchase_count']}건" for p in result["products"])
                    value = value or "구매 상품 없음"
                elif "revenue" in result:
                    value = f"구매 {result['purchase_count']}건 · 근사 구매액 {result['revenue']}"
                else:
                    value = f"{result['count']}{data['unit']}"
                lines.append(
                    f"{row['window_start']} ~ {row['window_end']}{dimension} · {row['status_label']} · {value}"
                    f"\n갱신 {row['updated_at']} · 버전 {row['job_version']}"
                )
            table = preview(lines, len(rows))
            if data["row_limit_reached"]:
                table += "\n조회 상한 1,000행에 도달했습니다."
            payload = {
                "summary": f"{data['name']} · {data['status_label'] or '데이터 없음'}",
                "definition": f"{data['definition']}\n출처 {data['source']} · 단위 {data['unit']}\n"
                              f"{data['start']} ~ {data['end']} (끝 시각 제외)",
                "data_as_of": data["data_as_of"], "preview_table": table,
            }
        else:
            metric = spec["metric"]
            days = [game.calendar_day(spec[key]) if key in spec else None for key in ("from", "to")]
            (version, _, as_of), rows = self.reader.query(metric, *days)
            label, definition, unit, _ = GOLD[metric]
            columns = " · ".join(GOLD_COLUMNS[metric])
            values = [f"{key}  " + " · ".join(str(value) for value in row) for key, row in rows]
            payload = {
                "summary": f"{label} · 게시 완료 · v{version}",
                "definition": f"{definition} ({unit})\n출처 Retail Gold" +
                              (" · 고객 등급은 시뮬레이션 데이터" if metric != "daily_sales" else ""),
                "data_as_of": as_of, "preview_table": columns + "\n" + preview(values, len(rows)),
            }
        return self.deliver(context, "query_result", payload, "posted")


class Combined:
    def __init__(self, base, post, data, gold, rt):
        self.base = base
        self.gold = ReadCards(post, data, gold)
        self.country = country.CountryCards(post, data)
        self.rt = ReadCards(post, data, rt, realtime=True)

    def __call__(self, operation, args, context):
        if (type(args) is not dict or type(context) is not dict
                or (context.get("channel"), context.get("user")) != (game.CHANNEL, game.USER)
                or not game.matches(game.TS, context.get("thread")) or type(context.get("event")) is not dict):
            return {"status": "denied"}
        kind, event = context.get("kind"), context["event"]
        try:
            if operation == "query" and kind == "realtime_query_click":
                if event.get("action") == "cancel":
                    return self.rt.cancel(args, context)
                return self.rt(operation, args, dict(context, kind="query_click"))
            if operation == "query" and kind == "query_click":
                for boundary in (self.country, self.gold):
                    result = boundary(operation, args, context)
                    if result["status"] != "denied":
                        return result
                return self.base(operation, args, context)
            if kind == "request" and not event:
                return self.request(operation, args, context)
            return self.base(operation, args, context)
        except Exception:
            return {"status": "unavailable"}

    def request(self, operation, args, context):
        source = args.get("source_id")
        if operation == "query" and source == RETAIL:
            if args.get("metric") == country.METRIC:
                return self.country.prepare(args, context)
            return self.gold.prepare(args, context)
        if operation == "query" and source == RT:
            return self.rt.prepare(args, context)
        if operation == "metrics list" and not args:
            base = self.base(operation, args, context)
            if base["status"] != "ok":
                return base
            catalog = self.rt.reader.catalog()["sources"][RT]
            base["metrics"].extend(
                {"source_id": RETAIL, "metric": key, "label": label, "definition": definition,
                 "unit": unit, "grains": [grain], "dimension_values": {}}
                for key, (label, definition, unit, grain) in GOLD.items()
            )
            base["metrics"].append(country.metadata())
            base["metrics"].extend(
                {"source_id": RT, "metric": key, "label": meta["label"],
                 "definition": RT_METRICS[key].definition, "unit": RT_METRICS[key].unit,
                 "grains": meta["grains"], "dimension_values": {
                     dim: catalog["dimension_values"][dim] for dim in meta["dimensions"]
                 }}
                for key, meta in catalog["metrics"].items()
            )
            return base
        if operation == "source describe" and args == {"source_id": source} and source in (RETAIL, RT):
            tables = ({**GOLD_COLUMNS, country.METRIC: country.COLUMNS} if source == RETAIL
                      else dict.fromkeys(RT_METRICS, RT_COLUMNS))
            return {"status": "ok", "tables": {
                key: {"role": "published_aggregate" if source == RETAIL else "realtime_window",
                      "columns": columns} for key, columns in tables.items()
            }, "relationships": [], "profile": {}}
        return self.base(operation, args, context)


def open_boundary(source, home, data):
    base = game.open_boundary(source, home, data)
    gold, rt = open_readers()
    source.query_tools = tool_contract(rt)
    source.realtime_query_enabled = True
    return Combined(base, source.post, data, gold, rt)

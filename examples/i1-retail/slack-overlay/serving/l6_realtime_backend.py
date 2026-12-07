"""Realtime catalog, query scope, and renderer input for the configured L6 Boundary."""

from collections.abc import Iterable
from datetime import datetime
from hashlib import sha256
from http.client import HTTPException
import json
from math import isfinite

from serving.desktop_clickhouse import READONLY_USER, clickhouse_fetcher
from serving.realtime_query import (
    EVENT_TYPES,
    METRICS,
    SOURCE,
    Fetch,
    MenuSelection,
    menu_bounds,
    query_menu,
    validate_dimension_value,
)

SOURCE_ID = "rt"
CONTRACT_VERSION = 2
_METRIC_VERSION = "rt-v1"
_QUERY_KEYS = {"source_id", "metric", "grain", "dimension_filters", "from", "to"}


class RealtimeBackend:
    """The Boundary owns authorization, confirmation, rendering, and delivery."""

    def __init__(
        self, *, endpoint: str | None = None, fetch: Fetch | None = None,
        category_values: Iterable[str] = (),
    ) -> None:
        if (endpoint is None) == (fetch is None):
            raise ValueError("configure one of endpoint or fetch")
        if isinstance(category_values, str):
            raise ValueError("configure category values as a collection")
        categories = tuple(category_values)
        for value in categories:
            validate_dimension_value("category_top", value)
        self._category_values = tuple(sorted(set(categories)))
        self._fetch = clickhouse_fetcher(endpoint, READONLY_USER) if fetch is None else fetch

    def catalog(self) -> dict:
        """Return source metadata for metrics list. Freshness is available after a read."""
        definitions = {}
        for key, metric in METRICS.items():
            description = metric.definition
            unit = metric.unit
            if key == "rt.revenue_1m":
                description += " · 그래프는 근사 구매액을 표시합니다."
                unit = "원본 price 단위"
            elif key == "rt.top_products_5m":
                description += " · 그래프는 창별 1위 상품의 구매 수를 표시합니다."
            definitions[key] = {
                "label": metric.name, "description": description, "unit": unit,
                "version": _METRIC_VERSION, "grains": [f"{metric.window_minutes}m"],
                "dimensions": [metric.dimension] if metric.dimension else [], "review_label": None,
            }
        return {"sources": {SOURCE_ID: {
            "label": SOURCE, "contract_version": CONTRACT_VERSION, "data_as_of": None,
            "dimension_values": {"event_type": list(EVENT_TYPES), "category_top": list(self._category_values)},
            "metrics": definitions,
        }}}

    def query_spec(self, args: dict) -> dict:
        """Return the complete query scope with UTC bounds and an exclusive end."""
        spec, _ = self._prepare(args)
        return spec

    def _prepare(self, args: dict) -> tuple[dict, MenuSelection]:
        if type(args) is not dict or args.keys() - _QUERY_KEYS or args.get("source_id") != SOURCE_ID:
            raise ValueError("invalid realtime source or query fields")
        metric_id = args.get("metric")
        if type(metric_id) is not str or metric_id not in METRICS:
            raise ValueError("unknown realtime metric")
        metric = METRICS[metric_id]
        grain = f"{metric.window_minutes}m"
        if args.get("grain", grain) != grain:
            raise ValueError("unsupported realtime grain")
        filters = args.get("dimension_filters", {})
        if type(filters) is not dict or (filters and (not metric.dimension or filters.keys() != {metric.dimension})):
            raise ValueError("unsupported realtime dimension filter")
        dimension, value = next(iter(filters.items()), (None, None))
        if dimension == "category_top" and value not in self._category_values:
            raise ValueError("unregistered realtime category")
        start, end = args.get("from"), args.get("to")
        if type(start) is not str or type(end) is not str:
            raise ValueError("expected two offset-bearing realtime timestamps")
        selection = MenuSelection(
            metric_id, datetime.fromisoformat(start), datetime.fromisoformat(end),
            metric.window_minutes, dimension, value,
        )
        start, end = menu_bounds(selection)
        return {
            "source_id": SOURCE_ID, "metric": metric_id, "grain": grain,
            "dimension_filters": dict(filters), "from": start, "to": end,
        }, selection

    def query(self, spec: dict) -> dict:
        """Read the approved scope and return local renderer input.

        The response dates cover the returned windows. Each row retains its
        original structured result alongside the scalar fields used by the chart.
        """
        canonical, selection = self._prepare(spec)
        try:
            result = query_menu(selection, fetch=self._fetch, include_final=True)
            rows = result["rows"]
            for row in rows:
                row["event_date"] = row["window_start"]
                row["value"] = _chart_value(selection.metric, row["result"])
        except (OSError, HTTPException) as error:
            raise RuntimeError("realtime ClickHouse read failed") from error
        except (KeyError, TypeError, OverflowError) as error:
            raise ValueError("invalid realtime ClickHouse result") from error

        return {
            **result, "query": canonical, "data_origin": "local", "synthetic": False,
            "contract_version": CONTRACT_VERSION,
            "metric_definition": self.catalog()["sources"][SOURCE_ID]["metrics"][selection.metric],
            "query_hash": sha256(json.dumps(canonical, sort_keys=True).encode()).hexdigest(),
            "data_from": min((row["window_start"] for row in rows), default=None),
            "data_to": max((row["window_end"] for row in rows), default=None),
        }


def _chart_value(metric: str, result: dict) -> int | str | None:
    if metric == "rt.revenue_1m":
        value = result["revenue"]
        if type(value) is not str or not isfinite(float(value)):
            raise ValueError("expected a finite realtime purchase amount")
        return value
    if metric == "rt.top_products_5m":
        products = result["products"]
        if type(products) is not list:
            raise ValueError("expected a ranked realtime product list")
        if not products:
            return None
        value = products[0]["purchase_count"]
    else:
        value = result["count"]
    if type(value) is not int or value < 0:
        raise ValueError("expected a nonnegative realtime count")
    return value

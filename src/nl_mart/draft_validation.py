"""Check model proposals against a trusted, offline B3 catalog."""

import re
from collections.abc import Mapping
from dataclasses import dataclass

from generalization.source_v2.grain_decision import decide_grain
from generalization.source_v2.operator_rules import REQUIRED
from generalization.source_v2.validator import validate

from .offline_adapter import DraftError


OPERATORS = frozenset(REQUIRED) - {"custom"}
IDENTIFIER = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]{0,62}")


@dataclass(frozen=True)
class Measure:
    kind: str
    table: str
    column: str
    source: str = "raw"
    fine_grain: str | None = None
    definition: str | None = None


@dataclass(frozen=True)
class Catalog:
    source_config: dict
    columns: Mapping[str, Mapping[str, str]]
    measures: Mapping[str, Measure]
    events: Mapping[str, tuple[str, str]]
    dimensions: frozenset[str] = frozenset()
    actor_keys: Mapping[str, str] | None = None

    def has_column(self, table: str, column: str) -> bool:
        tables = self.source_config["tables"]
        return (table in tables and column in self.columns.get(table, {})
                and column not in tables[table].get("pii", {}))

    def public_schema(self) -> dict:
        return {
            "tables": {
                table: {"role": self.source_config["tables"][table]["role"], "columns": {
                    column: kind for column, kind in columns.items() if self.has_column(table, column)
                }}
                for table, columns in self.columns.items() if table in self.source_config["tables"]
            },
            "measures": [name for name, m in self.measures.items() if self.has_column(m.table, m.column)],
            "events": [name for name, (t, c) in self.events.items() if self.has_column(t, c)],
            "dimensions": sorted(d for d in self.dimensions if _dimension_exists(self, d)),
        }


def _dimension_exists(catalog: Catalog, dimension: str) -> bool:
    table, sep, column = dimension.partition(".")
    return bool(sep and catalog.has_column(table, column))


def _nonempty_unique(values: list) -> bool:
    return bool(values) and len(values) == len(set(values))


def _slots(mart: dict) -> list[str]:
    if mart["op"] == "aggregate":
        return mart["measures"]
    return [mart["measure"]] if "measure" in mart else []


def required_definitions(mart: dict, catalog: Catalog) -> frozenset[str]:
    names = {catalog.measures[name].definition or name for name in _slots(mart)}
    keys = set()
    if "revenue" in names:
        keys.update(("revenue_cancellations_refunds", "revenue_currency", "revenue_tax"))
    if "order_count" in names:
        keys.add("order_count_cancellations")
    if mart["op"] == "recurrence":
        keys.update(("retention_start", "retention_period", "retention_incomplete"))
    if mart["op"] == "sequence":
        keys.update(("funnel_steps", "funnel_scope", "funnel_attribution"))
    return frozenset(keys)


def check_draft(mart: dict, catalog: Catalog, allowed_operations: frozenset[str]) -> DraftError | None:
    op = mart.get("op")
    if not isinstance(op, str) or op not in OPERATORS or op not in allowed_operations:
        return DraftError.ROUTE_MISMATCH
    if not isinstance(mart.get("name"), str) or not IDENTIFIER.fullmatch(mart["name"]):
        return DraftError.INVALID_CONFIGURATION
    # B3 checks the original payload. Business definitions are checked again after answers.
    config = {**catalog.source_config, "marts": [mart]}
    errors = validate(config)
    if any(error["reason"] != "required business definition missing" for error in errors):
        return DraftError.INVALID_CONFIGURATION

    grains = mart.get("grains", [])
    if "grains" in mart and not _nonempty_unique(grains):
        return DraftError.INVALID_CONFIGURATION
    by = mart.get("by", [])
    if "by" in mart and not _nonempty_unique(by):
        return DraftError.INVALID_CONFIGURATION
    if "as_of" in mart:
        return DraftError.INVALID_CONFIGURATION  # No join semantics are established here.
    if any(d not in catalog.dimensions or not _dimension_exists(catalog, d) for d in by):
        return DraftError.DATA_UNAVAILABLE

    measures = _slots(mart)
    if op == "aggregate" and not _nonempty_unique(measures):
        return DraftError.INVALID_CONFIGURATION
    if any(name not in catalog.measures for name in measures):
        return DraftError.DATA_UNAVAILABLE
    tables = set()
    for name in measures:
        measure = catalog.measures[name]
        if not catalog.has_column(measure.table, measure.column):
            return DraftError.DATA_UNAVAILABLE
        tables.add(measure.table)
        if op == "window" and measure.kind not in {"count", "sum"}:
            return DraftError.INVALID_CONFIGURATION
        for grain in grains or [measure.fine_grain or "day"]:
            ruling = decide_grain(kind=measure.kind, source=measure.source,
                                  fine_grain=measure.fine_grain, target_grain=grain)
            if ruling.reason == "original_rows_required":
                return DraftError.ORIGINAL_ROWS_REQUIRED
            if ruling.status != "allowed":
                return DraftError.INVALID_CONFIGURATION

    steps = mart.get("steps", [])
    if op == "rank" and not 1 <= mart["top_n"] <= 100:
        return DraftError.INVALID_CONFIGURATION
    if op == "window" and (mart["function"] != "period_to_date" or grains != ["day"]):
        return DraftError.INVALID_CONFIGURATION
    if op == "sequence" and (not _nonempty_unique(steps) or len(steps) > 64):
        return DraftError.INVALID_CONFIGURATION
    if op == "recurrence":
        steps = [mart["start"]["action"], mart["again"]["action"]]
        days = mart["within_days"]
        if not _nonempty_unique(days) or any(not 1 <= n <= 366 for n in days):
            return DraftError.INVALID_CONFIGURATION
    for step in steps:
        if step not in catalog.events or not catalog.has_column(*catalog.events[step]):
            return DraftError.DATA_UNAVAILABLE
        tables.add(catalog.events[step][0])
    if len(tables) != 1 or any(d.partition(".")[0] not in tables for d in by):
        return DraftError.INVALID_CONFIGURATION
    table = next(iter(tables))
    if op == "sequence" and mart["within"] == "session":
        bindings = {
            name: spec["mapping"] for name, spec in catalog.source_config["tables"].items()
            if spec["role"] == "event_stream" and {"action", "session_key"} <= spec.get("mapping", {}).keys()
        }
        if by or grains or bindings.keys() != {table}:
            return DraftError.INVALID_CONFIGURATION
        action, session = bindings[table]["action"], bindings[table]["session_key"]
        if (action == session or not catalog.has_column(table, session)
                or any(catalog.events[step] != (table, action) for step in steps)):
            return DraftError.INVALID_CONFIGURATION
    elif op in {"sequence", "recurrence"}:
        actor = (catalog.actor_keys or {}).get(table, "")
        if not catalog.has_column(table, actor):
            return DraftError.INVALID_CONFIGURATION
        if op == "sequence":
            scope = mart["within"]
            if (mart["mode"] != "ordered" or scope.get("actor") is not True
                    or not 1 <= scope["days"] <= 366):
                return DraftError.INVALID_CONFIGURATION
    return None

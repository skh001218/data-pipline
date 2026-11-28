"""Project one checked synthetic generated metric into the existing G3 catalog shape."""
from dataclasses import dataclass, field
from typing import Literal

from .daily_aggregate_candidate import prepare_daily_aggregate


@dataclass(frozen=True)
class GeneratedMetricPreview:
    catalog: dict
    day_counts: tuple[tuple[str, int], ...] = ()
    publication_allowed: Literal[False] = field(default=False, init=False)


def preview_generated_metric(config: dict, events: tuple[tuple[str, str, int], ...]) -> GeneratedMetricPreview:
    """Build an isolated in-memory menu input, never a publication registry entry."""
    catalog: dict = {"sources": {}, "patterns": {}}
    # Reuse the actual generator, bounded SQLite execution and independent value check.
    checked = prepare_daily_aggregate(config, "daily_event_totals", events)
    if checked.status != "ready_offline" or not checked.rows:
        return GeneratedMetricPreview(catalog)

    # Only the confirmed COUNT of this exact fixture is advertised; the generator
    # validates the model contract and the runner validates the output column and values.
    counts = tuple((day, count) for day, count, _ in checked.rows)
    catalog["sources"][config["source_id"]] = {
        "schema": "synthetic_only",
        "date_from": counts[0][0],
        "date_to": counts[-1][0],
        "contract_version": config["contract_version"],
        "dimension_values": {},
        "metrics": {"event_count": {
            "label": "합성 일별 이벤트 수",
            "description": "로컬 합성 입력의 일별 이벤트 건수. 관측 기간 완전성이나 게시를 뜻하지 않습니다.",
            "unit": "count", "version": "synthetic_preview", "grains": ["day"],
            "dimensions": [], "pattern": "daily_activity",
        }},
    }
    return GeneratedMetricPreview(catalog, counts)

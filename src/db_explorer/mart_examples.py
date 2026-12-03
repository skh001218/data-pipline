"""Deterministic F-18 question text for the pinned mart contracts."""

from collections.abc import Mapping


# Keep the pins aligned with mart_catalog and the MetricFlow registration.
# This module can be used without loading either database adapter.
_B5_CONTRACT = {
    "source_id": "rees46",
    "source_table": "b2.app_events",
    "mart_id": "daily_event_totals",
    "adapter_revision": "v21.6/b5-backend-80afe22588e0-runtime-1",
    "operation": "aggregate",
    "model_config_sha256": "1e57c114aaba878adee523ea73e0ed4d0d23043767f017a2cf59a3d625914a93",
}
_B5_METRIC = "b5_daily_event_count"

# IDs for realtime measures are the keys of the mart's result payload.
_REALTIME_EXAMPLES = {
    "rt.events_1m": (
        ("count",),
        "가장 최근 1분 집계 창에서 이벤트 유형별로 몇 건이 기록됐나요?",
    ),
    "rt.revenue_1m": (
        ("purchase_count", "revenue"),
        "가장 최근 1분 집계 창에서 대분류별 구매 건수와 근사 구매액은 얼마인가요?",
    ),
    "rt.active_users_5m": (
        ("count",),
        "가장 최근 5분 집계 창에서 활동한 고유 사용자는 몇 명인가요?",
    ),
    "rt.top_products_5m": (
        ("products",),
        "가장 최근 5분 집계 창에서 구매 건수가 가장 많은 상품은 무엇인가요? "
        "최대 10개를 구매 건수와 함께 보여 주세요. 동점이면 상품 ID가 작은 순서로 보여 주세요.",
    ),
}


def batch_mart_examples(mart: Mapping[str, object]) -> dict:
    """Select static text for a batch mart registry row with the pinned model."""
    if isinstance(mart, Mapping) and all(
        mart.get(key) == expected for key, expected in _B5_CONTRACT.items()
    ):
        return {
            "status": "ok",
            "measures": (_B5_METRIC,),
            "examples": ("게시된 데이터 중 가장 최근 UTC 날짜의 이벤트는 몇 건인가요?",),
        }
    return _missing()


def realtime_mart_examples(name: str) -> dict:
    """Select static text by exact realtime catalog name."""
    if type(name) is str and name in _REALTIME_EXAMPLES:
        measures, question = _REALTIME_EXAMPLES[name]
        return {"status": "ok", "measures": measures, "examples": (question,)}
    return _missing()


def _missing() -> dict:
    return {"status": "missing", "reason": "unrecognized_mart_contract", "measures": (), "examples": ()}

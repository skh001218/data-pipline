"""G-08 내부 명시 선택용 고정 등록부. Slack 공개 목록에는 연결하지 않는다.

식별자 열 이름만 기술한다. 식별자 값, 연결, 실행, 결과 반출 기능은 없다.
게시 상태와 실제 DB 동등성은 이 오프라인 등록부로 증명할 수 없다.
"""

from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True, slots=True)
class PatternDescriptor:
    """원래 그레인과 고정 범위를 보존하는 불변 메타데이터."""

    pattern_id: str
    source_id: str
    relation: str
    grain_columns: tuple[str, ...]
    value_column: str
    date_column: str | None
    fixed_filters: tuple[tuple[str, str], ...]
    date_scope: str
    fixed_step: str | None = None
    availability: str = "not_checked_offline"
    limitation: str = "원래 전체 그레인의 일별 컴파일만 지원하며 실제 DB 동등성은 미검증입니다"


# 소스와 상태 필터로 상수인 열은 아래 정규화 그레인에서 제외한다.
# category_key의 결측 대체 문자열 충돌을 막는 원래 결측 플래그는 보존한다.
_PATTERNS = MappingProxyType({
    "top_objects": PatternDescriptor(
        pattern_id="top_objects", source_id="nasa_http", relation="top_objects",
        grain_columns=("event_date", "object_id"), value_column="event_count",
        date_column="event_date", date_scope="day",
        fixed_filters=(("data_origin", "real"), ("source_id", "nasa_http"))),
    "session_summary": PatternDescriptor(
        pattern_id="session_summary", source_id="nasa_http", relation="session_summary",
        grain_columns=("session_key",), value_column="event_count",
        date_column="session_start_utc", date_scope="utc_session_start_day",
        fixed_filters=(("data_origin", "real"), ("source_id", "nasa_http")),
        availability="awaiting_isolated_nasa_session_mart",
        limitation="격리 NASA 세션 마트 대기: UTC 세션 시작일로 전체 세션을 선택하며 "
                   "이벤트 날짜로 자르지 않습니다. 비일별 세션 그레인의 MetricFlow 컴파일은 미지원입니다"),
    "ordered_funnel": PatternDescriptor(
        pattern_id="ordered_funnel", source_id="rees46", relation="mart_funnel_ordered",
        grain_columns=("session_start_date", "category_key", "category_id_missing"),
        value_column="purchase_reach", date_column="session_start_date", date_scope="day",
        fixed_filters=(("data_origin", "real"), ("session_scope", "final")),
        fixed_step="purchase"),
    "customer_summary": PatternDescriptor(
        pattern_id="customer_summary", source_id="online_retail_ii", relation="customer_summary",
        grain_columns=("actor_id",), value_column="order_count", date_column=None,
        date_scope="published_snapshot",
        fixed_filters=(("data_origin", "real"), ("source_id", "online_retail_ii")),
        limitation="게시 snapshot 전체의 고객별 주문 수이며 날짜 필터는 없습니다. "
                   "시간 차원 없는 snapshot의 MetricFlow 컴파일은 미지원입니다"),
})


def get_pattern(pattern_id: str) -> PatternDescriptor:
    """네 고정 패턴만 반환하며 입력 원문을 오류에 포함하지 않는다."""
    if type(pattern_id) is not str or pattern_id not in _PATTERNS:
        raise ValueError("지원하지 않는 내부 패턴입니다")
    return _PATTERNS[pattern_id]


def get_metricflow_spec(pattern_id: str) -> dict:
    """일별 두 형태의 최소 고정 dbt/MetricFlow 정의와 전체 그룹을 반환한다.

    실행기나 범용 생성기가 아니다. 반환값은 독립 사본이며 DB 접속은 없다.
    max는 날짜와 모든 원래 차원을 함께 그룹화할 때만 원래 마트 값을 보존한다.
    상위 기간 집계나 차원 제거를 허용하는 공개 질의 API로 사용하면 안 된다.
    관계는 스키마 미지정 고정 테이블명이며 실제 게시 스키마 연결은 범위 밖이다.
    explain은 생성되지 않은 dbt 관계를 참조한다. 모델 생성·게시·행 검증은 별도다.
    """
    descriptor = get_pattern(pattern_id)
    if descriptor.date_scope != "day":
        raise ValueError(descriptor.limitation)
    model = "g08_" + descriptor.pattern_id
    measure = model + "_value"
    day = descriptor.date_column
    dimensions = tuple(c for c in descriptor.grain_columns if c != day)
    columns = (*descriptor.grain_columns, descriptor.value_column)
    selected = ", ".join(f'"{c}"' for c in columns)
    filters = " AND ".join(f'"{c}" = \'{v}\'' for c, v in descriptor.fixed_filters)
    # 복합 키는 DB 내부 식으로만 남는다. 열 값의 수집·출력·재해싱은 하지 않는다.
    key = "ROW(" + ", ".join(f'"{c}"' for c in descriptor.grain_columns) + ")::text"
    return {
        "model_sql": f'SELECT {selected}\nFROM "{descriptor.relation}"\nWHERE {filters}\n',
        "semantic_model": {
            "name": model, "model": f"ref('{model}')",
            "defaults": {"agg_time_dimension": day},
            "entities": [{"name": model, "type": "primary", "expr": key}],
            "dimensions": [
                {"name": day, "type": "time", "type_params": {"time_granularity": "day"}},
                *({"name": c, "type": "categorical"} for c in dimensions)],
            "measures": [{"name": measure, "expr": descriptor.value_column, "agg": "max"}],
        },
        "metric": {"name": model, "label": model, "type": "simple",
                   "type_params": {"measure": measure}},
        "group_by_names": ("metric_time__day", *(model + "__" + c for c in dimensions)),
    }

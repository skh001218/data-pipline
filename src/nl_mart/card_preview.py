"""Read-only approval-card evidence for the pinned L2 synthetic daily count."""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from threading import Lock
from time import perf_counter_ns

from generalization.source_v2.mart_candidate_gate import FailedMartCandidate, gate_candidate_grain


_SYNTHETIC_DAYS = (date(2026, 11, 29),) * 2 + (date(2026, 11, 30),) * 3
_MAX_EVENTS = 16
_WHOLE_RUN_UNKNOWN = "전체 실행 미측정"


@dataclass(frozen=True)
class CardPreview:
    sample_scope: str
    sample_rows: tuple[str, ...] = ()
    estimated_time: str = _WHOLE_RUN_UNKNOWN


_UNSUPPORTED = CardPreview("미산출 · 지원되는 합성 일별 이벤트 건수 설정 없음")
_INVALID_FIXTURE = CardPreview("미산출 · 합성 표본 검증 실패")


def _supports(config: dict) -> bool:
    mart = {key: value for key, value in config["marts"][0].items() if key != "name"}
    tables = config["tables"]
    return (
        config["source_id"] == "synthetic_l2"
        and set(tables) == {"events"}
        and tables["events"].get("role") == "event_stream"
        and tables["events"].get("key") == "event_key"
        and tables["events"].get("time") == "event_time"
        and not config.get("definitions")
        and not config.get("relationships")
        and not config.get("identity_links")
        and mart == {"op": "aggregate", "measures": ["event_count"], "grains": ["day"]}
    )


def _observe(days: tuple[date, ...]) -> CardPreview:
    start = perf_counter_ns()
    counts = tuple(sorted(Counter(days).items()))
    keys = tuple((day,) for day, _ in counts)
    verdict = gate_candidate_grain(keys, on_unique=len)
    if (isinstance(verdict, FailedMartCandidate)
            or not 1 <= verdict <= len(days)
            or any(count < 1 for _, count in counts)
            or sum(count for _, count in counts) != len(days)):
        return _INVALID_FIXTURE
    elapsed_ns = perf_counter_ns() - start

    estimate = _WHOLE_RUN_UNKNOWN
    if elapsed_ns > 0:
        estimate = f"표본 한정 추정 · 동일 합성 표본 1회 관측 {elapsed_ns:,} ns. {estimate}"
    return CardPreview(
        f"합성 UTC 일별 이벤트 {len(days)}건에서 일별 건수 {len(counts)}행",
        tuple(f"{day.isoformat()}  event_count={count}" for day, count in counts),
        estimate,
    )


class SyntheticCardPreview:
    """Keep one stable observation for the same bounded, server-owned fixture."""

    def __init__(self, read_days: Callable[[], tuple[date, ...]] = lambda: _SYNTHETIC_DAYS) -> None:
        self._read_days = read_days
        self._lock = Lock()
        self._days: tuple[date, ...] = ()
        self._preview = _INVALID_FIXTURE

    def for_validated_config(self, config: dict) -> CardPreview:
        if not _supports(config):
            return _UNSUPPORTED
        with self._lock:
            days = self._read_days()
            if type(days) is not tuple or not 1 <= len(days) <= _MAX_EVENTS or any(
                type(day) is not date for day in days
            ):
                self._days = ()
                self._preview = _INVALID_FIXTURE
            elif days != self._days:
                self._preview = _observe(days)
                self._days = days
            return self._preview

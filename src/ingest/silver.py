"""하루치 bronze 원본을 보존하며 최소 silver 행과 격리 행을 준비한다."""

from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re
from typing import TypedDict, cast

import pyarrow as pa
import pyarrow.parquet as pq

from lake_io import BronzeSnapshot, LocalBackend, ManifestError, reading_bronze_snapshot
from lake_io.bronze_runs import BronzeOutput


_ORIGINAL_FIELDS = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)
_SOURCE_FIELDS = ("source_file_id", "source_record_no", "event_date")
_DUPLICATE = "content_duplicate_suspect"
_REQUIRED_FIELDS = ("event_time", "event_type", "product_id", "user_id", "user_session")
_EVENT_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC")


@dataclass
class SilverResult:
    """입력 집계와 원본을 보존한 분류 결과를 담는다."""

    input_count: int = 0
    retransmission_count: int = 0
    silver_rows: list[dict] = field(default_factory=list)
    quarantine_rows: list[dict] = field(default_factory=list)
    quarantine_reason_counts: Counter[str] = field(default_factory=Counter)

    @property
    def silver_count(self) -> int:
        return len(self.silver_rows)

    @property
    def quarantine_count(self) -> int:
        return len(self.quarantine_rows)


def _event_timestamp(value: str) -> datetime:
    """bronze의 정확한 UTC 시각 형식과 실제 달력을 확인한다."""
    if not isinstance(value, str) or _EVENT_TIME.fullmatch(value) is None:
        raise ValueError("잘못된 bronze UTC 시각 형식")
    return datetime.fromisoformat(value.removesuffix(" UTC")).replace(tzinfo=UTC)


def _is_missing(value: object) -> bool:
    """원본을 바꾸지 않고 빈 값과 공백만 있는 문자열을 판정한다."""
    return value is None or (isinstance(value, str) and not value.strip())


def _enrich(row: dict, day: date, allowed: Collection[str]) -> tuple[dict, str | None]:
    """원본 행의 사본에 파생 컬럼을 추가하거나 격리 사유를 반환한다."""
    if any(_is_missing(row.get(name)) for name in _REQUIRED_FIELDS):
        return row, "missing_required_value"
    try:
        timestamp = _event_timestamp(row["event_time"])
    except ValueError:
        return row, "event_time_unparseable"
    if timestamp.date() != day or row["event_date"] not in (day, day.isoformat()):
        return row, "outside_day"
    if row["event_type"] not in allowed:
        return row, "event_type_not_allowed"

    brand = row.get("brand")
    category_code = row.get("category_code")
    row.update(
        event_ts_utc=timestamp,
        session_key=f"{row['user_id']}|{row['user_session']}",
        brand_normalized="unknown" if _is_missing(brand) else brand,
        category_code_normalized="unknown" if _is_missing(category_code) else category_code,
    )
    return row, None


def _parse_price(value: str | None, threshold: Decimal | None) -> tuple[Decimal | None, list[str]]:
    """원본 문자열을 직접 Decimal로 해석하고 격리 없이 가격 플래그를 돌려준다."""
    if value == "":
        return None, ["price_missing"]
    if not isinstance(value, str):
        return None, ["price_unparseable"]
    try:
        price = Decimal(value)
    except InvalidOperation:
        return None, ["price_unparseable"]
    if not price.is_finite():
        return None, ["price_unparseable"]
    flags = []
    if price <= 0:
        flags.append("price_nonpositive")
    if threshold is not None and price > threshold:
        flags.append("price_extreme")
    return price, flags


def _consume_original_rows(rows: list[dict]) -> Iterator[dict]:
    """변환이 끝난 원본 슬롯의 참조를 입력 순서대로 해제한다."""
    slots = cast(list[dict | None], rows)
    for index in range(len(rows)):
        yield rows[index]
        slots[index] = None


def prepare_silver_rows(
    rows: Iterable[dict],
    *,
    day: date | str,
    allowed_event_types: Collection[str],
    price_extreme_threshold: Decimal | str | int | float | None = None,
    consume_rows: bool = False,
) -> SilverResult:
    """명시적으로 real인 D 행을 분류하고 재전송 제거를 별도 집계한다.

    출처 컬럼이 없는 기존 bronze는 검증된 D reader를 거쳐야 한다.
    극단값 기준은 호출자가 지정한 가격 상한으로, 상한을 초과할 때 표시한다.
    consume_rows를 켜면 호출자가 소유한 리스트를 사용하며 처리한 슬롯을 None으로 바꾼다.
    """
    return prepare_silver_rows_for_mode(
        rows,
        mode="real",
        day=day,
        allowed_event_types=allowed_event_types,
        price_extreme_threshold=price_extreme_threshold,
        consume_rows=consume_rows,
    )


def prepare_silver_rows_for_mode(
    rows: Iterable[dict],
    *,
    mode: str,
    day: date | str,
    allowed_event_types: Collection[str],
    price_extreme_threshold: Decimal | str | int | float | None = None,
    consume_rows: bool = False,
) -> SilverResult:
    """명시한 모드와 출처가 일치하는 행을 같은 규칙으로 분류한다."""
    if mode not in ("real", "fault_test"):
        raise ValueError("silver mode는 real 또는 fault_test여야 합니다")

    if isinstance(day, str):
        day = date.fromisoformat(day)
    threshold = None if price_extreme_threshold is None else Decimal(str(price_extreme_threshold))
    if threshold is not None and not threshold.is_finite():
        raise ValueError("가격 상한은 유한한 수여야 합니다")

    if consume_rows:
        if not isinstance(rows, list):
            raise TypeError("원본 행 소비에는 리스트가 필요합니다")
        rows = _consume_original_rows(rows)

    result = SilverResult()
    seen_ids: dict[str, tuple[dict, object]] = {}
    first_by_content: dict[tuple, dict] = {}
    for original in rows:
        # ID 재전송을 건너뛰기 전에 모드와 원본 출처가 일치하는지 확인한다.
        if original.get("data_origin") != mode:
            raise ValueError(f"silver 입력의 data_origin은 {mode}이어야 합니다")
        result.input_count += 1
        event_id = original["source_event_id"]
        content = tuple(original.get(name) for name in _ORIGINAL_FIELDS)
        if event_id in seen_ids:
            # 결과 행과 변환 전 가격만 공유한다. 나머지 원본 필드는 enrich가 변경하지 않는다.
            prior, prior_price = seen_ids[event_id]
            prior_payload = tuple(
                prior_price if name == "price" else prior.get(name)
                for name in _ORIGINAL_FIELDS
            ) + tuple(prior[name] for name in _SOURCE_FIELDS)
            payload = content + tuple(original[name] for name in _SOURCE_FIELDS)
            if prior_payload != payload:
                raise ValueError(f"같은 source_event_id에 서로 다른 원본 행: {event_id}")
            result.retransmission_count += 1
            continue

        row, reason = _enrich(original.copy(), day, allowed_event_types)
        if reason is None:
            # 내용 중복 키는 Decimal 변환 전의 원본 가격 표기를 포함한다.
            row["price_raw"] = row.get("price")
            row["price"], flags = _parse_price(row["price_raw"], threshold)
            first = first_by_content.setdefault(content, row)
            if first is not row:
                flags.append(_DUPLICATE)
                if _DUPLICATE not in first["quality_flags"]:
                    first["quality_flags"].append(_DUPLICATE)
            row["quality_flags"] = flags
            result.silver_rows.append(row)
        else:
            row["reason_code"] = reason
            result.quarantine_rows.append(row)
            result.quarantine_reason_counts[reason] += 1
        # 이미 결과에 살아 있는 행을 재사용하고 12열 원본 튜플을 하루 내내 중복 보유하지 않는다.
        seen_ids[event_id] = (row, original.get("price"))
    return result


@dataclass(frozen=True)
class BronzeDay:
    """검증한 D 행과 해당 행을 읽은 불변 bronze 입력 식별자."""

    run_id: str
    version: str
    source_file_id: str
    day: date
    input_count: int
    rows: list[dict]
    original_field_missing_counts: dict[str, int] | None = None


def _bronze_partition(
    snapshot: BronzeSnapshot, source_file_id: str, expected_run_id: str, day: date,
) -> tuple[BronzeOutput, tuple[Path, ...]]:
    """공개 스냅샷에서 예상 run과 원본에 해당하는 D 파티션을 고른다."""
    run = snapshot.run
    if run.run_id != expected_run_id:
        raise ManifestError(f"예상한 활성 bronze run ID와 다름: {run.run_id}")
    if run.source_file_id != source_file_id:
        raise ManifestError("예상한 활성 bronze source_file_id와 다름")

    partition = f"event_date={day.isoformat()}"
    for output, paths in zip(run.outputs, snapshot.files, strict=True):
        if (output.dataset, output.partition) == ("bronze_real", partition):
            return output, paths
    raise ManifestError(f"활성 bronze run에 요청 파티션이 없음: {partition}")


def _bronze_file_columns(parquet: pq.ParquetFile) -> list[str]:
    """파일마다 필수 컬럼을 검사하고 기존 파일의 선택적 출처 컬럼을 처리한다."""
    columns = [*_ORIGINAL_FIELDS, *_SOURCE_FIELDS, "source_event_id"]
    field_names = parquet.schema_arrow.names
    missing_fields = set(columns).difference(field_names)
    if missing_fields:
        raise ManifestError(f"D Parquet 필수 컬럼 누락: {', '.join(sorted(missing_fields))}")
    if "data_origin" in field_names:
        columns.append("data_origin")
    return columns


def read_bronze_day(
    backend: LocalBackend,
    *,
    reader_id: str,
    source_file_id: str,
    expected_run_id: str,
    day: date | str,
) -> BronzeDay:
    """활성 run 전체의 pin·기본 검증을 유지하고 D 행만 읽어 집계한다."""
    if isinstance(day, str):
        day = date.fromisoformat(day)
    # 전체 run의 파일 크기·SHA 검증은 공개 스냅샷 API가 수행한다.
    with reading_bronze_snapshot(backend, reader_id, source_file_id) as snapshot:
        run = snapshot.run
        output, paths = _bronze_partition(snapshot, source_file_id, expected_run_id, day)
        rows = []
        for path in paths:
            with pq.ParquetFile(path) as parquet:
                for batch in parquet.iter_batches(columns=_bronze_file_columns(parquet)):
                    rows.extend(batch.to_pylist())
        if len(rows) != output.rows:
            raise ManifestError("D 파일의 실제 행 수가 manifest와 다름")
        if any(row.get("source_file_id") != source_file_id for row in rows):
            raise ManifestError("D 행의 source_file_id가 활성 run과 다름")
        if any(row.get("event_date") != day for row in rows):
            raise ManifestError("D 행의 event_date가 요청한 파티션과 다름")
        # 검증된 bronze_real에서 출처 컬럼이 없는 기존 행에만 real 근거를 부여한다.
        for row in rows:
            if row.setdefault("data_origin", "real") != "real":
                raise ManifestError("bronze_real D 행의 data_origin은 real이어야 합니다")
        return BronzeDay(run.run_id, output.version, run.source_file_id, day, output.rows, rows)


class _PreparedSilverDay(TypedDict):
    bronze: BronzeDay
    silver: SilverResult


def prepare_silver_day_from_lake(
    backend: LocalBackend,
    *,
    reader_id: str,
    source_file_id: str,
    expected_run_id: str,
    day: date | str,
    allowed_event_types: Collection[str],
    expected_input_count: int | None = None,
    batch_size: int = 65536,
    stage_callback: Callable[[str, BronzeDay | None], None] | None = None,
) -> _PreparedSilverDay:
    """고정한 D 파티션을 스트리밍하고 전체 입력을 검사한 결과만 돌려준다.

    콜백은 영수증 단계와 검증을 마친 bronze 메타데이터만 전달한다.
    """
    if isinstance(day, str):
        day = date.fromisoformat(day)
    missing_counts = dict.fromkeys(_ORIGINAL_FIELDS, 0)

    def report(stage: str, bronze: BronzeDay | None = None) -> None:
        if stage_callback is not None:
            stage_callback(stage, bronze)

    report("read_bronze")
    # 공개 API가 전체 run의 파일을 검증하고 실제 행 수 검사까지 pin을 유지한다.
    with reading_bronze_snapshot(backend, reader_id, source_file_id, verify=True) as snapshot:
        output, paths = _bronze_partition(snapshot, source_file_id, expected_run_id, day)
        actual_count = 0

        def verified_rows() -> Iterator[dict]:
            nonlocal actual_count
            try:
                for path in paths:
                    with pq.ParquetFile(path) as parquet:
                        columns = _bronze_file_columns(parquet)
                        for batch in parquet.iter_batches(
                            batch_size=batch_size, columns=columns, use_threads=False,
                        ):
                            # Arrow 배치에서 현재 행만 Python dict로 만든다.
                            arrays = tuple(zip(batch.schema.names, batch.columns, strict=True))
                            for index in range(batch.num_rows):
                                row = {name: array[index].as_py() for name, array in arrays}
                                if row["source_file_id"] != source_file_id:
                                    raise ManifestError("D 행의 source_file_id가 활성 run과 다름")
                                if row["event_date"] != day:
                                    raise ManifestError("D 행의 event_date가 요청한 파티션과 다름")
                                # 검증된 bronze_real의 기존 행에서만 출처 기본값을 사용한다.
                                if row.setdefault("data_origin", "real") != "real":
                                    raise ManifestError("bronze_real D 행의 data_origin은 real이어야 합니다")
                                actual_count += 1
                                # 분류가 재전송을 건너뛰기 전에 원본 결측을 센다.
                                for field in _ORIGINAL_FIELDS:
                                    missing_counts[field] += _is_missing(row.get(field))
                                yield row
                if actual_count != output.rows:
                    raise ManifestError("D 파일의 실제 행 수가 manifest와 다름")
            except Exception:
                report("read_bronze")
                raise

        report("prepare_silver")
        # 한 번의 호출에서 모든 배치와 파일에 걸쳐 ID 및 내용 중복을 판정한다.
        rows = verified_rows()
        try:
            result = prepare_silver_rows(rows, day=day, allowed_event_types=allowed_event_types)
        finally:
            rows.close()

        bronze = BronzeDay(
            snapshot.run.run_id, output.version, snapshot.run.source_file_id, day,
            actual_count, [], missing_counts,
        )
        report("input_count", bronze)
        if expected_input_count is not None and expected_input_count != actual_count:
            raise ManifestError("bronze D 입력 행 수 불일치")

    report("prepare_silver")
    return {"bronze": bronze, "silver": result}


def _parquet_price_type(rows: Iterable[dict]) -> pa.DataType:
    """값을 반올림 없이 담도록 후보 파일의 Decimal 정밀도와 스케일을 구한다."""
    integer_digits = scale = 0
    for row in rows:
        price = row["price"]
        if price is None or price.is_zero():
            continue
        integer_digits = max(integer_digits, price.adjusted() + 1)
        parts = price.as_tuple()
        fractional_digits = -parts.exponent
        # 원래 표기는 price_raw에 있으므로 불필요한 소수 끝자리 0은 세지 않는다.
        for digit in reversed(parts.digits):
            if fractional_digits <= 0 or digit != 0:
                break
            fractional_digits -= 1
        scale = max(scale, fractional_digits)

    precision = max(1, integer_digits + scale)
    if precision <= 38:
        return pa.decimal128(precision, scale)
    if precision <= 76:
        return pa.decimal256(precision, scale)
    raise ValueError("후보 Parquet price를 손실 없이 저장하려면 Decimal 정밀도 76을 초과합니다")


def write_silver_candidates(
    backend: LocalBackend, *, run_id: str, day: date, result: SilverResult
) -> dict[str, Path]:
    """격리 backend의 staging에 후보 Parquet 두 개를 쓰고 행 수를 확인한다."""
    if result.input_count != result.silver_count + result.quarantine_count + result.retransmission_count:
        raise ValueError("입력 행 수와 silver·격리·재전송 합계가 다름")
    if any(row["event_ts_utc"].date() != day for row in result.silver_rows):
        raise ValueError("silver 후보 행의 UTC 날짜가 staging 파티션과 다름")

    # 결과가 0행이어도 후보 Parquet에 가격의 Decimal 및 원문 문자열 타입을 둔다.
    common_fields = [
        *(pa.field(name, pa.string()) for name in _ORIGINAL_FIELDS if name != "price"),
        pa.field("source_file_id", pa.string()),
        pa.field("source_record_no", pa.int64()),
        pa.field("source_event_id", pa.string()),
        pa.field("event_date", pa.date32()),
        pa.field("data_origin", pa.string()),
    ]
    silver_schema = pa.schema([
        *common_fields,
        pa.field("price_raw", pa.string()),
        pa.field("price", _parquet_price_type(result.silver_rows)),
        pa.field("event_ts_utc", pa.timestamp("us", tz="UTC")),
        pa.field("session_key", pa.string()),
        pa.field("quality_flags", pa.list_(pa.string())),
        pa.field("brand_normalized", pa.string()),
        pa.field("category_code_normalized", pa.string()),
    ])
    quarantine_schema = pa.schema([
        *common_fields, pa.field("price", pa.string()), pa.field("reason_code", pa.string()),
    ])

    paths: dict[str, Path] = {}
    partition = f"event_date={day.isoformat()}"
    try:
        for dataset, rows, schema in (
            ("silver_events", result.silver_rows, silver_schema),
            ("quarantine_silver", result.quarantine_rows, quarantine_schema),
        ):
            directory = backend.staging_dir(dataset, partition, run_id)
            path = directory / "part-000000.parquet"
            with path.open("xb") as stream:
                paths[dataset] = path
                if any(isinstance(row.get("event_date"), str) for row in rows):
                    # 문자열 날짜 입력도 원본 dict 그대로 두고 Parquet 날짜 타입으로 기록한다.
                    rows = [
                        {**row, "event_date": date.fromisoformat(row["event_date"])}
                        if isinstance(row.get("event_date"), str) else row
                        for row in rows
                    ]
                pq.write_table(pa.Table.from_pylist(rows, schema=schema), stream)
            with pq.ParquetFile(path) as parquet:
                if parquet.metadata.num_rows != len(rows):
                    raise ValueError(f"{dataset} 후보 Parquet 행 수 불일치")
    except BaseException as error:
        # 현재 호출이 만든 파일만 지운다. 이미 있던 후보 파일은 그대로 보존한다.
        for path in paths.values():
            try:
                path.unlink()
            except OSError as cleanup_error:
                error.add_note(f"후보 파일 정리 실패: {cleanup_error}")
        raise
    return paths

"""합성 상품 전체 스냅샷을 SCD2 실습 입력으로 읽는다."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TypedDict


class _Product(TypedDict):
    product_id: str
    price: Decimal | None
    brand: str | None
    category_id: str | None
    updated_at: datetime


class _Snapshot(TypedDict):
    snapshot_ts: datetime
    rows: list[_Product]


class _Change(_Product):
    is_deleted: bool
    snapshot_ts: datetime


class _Batch(TypedDict):
    snapshot_ts: datetime
    current_rows: list[_Change]
    new_changes: list[_Change]


class _Prepared(TypedDict):
    batches: list[_Batch]
    changes: list[_Change]


def _utc(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)
    if timestamp.utcoffset() != timedelta(0):
        raise ValueError(f"UTC 시각이 필요합니다: {value!r}")
    return timestamp.astimezone(UTC)


def _price(value: str | None) -> Decimal | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("가격은 소수 문자열 또는 null이어야 합니다")
    price = Decimal(value)
    if not price.is_finite():
        raise ValueError("가격은 유한한 소수여야 합니다")
    return price


def load_scd2_snapshots(path: str | Path) -> list[_Snapshot]:
    """fixture의 가격과 시각을 변환하고 상품 ID와 속성 원문을 보존한다."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return [
        {
            "snapshot_ts": _utc(snapshot["snapshot_ts"]),
            "rows": [
                {
                    "product_id": row["product_id"],
                    "price": _price(row["price"]),
                    "brand": row["brand"],
                    "category_id": row["category_id"],
                    "updated_at": _utc(row["updated_at"]),
                }
                for row in snapshot["rows"]
            ],
        }
        for snapshot in data
    ]


def _state(row: _Change) -> tuple[Decimal | None, str | None, str | None, bool]:
    """관측 메타데이터를 제외한 업무 상태를 돌려준다."""
    return row["price"], row["brand"], row["category_id"], row["is_deleted"]


def prepare_scd2_changes(snapshots: list[_Snapshot]) -> _Prepared:
    """관측 순서로 배치를 만들고 같은 상품·업무 시각의 변경을 하나로 모은다."""
    prepared: _Prepared = {"batches": [], "changes": []}
    seen: dict[tuple[str, datetime], _Change] = {}
    previous: dict[str, _Change] = {}

    for snapshot in sorted(snapshots, key=lambda batch: batch["snapshot_ts"]):
        snapshot_ts = snapshot["snapshot_ts"]
        current: dict[str, _Change] = {}
        new_changes: list[_Change] = []
        for product in snapshot["rows"]:
            row: _Change = {**product, "is_deleted": False, "snapshot_ts": snapshot_ts}
            product_id = row["product_id"]
            if product_id in current:
                prior = current[product_id]
                if prior["updated_at"] != row["updated_at"]:
                    raise ValueError(f"전체 스냅샷에서 상품의 변경 시각이 여러 개입니다: {product_id!r}")
                if _state(prior) != _state(row):
                    raise ValueError(f"동일 상품·변경 시각의 상태 충돌: {product_id!r}, {row['updated_at']}")
            current[product_id] = row

        for product_id, prior in previous.items():
            if product_id not in current:
                # 계속 누락되면 삭제를 처음 관측한 시각과 업무값을 유지한다.
                current[product_id] = prior if prior["is_deleted"] else {
                    **prior, "is_deleted": True, "updated_at": snapshot_ts, "snapshot_ts": snapshot_ts,
                }

        # 직전 관측 상태와 비교하되, 활성 상품의 늦은 과거 변경은 이력에 남긴다.
        for product_id, row in current.items():
            prior = previous.get(product_id)
            changed_at = row["updated_at"]
            state = _state(row)
            if prior is not None:
                prior_at = prior["updated_at"]
                if prior["is_deleted"] and not row["is_deleted"] and changed_at <= prior_at:
                    raise ValueError(f"재등장 시각은 삭제 시각보다 뒤여야 합니다: {product_id!r}")
                if changed_at != prior_at and state == _state(prior):
                    raise ValueError(f"상태가 같은데 변경 시각만 다릅니다: {product_id!r}")

            key = (product_id, changed_at)
            if key in seen:
                if _state(seen[key]) != state:
                    raise ValueError(f"동일 상품·변경 시각의 상태 충돌: {key!r}")
            else:
                seen[key] = row
                new_changes.append(row)

        prepared["batches"].append({
            "snapshot_ts": snapshot_ts,
            "current_rows": list(current.values()),
            "new_changes": new_changes,
        })
        prepared["changes"].extend(new_changes)
        previous = current

    return prepared

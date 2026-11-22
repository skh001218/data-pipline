"""상품 스냅샷에서 공통 변경 입력과 시점별 이력을 오프라인으로 검증한다."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from jinja2 import Environment, StrictUndefined

from ingest.scd2_fixture import load_scd2_snapshots, prepare_scd2_changes

_FIXTURES = Path(__file__).parent / "fixtures" / "stage2_scd2"
_MODEL = (
    Path(__file__).resolve().parents[1] / "dbt" / "stage2_scd2" / "models" / "dim_product_scd2_b.sql"
)


def test_load_snapshot_types_and_source_values():
    """시각과 가격을 형 변환하고 원문 문자열과 결측값을 보존한다."""
    snapshots = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")

    assert snapshots[0] == {
        "snapshot_ts": datetime(2025, 1, 2, tzinfo=UTC),
        "rows": [
            {
                "product_id": " p1 ",
                "price": Decimal("10.123456789012345678"),
                "brand": " 초록 ",
                "category_id": None,
                "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
            },
            {
                "product_id": "p2",
                "price": None,
                "brand": None,
                "category_id": " 분류 ",
                "updated_at": datetime(2025, 1, 1, 12, tzinfo=UTC),
            },
        ],
    }


def test_prepare_orders_batches_and_dedupes_repeat_observations():
    """관측 순서로 배치를 내고 같은 상태와 변경 시각의 반복을 이력에서 합친다."""
    first, second = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")[:2]
    repeated = {**first, "rows": [*first["rows"], first["rows"][0]]}
    prepared = prepare_scd2_changes([second, repeated])
    initial, changed = prepared["batches"]

    assert initial["snapshot_ts"] == first["snapshot_ts"]
    assert changed["snapshot_ts"] == second["snapshot_ts"]
    assert initial["current_rows"] == initial["new_changes"]
    assert changed["new_changes"] == [changed["current_rows"][0]]
    assert changed["current_rows"] == [
        {**second["rows"][0], "is_deleted": False, "snapshot_ts": second["snapshot_ts"]},
        {**second["rows"][1], "is_deleted": False, "snapshot_ts": second["snapshot_ts"]},
    ]
    assert prepared["changes"] == initial["new_changes"] + changed["new_changes"]


def test_prepare_carries_first_tombstone_until_same_attributes_reappear():
    """업무값이 같은 삭제와 재등장은 별도 버전이며 계속 삭제 중이면 원 tombstone을 유지한다."""
    prepared = prepare_scd2_changes(load_scd2_snapshots(_FIXTURES / "normal_snapshots.json"))
    _, _, before, deleted, still_deleted, restored = prepared["batches"]

    tombstones = [
        {**row, "is_deleted": True,
         "updated_at": deleted["snapshot_ts"], "snapshot_ts": deleted["snapshot_ts"]}
        for row in before["current_rows"]
    ]
    assert deleted["current_rows"] == deleted["new_changes"] == tombstones
    assert still_deleted["current_rows"] == tombstones
    assert still_deleted["new_changes"] == []

    p1_restored = {
        **tombstones[0],
        "is_deleted": False,
        "updated_at": datetime(2025, 1, 7, tzinfo=UTC),
        "snapshot_ts": restored["snapshot_ts"],
    }
    assert restored["current_rows"] == [p1_restored, tombstones[1]]
    assert restored["new_changes"] == [p1_restored]
    assert len(prepared["changes"]) == 7


@pytest.mark.parametrize("within_snapshot", [False, True])
def test_prepare_rejects_different_states_at_same_business_time(within_snapshot):
    """같은 상품과 변경 시각에 속성이 충돌하면 관측 위치와 관계없이 거부한다."""
    first, second = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")[:2]
    row = first["rows"][0]
    conflicting = {**row, "brand": "충돌"}
    if within_snapshot:
        snapshots = [{**first, "rows": [row, conflicting]}]
    else:
        snapshots = [first, {**second, "rows": [conflicting]}]

    with pytest.raises(ValueError, match="상태 충돌"):
        prepare_scd2_changes(snapshots)


def test_prepare_rejects_timestamp_only_change():
    """업무 상태가 같은데 변경 시각만 달라진 관측을 거부한다."""
    first, second = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")[:2]
    unchanged = {**first["rows"][0], "updated_at": second["rows"][0]["updated_at"]}

    with pytest.raises(ValueError, match="변경 시각만"):
        prepare_scd2_changes([first, {**second, "rows": [unchanged]}])


@pytest.mark.parametrize("day", [4, 5])
def test_prepare_rejects_reappearance_through_tombstone_time(day):
    """재등장 변경 시각은 삭제 관측 시각보다 엄격히 뒤여야 한다."""
    *before, restored = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")
    too_early = {**restored["rows"][0], "updated_at": datetime(2025, 1, day, tzinfo=UTC)}

    with pytest.raises(ValueError, match="재등장 .*삭제"):
        prepare_scd2_changes([*before, {**restored, "rows": [too_early]}])


def _time(day, hour=0):
    return datetime(2025, 1, day, hour, tzinfo=UTC)


def _build_method_b(db, changes):
    """dbt의 설정과 source만 치환해 실제 모델 SQL을 메모리에서 실행한다."""
    sql = _MODEL.read_text(encoding="utf-8")
    db.execute("set TimeZone = 'UTC'")
    db.execute("""
        create table products (
            product_id varchar, price decimal(38, 18), brand varchar, category_id varchar,
            is_deleted boolean, updated_at timestamptz, snapshot_ts timestamptz
        )
    """)
    columns = ("product_id", "price", "brand", "category_id", "is_deleted", "updated_at", "snapshot_ts")
    db.executemany(
        "insert into products values (?, ?, ?, ?, ?, ?, ?)",
        [tuple(row[column] for column in columns) for row in changes],
    )
    query = Environment(undefined=StrictUndefined).from_string(sql).render(
        config=lambda materialized: {"table": ""}[materialized],
        source=lambda name, table: {("stage2_scd2", "products"): "products"}[name, table],
    )
    db.execute(f"create table history as {query}")


@pytest.mark.parametrize("include_late", [False, True], ids=["normal", "late"])
def test_method_b_rebuilds_business_time_intervals(include_late):
    """늦은 과거 변경으로 경계가 앞당겨지고 연속 동일 상태는 한 구간으로 합쳐진다."""
    snapshots = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")
    if include_late:
        snapshots += load_scd2_snapshots(_FIXTURES / "late_snapshot.json")
    prepared = prepare_scd2_changes(snapshots)

    if include_late:
        batch = prepared["batches"][-1]
        (late,) = batch["new_changes"]
        assert late == batch["current_rows"][0]
        assert late["updated_at"] == _time(2, 12)
        assert late["snapshot_ts"] == _time(9)
        assert len(prepared["changes"]) == 8

    with duckdb.connect(":memory:", config={"temp_directory": ""}) as db:
        _build_method_b(db, prepared["changes"])
        rows = db.execute("""
            select product_id, price, brand, category_id, is_deleted, valid_from, valid_to
            from history order by product_id, valid_from
        """).fetchall()

    onset = _time(2, 12) if include_late else _time(3)
    assert rows == [
        (" p1 ", Decimal("10.123456789012345678"), " 초록 ", None, False, _time(1), onset),
        (" p1 ", Decimal("12.50"), "파랑", "분류2", False, onset, _time(4, 12)),
        (" p1 ", Decimal("14.75"), "노랑", None, False, _time(4, 12), _time(5)),
        (" p1 ", Decimal("14.75"), "노랑", None, True, _time(5), _time(7)),
        (" p1 ", Decimal("14.75"), "노랑", None, False, _time(7), None),
        ("p2", None, None, " 분류 ", False, _time(1, 12), _time(5)),
        ("p2", None, None, " 분류 ", True, _time(5), None),
    ]


@pytest.mark.parametrize("include_late", [False, True], ids=["normal", "late"])
def test_method_b_matches_each_event_to_one_version(include_late):
    """시작 경계와 삭제 구간을 포함해 이벤트마다 상품 버전 하나를 찾는다."""
    events = json.loads((_FIXTURES / "events.json").read_text(encoding="utf-8"))
    snapshots = load_scd2_snapshots(_FIXTURES / "normal_snapshots.json")
    if include_late:
        snapshots += load_scd2_snapshots(_FIXTURES / "late_snapshot.json")

    with duckdb.connect(":memory:", config={"temp_directory": ""}) as db:
        _build_method_b(db, prepare_scd2_changes(snapshots)["changes"])
        db.execute("create table events(event_id varchar, product_id varchar, event_ts timestamptz)")
        db.executemany(
            "insert into events values (?, ?, ?)",
            [(row["event_id"], row["product_id"], datetime.fromisoformat(row["event_ts"])) for row in events],
        )
        rows = db.execute("""
            select e.event_id, h.valid_from, h.price,
                case when h.is_deleted then 'deleted' else 'active' end as product_state
            from events e
            join history h on h.product_id = e.product_id
                and e.event_ts >= h.valid_from
                and (e.event_ts < h.valid_to or h.valid_to is null)
            order by e.event_id
        """).fetchall()

    assert rows == [
        ("e1", _time(2, 12) if include_late else _time(1),
         Decimal("12.50") if include_late else Decimal("10.123456789012345678"), "active"),
        ("e2", _time(2, 12) if include_late else _time(3), Decimal("12.50"), "active"),
        ("e3", _time(5), Decimal("14.75"), "deleted"),
        ("e4", _time(7), Decimal("14.75"), "active"),
        ("e5", _time(1, 12), None, "active"),
        ("e6", _time(5), None, "deleted"),
    ]

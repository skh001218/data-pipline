import base64
import json
from collections import Counter

import pytest

from fixtures.realtime_r5 import build_manifest
from fixtures.realtime_r5.checker import check, evaluate

JAN_2 = 1_767_312_000_000


def _id(number):
    return f"{number:064x}" if number is not None else None


def _top(*products):
    return {"products": [
        {"product_id": product, "purchase_count": count} for product, count in products
    ]}


def _row(metric, start, end, dimension, result):
    return {
        "metric": metric,
        "window_start": JAN_2 + start,
        "window_end": JAN_2 + end,
        "dimension": dimension,
        "result": result,
    }


@pytest.fixture
def hand_answer():
    manifest = build_manifest()
    # Kafka offset order, including attempts with an ID that already exists.
    verdicts = [
        ("accepted", 1), ("accepted", 2), ("accepted", 3), ("accepted", 4),
        ("accepted", 5), ("accepted", 6), ("accepted", 7), ("accepted", 8),
        ("accepted", 9), ("accepted", 10), ("accepted", 11), ("accepted", 12),
        ("accepted", 13), ("malformed", None), ("malformed", None), ("future", 1),
        ("duplicate", 1), ("accepted", 14), ("accepted", 15), ("accepted", 16),
        ("late", 17), ("late", 18), ("duplicate", 17), ("accepted", 19),
        ("late", 20), ("accepted", 21), ("future", 22),
    ]

    # ID 20 is already present in both provisional 5m marts on Jan 2.
    unchanged = [
        _row("events_1m", 0, 60_000, "cart", {"count": 1}),
        _row("events_1m", 120_000, 180_000, "view", {"count": 2}),
        _row("events_1m", 300_000, 360_000, "view", {"count": 1}),
        _row("events_1m", 600_000, 660_000, "view", {"count": 1}),
        _row("active_users_5m", 0, 300_000, "", {"count": 2}),
        _row("active_users_5m", 300_000, 600_000, "", {"count": 1}),
        _row("active_users_5m", 600_000, 900_000, "", {"count": 1}),
        _row("top_products_5m", 0, 300_000, "", _top((7, 1))),
    ]
    changed = [
        (
            _row("events_1m", -60_000, 0, "purchase", {"count": 15}),
            {"count": 13}, [17, 18],
        ),
        (_row("events_1m", 0, 60_000, "purchase", {"count": 1}), None, [20]),
        (
            _row("revenue_1m", -60_000, 0, "electronics",
                 {"purchase_count": 14, "revenue": "101.90"}),
            {"purchase_count": 13, "revenue": "101.50"}, [17],
        ),
        (
            _row("revenue_1m", -60_000, 0, "",
                 {"purchase_count": 1, "revenue": "0.50"}),
            None, [18],
        ),
        (
            _row("revenue_1m", 0, 60_000, "home",
                 {"purchase_count": 1, "revenue": "0.70"}),
            None, [20],
        ),
        (
            _row("active_users_5m", -300_000, 0, "", {"count": 2}),
            {"count": 1}, [17, 18],
        ),
        (
            _row("top_products_5m", -300_000, 0, "", _top(
                (11, 3), (2, 2), (3, 2), (1, 1), (4, 1), (5, 1),
                (6, 1), (7, 1), (8, 1), (9, 1),
            )),
            _top((2, 2), (3, 2), (1, 1), (4, 1), (5, 1), (6, 1),
                 (7, 1), (8, 1), (9, 1), (10, 1)),
            [17, 18],
        ),
    ]
    return {
        "decisions": [
            {
                "offset": offset,
                "classification": label,
                "event_id": _id(number),
                **({"late_1m": False, "late_5m": False} if label == "accepted" else {}),
                **({"late_1m": True, "late_5m": number in (17, 18)} if label == "late" else {}),
            }
            for offset, (label, number) in enumerate(verdicts)
        ],
        "dlq": [
            {
                "topic": "shop.events.raw",
                "partition": 0,
                "offset": offset,
                "received_at": JAN_2 + receipt,
                "raw_b64": base64.b64encode(manifest[offset]["raw"].encode("utf-8")).decode("ascii"),
                "classification": label,
                "reason": reason,
            }
            for offset, receipt, label, reason in [
                (13, 6, "malformed", "user_session must be a nonempty string"),
                (14, 8, "malformed", "invalid UTF-8 JSON event"),
                (15, 9, "future", "event_ts exceeds Kafka append time by more than five minutes"),
                (26, 300_004, "future", "event_ts exceeds Kafka append time by more than five minutes"),
            ]
        ],
        "bronze_ids": [_id(number) for number in range(1, 22)],
        # IDs 12, 15, 17 and 18 arrived on Jan 2 and belong to Jan 1.
        "silver_ids_by_date": {
            "2026-01-01": [_id(number) for number in [*range(1, 13), 15, 17, 18]],
            "2026-01-02": [_id(number) for number in [13, 14, 16, 19, 20, 21]],
        },
        "provisional": [
            *[{**row, "status": "provisional"} for row in unchanged],
            *[{**row, "status": "provisional", "result": before}
              for row, before, _ in changed if before is not None],
        ],
        "final": [{**row, "status": "final"} for row in unchanged + [row for row, _, _ in changed]],
        "differences": [
            {
                **{key: row[key] for key in ("metric", "window_start", "window_end", "dimension")},
                "provisional": before,
                "final": row["result"],
                "late_ids": [_id(number) for number in ids],
            }
            for row, before, ids in changed
        ],
    }


def test_manifest_is_deterministic_with_explicit_kafka_envelopes():
    manifest = build_manifest()
    assert json.dumps(manifest) == json.dumps(build_manifest())
    assert [(r["topic"], r["partition"], r["offset"]) for r in manifest] == [
        ("shop.events.raw", 0, offset) for offset in range(27)
    ]
    assert [r["received_at"] - JAN_2 for r in manifest] == [
        -4_999, -4_998, -4_997, -4_996, -4_995, -4_994, -4_993, -4_992, -4_991,
        -4_990, -4_989, 0, 5, 6, 8, 9, 10, 150_000, 150_001, 150_002, 150_003,
        150_004, 150_005, 300_001, 300_002, 300_003, 300_004,
    ]
    assert manifest[16]["raw"] == manifest[0]["raw"]
    assert manifest[22]["raw"] == manifest[20]["raw"]
    assert manifest[14]["raw"] == '{"event_id":'
    events = {r["offset"]: json.loads(r["raw"]) for r in manifest if r["offset"] != 14}
    assert [events[i]["event_ts"] - JAN_2 for i in (11, 12, 17, 19, 23, 24)] == [
        -1, 0, 149_999, 150_000, 300_000, 59_999,
    ]
    assert [events[i]["event_ts"] - manifest[i]["received_at"] for i in (15, 25)] == [
        300_001, 300_000,
    ]
    assert all(row["user_id"].startswith("synthetic-") for row in events.values())
    assert all(row["original_event_ts"] < JAN_2 - 86_400_000 for row in events.values())


def test_independent_expectations_match_hand_answers(hand_answer):
    check(build_manifest(), hand_answer)


def test_lake_ids_are_exactly_one_copy_and_reconcile_by_event_date():
    report = evaluate(build_manifest())
    bronze = Counter(report["bronze_ids"])
    silver = Counter(identifier for ids in report["silver_ids_by_date"].values() for identifier in ids)
    assert bronze == silver == Counter({_id(number): 1 for number in range(1, 22)})
    assert Counter(row["classification"] for row in report["decisions"]) == {
        "accepted": 18, "late": 3, "duplicate": 2, "malformed": 2, "future": 2,
    }
    assert {identifier for diff in report["differences"] for identifier in diff["late_ids"]} == {
        _id(17), _id(18), _id(20),
    }


def test_moving_the_shared_cleanup_boundary_changes_both_provisional_widths():
    manifest = build_manifest()
    baseline = evaluate(manifest)
    peak = json.loads(manifest[19]["raw"])
    peak["event_ts"] -= 1
    manifest[19]["raw"] = json.dumps(peak)
    changed = evaluate(manifest)

    for offset, number in ((20, 17), (21, 18)):
        assert changed["decisions"][offset] == {
            "offset": offset, "classification": "accepted", "event_id": _id(number),
            "late_1m": False, "late_5m": False,
        }
    assert changed["decisions"][22]["classification"] == "duplicate"
    for section in ("bronze_ids", "silver_ids_by_date", "final", "dlq"):
        assert changed[section] == baseline[section]
    assert changed["provisional"] != baseline["provisional"]
    assert [diff for diff in changed["differences"] if diff["window_start"] < JAN_2] == []
    assert len(changed["differences"]) == 2


@pytest.mark.parametrize(("peak_time", "late_5m"), [(449_999, False), (450_000, True)])
def test_mixed_purchase_uses_five_minute_cleanup_for_both_five_minute_marts(peak_time, late_5m):
    manifest = build_manifest()
    peak = json.loads(manifest[23]["raw"])
    peak["event_ts"] = JAN_2 + peak_time
    manifest[23]["raw"] = json.dumps(peak)
    report = evaluate(manifest)

    assert report["decisions"][24] == {
        "offset": 24, "classification": "late", "event_id": _id(20),
        "late_1m": True, "late_5m": late_5m,
    }
    metrics = {diff["metric"] for diff in report["differences"] if _id(20) in diff["late_ids"]}
    expected = {"events_1m", "revenue_1m"}
    if late_5m:
        expected |= {"active_users_5m", "top_products_5m"}
    assert metrics == expected


@pytest.mark.parametrize("section", [
    "decisions", "dlq", "bronze_ids", "silver_ids_by_date", "provisional", "final", "differences",
])
def test_checker_rejects_wrong_observations(hand_answer, section):
    if section == "silver_ids_by_date":
        hand_answer[section]["2026-01-02"].append(hand_answer[section]["2026-01-01"].pop())
    elif section == "bronze_ids":
        hand_answer[section].append(hand_answer[section][0])
    elif section == "differences":
        hand_answer[section][0]["late_ids"][0] = _id(1)
    elif section == "dlq":
        hand_answer[section][0]["raw_b64"] = hand_answer[section][1]["raw_b64"]
    else:
        hand_answer[section].pop()
    with pytest.raises(AssertionError, match=f"^{section}$"):
        check(build_manifest(), hand_answer)


@pytest.mark.parametrize(("offset", "key", "value"), [
    (0, "late_1m", 0), (24, "late_1m", 1), (24, "late_5m", True),
    (13, "late_1m", False), (15, "late_5m", False), (16, "late_1m", False),
])
def test_checker_rejects_invalid_window_audit_flags(hand_answer, offset, key, value):
    hand_answer["decisions"][offset][key] = value
    with pytest.raises(AssertionError, match="^decisions$"):
        check(build_manifest(), hand_answer)


@pytest.mark.parametrize("extra", ['"event_id":"duplicate"', '"numeric":NaN'])
def test_invalid_json_does_not_reserve_an_id_or_get_window_flags(extra):
    manifest = build_manifest()[:2]
    valid = manifest[0]["raw"]
    manifest[0]["raw"] = valid[:-1] + "," + extra + "}"
    manifest[1]["raw"] = valid
    assert evaluate(manifest)["decisions"] == [
        {"offset": 0, "classification": "malformed", "event_id": None},
        {"offset": 1, "classification": "accepted", "event_id": _id(1),
         "late_1m": False, "late_5m": False},
    ]


def test_checker_rejects_manifest_with_kafka_order_reversed():
    with pytest.raises(ValueError, match="monotonic append times"):
        evaluate(build_manifest()[::-1])

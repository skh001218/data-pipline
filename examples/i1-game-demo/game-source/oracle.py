"""Compare the PostgreSQL readback of the initial seed against an independent oracle."""
import json
import sys
from datetime import datetime, timedelta, timezone
from itertools import cycle

# Recorded P1 readback, independently checked against the Python rollup.
DAILY_READBACK = [
    ["2026-01-01", 24, 12, 5400],
    ["2026-01-02", 24, 12, 6192],
    ["2026-01-03", 24, 12, 6084],
]


def expected():
    players = [
        [player_id, f"synthetic-player-{player_id:03d}", region]
        for player_id, region in zip(range(1, 13), cycle(("KR", "JP", "US")))
    ]

    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    score = 100
    matches = []
    daily = []
    player_cycle = cycle(range(1, 13))
    mode_cycle = cycle(("solo", "solo", "team"))
    for _ in DAILY_READBACK:
        day = timestamp.date().isoformat()
        day_matches = []
        for _ in range(24):
            score = 100 + (score - 100 + 17) % 300
            day_matches.append([
                len(matches) + len(day_matches) + 1,
                timestamp.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                next(player_cycle),
                next(mode_cycle),
                score,
            ])
            timestamp += timedelta(hours=1)
        matches.extend(day_matches)
        daily.append([day, len(day_matches), len({row[2] for row in day_matches}),
                      sum(row[4] for row in day_matches)])

    if daily != DAILY_READBACK:
        raise ValueError("Oracle day totals disagree with the recorded P1 readback")
    return {"players": players, "matches": matches, "daily_game_activity": daily}


def verify(observed):
    reference = expected()
    if not isinstance(observed, dict) or observed.keys() != reference.keys():
        raise ValueError("Readback must contain exactly players, matches and daily_game_activity")
    for table, rows in reference.items():
        actual = observed[table]
        if not isinstance(actual, list) or len(actual) != len(rows):
            count = len(actual) if isinstance(actual, list) else "invalid"
            raise ValueError(f"{table}: expected {len(rows)} rows, received {count}")
        for index, (actual_row, expected_row) in enumerate(zip(actual, rows), 1):
            if json.dumps(actual_row) != json.dumps(expected_row):
                raise ValueError(f"{table}: first mismatch at ordered row {index} (key {expected_row[0]})")
    return {table: len(rows) for table, rows in reference.items()}


if __name__ == "__main__":
    try:
        print(json.dumps(verify(json.load(sys.stdin))))
    except ValueError as exc:
        sys.exit(str(exc))

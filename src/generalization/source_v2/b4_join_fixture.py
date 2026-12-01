"""Bounded v2 declaration entry points for local B4 fixtures."""

from contextlib import closing
import re
import sqlite3

from .validator import validate


def _validate(config):
    errors = validate(config)
    if errors:
        raise ValueError("v2_configuration_invalid", errors)
    if config["connection"]["kind"] != "postgres":
        raise ValueError("v2_configuration_invalid",
                         [{"path": "connection.kind", "reason": "fixture_requires_postgres"}])


def run_event_time_fixture(config, mart_name, events, versions):
    """Select the preserved event-time SQL runner for its supported declared edge."""
    _validate(config)
    marts = [mart for mart in config.get("marts", ()) if mart["name"] == mart_name]
    if len(marts) != 1 or marts[0].get("as_of") != "event_time":
        raise ValueError("event_time_mart_required")
    if (config["source_id"] != "b4_event_time_fixture" or marts[0]["op"] != "aggregate"
            or marts[0].get("by") != ["products.product_state"]
            or [tuple(part.strip() for part in edge.split("->"))
                for edge in config.get("relationships", ())] != [("events.product_id", "products.product_id")]
            or config["tables"]["events"].get("role") != "event_stream"
            or config["tables"]["events"]["key"] != "event_id"
            or config["tables"]["events"]["time"] != "event_ts"
            or config["tables"]["products"].get("role") != "dimension"
            or config["tables"]["products"].get("history") != "scd2"
            or config["tables"]["products"]["key"] != "product_id"):
        raise ValueError("unsupported_event_time_relationship")

    from .event_time_join_local import run_synthetic_event_time_join

    return run_synthetic_event_time_join(events, versions, key_verified=True)


_VISITS = ("synthetic_visits", "visits", "member_code", "visit_id")
_MEMBERSHIPS = ("synthetic_memberships", "memberships", "external_code", "membership_id")


def _fixture_rows(source, endpoint, tables, approved):
    source_id, table, column, row_id = approved
    if (not isinstance(source, dict) or source.get("source_id") != source_id
            or source.get("data_origin") != "simulated_change"
            or source.get("key_namespace") != "b4_fixture_member_code_v1"):
        raise ValueError("fixture_shared_key_contract_required")
    if (endpoint != f"{table}.{column}" or tables.get(table, {}).get("key") != row_id
            or (source.get("table"), source.get("key_field")) != (table, column)):
        raise ValueError("identity_endpoint_not_bound")
    rows = source.get("rows")
    if not isinstance(rows, list) or len(rows) > 256:
        raise ValueError("invalid_identity_fixture_shape")
    values = []
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or row.keys() != {row_id, column}:
            raise ValueError("invalid_identity_fixture_shape")
        identifier, key = row[row_id], row[column]
        if not isinstance(identifier, str) or not identifier or identifier in seen:
            raise ValueError("invalid_fixture_row_id")
        if key is not None and (not isinstance(key, str) or
                                not re.fullmatch(r"[ \t\r\n]*[A-Za-z0-9-]+[ \t\r\n]*", key)):
            raise ValueError("invalid_fixture_member_code")
        seen.add(identifier)
        values.append((identifier, key))
    return values


def run_identity_fixture(config, left, right):
    """Join the declared synthetic visit and membership fixtures on member code."""
    _validate(config)
    links = config.get("identity_links", ())
    if len(links) != 1:
        raise ValueError("one_fixture_identity_link_required")
    ((endpoints, policy),) = links[0].items()
    left_endpoint, right_endpoint = (ref.strip() for ref in endpoints.removesuffix("(normalize").split("~"))
    if policy != "ascii_trim_upper)":
        raise ValueError("unsupported_fixture_normalization")
    if config["source_id"] != "b4_identity_fixture":
        raise ValueError("fixture_shared_key_contract_required")

    left_rows = _fixture_rows(left, left_endpoint, config["tables"], _VISITS)
    right_rows = _fixture_rows(right, right_endpoint, config["tables"], _MEMBERSHIPS)

    # Validate target uniqueness after normalizing. NULL keys represent missing identities.
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE lhs (ordinal INTEGER PRIMARY KEY, row_id TEXT NOT NULL, member_code TEXT);
            CREATE TABLE rhs (row_id TEXT NOT NULL, member_code TEXT);
            CREATE UNIQUE INDEX rhs_member_code ON rhs(upper(trim(member_code, char(32, 9, 13, 10))));
        """)
        db.executemany("INSERT INTO lhs VALUES (?, ?, ?)",
                       ((index, *row) for index, row in enumerate(left_rows)))
        try:
            db.executemany("INSERT INTO rhs VALUES (?, ?)", right_rows)
        except sqlite3.IntegrityError as exc:
            raise ValueError("multiple_normalized_identity_targets") from exc
        rows = db.execute("""
            SELECT lhs.row_id, rhs.row_id
            FROM lhs LEFT JOIN rhs
              ON upper(trim(lhs.member_code, char(32, 9, 13, 10))) =
                 upper(trim(rhs.member_code, char(32, 9, 13, 10)))
            ORDER BY lhs.ordinal
        """).fetchall()

    matched = sum(target is not None for _, target in rows)
    total = len(left_rows)
    return {
        "rows": rows,
        "execution": {
            "left_source": left["source_id"], "right_source": right["source_id"],
            "endpoints": [left_endpoint, right_endpoint], "normalization": "ascii_trim_upper",
            "key_namespace": left["key_namespace"], "data_origin": "simulated_change",
            "denominator": "all_left_rows", "left_rows": total, "matched_rows": matched,
            "unmatched_rows": total - matched, "link_rate": matched / total if total else None,
        },
    }

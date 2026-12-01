"""Exercise only the two new declaration connections in local memory."""

from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path
import sys

from generalization.cli import _load
from generalization.source_v2.b4_join_fixture import run_event_time_fixture, run_identity_fixture


FIXTURES = Path(__file__).with_name("fixtures") / "b4_ac_b09_followup"


def expect_error(call, reason):
    try:
        call()
    except ValueError as exc:
        assert exc.args[0] == reason, exc
        return reason
    raise AssertionError(f"expected {reason}")


def check_event_time(connection_log):
    config = _load((FIXTURES / "event_time.yaml").read_text())
    mart_name = "fixture_product_by_state"
    # This interior event verifies declaration dispatch. Existing interval test cases are preserved.
    events = (("fixture-event", "fixture-product", 17),)
    versions = (("fixture-product", 11, 23),)
    result = run_event_time_fixture(config, mart_name, events, versions)
    expected = [{
        "event_id": "fixture-event", "product_id": "fixture-product", "event_ts": 17,
        "valid_from": 11, "valid_to": 23, "product_state": "active",
    }]
    observed = [asdict(row) for row in result.rows]
    assert result.plan.status == "safe" and observed == expected
    prior_connections = len(connection_log)
    current = deepcopy(config)
    current["marts"][0]["as_of"] = "current"
    without_edge = dict(config, relationships=[])
    bad_schema = deepcopy(config)
    bad_schema["marts"][0]["as_of"] = "event-time"
    wrong_edge = dict(config, relationships=["events.other_key -> products.product_id"])
    errors = {
        "current": expect_error(lambda: run_event_time_fixture(current, mart_name, events, versions),
                                "event_time_mart_required"),
        "absent_edge": expect_error(lambda: run_event_time_fixture(without_edge, mart_name, events, versions),
                                    "unsupported_event_time_relationship"),
        "wrong_edge": expect_error(lambda: run_event_time_fixture(wrong_edge, mart_name, events, versions),
                                   "unsupported_event_time_relationship"),
        "invalid_v2_value": expect_error(lambda: run_event_time_fixture(bad_schema, mart_name, events, versions),
                                          "v2_configuration_invalid"),
    }
    assert len(connection_log) == prior_connections
    return {"declared_as_of": config["marts"][0]["as_of"], "relationship": config["relationships"][0],
            "plan_status": result.plan.status, "sql_rows": observed, "expected_rows": expected,
            "rejected_before_sql": errors}


def identity_oracle(visits, memberships):
    """Use explicit fixture fields and a Python nested scan independent of the SQL runner."""
    def normalize(text):
        return text.strip().lower() if text is not None else None

    pairs = []
    for visit in visits["rows"]:
        code = normalize(visit["member_code"])
        ids = [
            member["membership_id"] for member in memberships["rows"]
            if code is not None and code == normalize(member["external_code"])
        ]
        assert len(ids) <= 1
        pairs.append((visit["visit_id"], ids[0] if ids else None))
    counts = [pair for pair in pairs if pair[1] is not None]
    return pairs, len(counts), len(pairs), len(counts) / len(pairs) if pairs else None


def check_identity(connection_log):
    config = _load((FIXTURES / "identity.yaml").read_text())
    visits = json.loads((FIXTURES / "visits.json").read_text())
    memberships = json.loads((FIXTURES / "memberships.json").read_text())
    run = run_identity_fixture(config, visits, memberships)
    expected, matched, total, rate = identity_oracle(visits, memberships)
    assert expected == [("v5", "m10"), ("v1", None), ("v4", None), ("v2", "m10"), ("v3", "m20")]
    assert (matched, total, rate) == (3, 5, 0.6)
    assert run["rows"] == expected
    assert run["execution"] == {
        "left_source": "synthetic_visits", "right_source": "synthetic_memberships",
        "endpoints": ["visits.member_code", "memberships.external_code"],
        "normalization": "ascii_trim_upper", "key_namespace": "b4_fixture_member_code_v1",
        "data_origin": "simulated_change", "denominator": "all_left_rows",
        "left_rows": total, "matched_rows": matched, "unmatched_rows": total - matched, "link_rate": rate,
    }

    prior_connections = len(connection_log)
    endpoint, = config["identity_links"][0]
    unsupported = dict(config, identity_links=[{endpoint: "sha256_salted)"}])
    unbound = dict(config, identity_links=[{endpoint.replace("external_code", "other_code"): "ascii_trim_upper)"}])
    errors = {
        "unsupported_normalizer": expect_error(lambda: run_identity_fixture(unsupported, visits, memberships),
                                               "unsupported_fixture_normalization"),
        "unbound_endpoint": expect_error(lambda: run_identity_fixture(unbound, visits, memberships),
                                         "identity_endpoint_not_bound"),
        "same_source": expect_error(
            lambda: run_identity_fixture(config, visits, dict(memberships, source_id=visits["source_id"])),
            "fixture_shared_key_contract_required"),
    }
    assert len(connection_log) == prior_connections
    collision = dict(memberships, rows=[
        *memberships["rows"], {"membership_id": "collision", "external_code": "MB-10\t"},
    ])
    errors["target_collision"] = expect_error(lambda: run_identity_fixture(config, visits, collision),
                                              "multiple_normalized_identity_targets")
    empty = dict(visits, rows=[])
    zero = run_identity_fixture(config, empty, memberships)
    assert identity_oracle(empty, memberships) == ([], 0, 0, None)
    assert zero["rows"] == [] and zero["execution"]["link_rate"] is None
    return {"result": run, "python_oracle": {"rows": expected, "matches": matched, "total": total, "rate": rate},
            "negative_cases": errors, "empty_left": zero}


def main(path):
    connection_log = []

    def audit(event, args):
        if event == "sqlite3.connect":
            assert args[0] == ":memory:", args
            connection_log.append(args[0])
        elif event in ("socket.connect", "subprocess.Popen"):
            raise AssertionError(f"unexpected external action: {event}")

    sys.addaudithook(audit)
    result = {"as_of": check_event_time(connection_log), "identity_links": check_identity(connection_log),
              "sqlite_connections": connection_log, "preserved_p4_and_d22_cases_rerun": 0}
    assert len(connection_log) == 4
    path.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))

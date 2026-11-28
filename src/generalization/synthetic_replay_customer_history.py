"""Connect the fixed customer-tier replay to the existing synthetic SCD2 projection."""
from .cdc_offline import LocalCDCSession
from .source_v2.scd2_commit_history import (
    SyntheticCommitHistory,
    SyntheticDimensionChange,
    SyntheticDimensionVersion,
    build_commit_history,
)
from .synthetic_source_replay import (
    SyntheticReplay, _CUSTOMER_ID_COLUMN, _CUSTOMER_KEY, _CUSTOMER_TABLE, replay_after,
)


def build_replayed_customer_tier_history(
    plan: SyntheticReplay, *, insert_commit_us: int | None = None, update_commit_us: int | None = None,
) -> SyntheticCommitHistory:
    """Project the fixed customer's two replay changes using caller-supplied commit times."""
    if plan.table != "fixture_state":
        raise ValueError("unsupported_dimension_transition")

    # Select only the fixed synthetic customer pair, not order or delete fixture rows.
    customer = [row for row in replay_after(plan) if row["key"] == _CUSTOMER_KEY]
    if (len(customer) != 2 or [row["op"] for row in customer] != ["INSERT", "UPDATE"]
            or [row["data_origin"] for row in customer] != ["replay", "simulated_change"]
            or any(row["synthetic_only"] is not True or type(row["value"]) is not str for row in customer)):
        raise ValueError("unsupported_dimension_transition")

    # The caller must supply both commit times; no replay clock or sequence is a substitute.
    if insert_commit_us is None or update_commit_us is None:
        raise ValueError("commit_time_unconfirmed")
    initial, update = customer
    return build_commit_history(
        SyntheticDimensionChange(initial["key"], initial["op"], insert_commit_us, initial["value"]),
        SyntheticDimensionChange(update["key"], update["op"], update_commit_us, update["value"]),
    )


def confirmed_customer_tier_versions(
    session: LocalCDCSession, *, table: str = "fixture_state",
) -> tuple[SyntheticDimensionVersion, ...]:
    """Project the selected local fixture, preserving the legacy default."""
    if table not in ("fixture_state", _CUSTOMER_TABLE):
        raise ValueError("unsupported_dimension_transition")
    return _customer_tier_versions(session.confirmed_changes(table, _CUSTOMER_KEY), table=table)


def _customer_tier_versions(
    events: tuple[dict, ...], *, table: str = "fixture_state",
) -> tuple[SyntheticDimensionVersion, ...]:
    # An empty prefix has no version; a confirmed insert alone opens the first one.
    if not events:
        return ()
    expected = [("INSERT", "replay"), ("UPDATE", "simulated_change")]
    if len(events) > len(expected) or [(e["op"], e["data_origin"]) for e in events] != expected[:len(events)]:
        raise ValueError("unsupported_dimension_transition")
    changes = []
    for event in events:
        value = event["after"].get("value")
        if type(value) is not str:
            raise ValueError("unsupported_dimension_transition")
        when = event.get("commit_us")
        if type(when) is not int or not -(2**63) <= when < 2**63:
            raise ValueError("commit_time_unconfirmed")
        # The dedicated dimension uses the explicitly supplied business key, not the CDC key.
        key = event["after"].get(_CUSTOMER_ID_COLUMN) if table == _CUSTOMER_TABLE else event["key"]
        if type(key) is not str or not key:
            raise ValueError("unsupported_dimension_transition")
        changes.append(SyntheticDimensionChange(key, event["op"], when, value))
    if len(changes) == 1:
        first = changes[0]
        return (SyntheticDimensionVersion(first.key, first.value, first.commit_us, None),)
    initial, update = changes
    return build_commit_history(initial, update).versions

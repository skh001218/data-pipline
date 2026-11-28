"""Connect the fixed customer-tier replay to the existing synthetic SCD2 projection."""
from .source_v2.scd2_commit_history import (
    SyntheticCommitHistory,
    SyntheticDimensionChange,
    build_commit_history,
)
from .synthetic_source_replay import SyntheticReplay, replay_after


_CUSTOMER_KEY = "fixture-customer"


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

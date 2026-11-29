"""Check target selection using verified before/after payment histories only."""
from datetime import date, datetime

import pytest

from generalization.source_v2 import recurrence


_END = date(2026, 5, 31)


def _at(text):
    # Construct normalized whole-second UTC recurrence timestamps.
    return int(datetime.fromisoformat(text + "Z").timestamp())


def test_targets_keep_the_old_and_new_cohorts_and_exclude_unchanged_customers():
    jan, feb, mar, apr, may, excluded = (_at(f"2026-{m:02}-01T00:00:00") for m in range(1, 7))
    before = {"edited": (jan,), "deleted_first": (feb, mar), "deleted_all": (apr, excluded),
              "unchanged": (may, excluded), "repeat_changed": (jan, feb)}
    after = {"edited": (feb,), "deleted_first": (mar,), "deleted_all": (excluded,),
             "unchanged": (excluded, may), "repeat_changed": (jan, mar)}
    expected = {"edited": ("2026-01", "2026-02"), "deleted_first": ("2026-02", "2026-03"),
                "deleted_all": ("2026-04",), "unchanged": (), "repeat_changed": ("2026-01",)}
    select = recurrence.select_synthetic_repurchase_refresh_months
    actual = {actor: select({actor: values}, {actor: after[actor]}, complete_through=_END)
              for actor, values in before.items()}
    assert actual == expected
    targets = select(before, after, complete_through=_END)
    assert targets == ("2026-01", "2026-02", "2026-03", "2026-04")
    # Explicitly empty histories are different from evidence that is absent.
    assert select({"only": (apr,)}, {"only": ()}, complete_through=_END) == ("2026-04",)
    print(f"by customer={actual}; deduplicated={targets}")


def test_unconfirmed_history_or_end_cannot_return_partial_targets():
    jan, feb = (_at(f"2026-{m:02}-01T00:00:00") for m in (1, 2))
    select = recurrence.select_synthetic_repurchase_refresh_months
    with pytest.raises(ValueError, match="^observation_end_unconfirmed$"):
        select({"ready": (jan,)}, {"ready": (feb,)})
    for missing in ({}, {"unconfirmed": None}):
        with pytest.raises(ValueError, match="^repurchase_history_unconfirmed$"):
            select({"ready": (jan,), "unconfirmed": (feb,)}, {"ready": (), **missing}, complete_through=_END)
    print("missing end and missing/None histories refused without returning partial targets")

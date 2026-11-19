import pytest

from ingest.resource_budget import check_output_budget


VALID_BUDGET = {
    "output_bytes": 8,
    "max_output_bytes": 10,
    "free_bytes": 12,
    "min_free_bytes": 10,
}


class IntSubclass(int):
    pass


@pytest.mark.parametrize(
    "overrides",
    [
        {},
        {"output_bytes": 10},
        {"free_bytes": 10},
        {"output_bytes": 10, "free_bytes": 10},
        {"output_bytes": 0, "max_output_bytes": 1, "free_bytes": 0, "min_free_bytes": 0},
        {
            "output_bytes": 2**100,
            "max_output_bytes": 2**100,
            "free_bytes": 2**100,
            "min_free_bytes": 2**100,
        },
    ],
    ids=["within-budget", "output-at-max", "free-at-min", "both-at-limit", "zero", "large"],
)
def test_check_output_budget_accepts_valid_measurements(overrides):
    assert check_output_budget(**(VALID_BUDGET | overrides)) is None


@pytest.mark.parametrize(
    "overrides",
    [{"output_bytes": 11}, {"free_bytes": 9}],
    ids=["output-over-max", "free-below-min"],
)
def test_check_output_budget_rejects_budget_violations(overrides):
    with pytest.raises(ValueError):
        check_output_budget(**(VALID_BUDGET | overrides))


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("output_bytes", -1),
        ("max_output_bytes", -1),
        ("max_output_bytes", 0),
        ("free_bytes", -1),
        ("min_free_bytes", -1),
    ],
)
def test_check_output_budget_rejects_invalid_ranges(argument, value):
    with pytest.raises(ValueError):
        check_output_budget(**(VALID_BUDGET | {argument: value}))


@pytest.mark.parametrize("argument", tuple(VALID_BUDGET))
@pytest.mark.parametrize(
    "value",
    [True, 10.0, "10", None, IntSubclass(10)],
    ids=["bool", "float", "str", "none", "int-subclass"],
)
def test_check_output_budget_rejects_non_builtin_ints(argument, value):
    with pytest.raises(ValueError):
        check_output_budget(**(VALID_BUDGET | {argument: value}))


@pytest.mark.parametrize("argument", tuple(VALID_BUDGET))
def test_check_output_budget_requires_every_argument(argument):
    arguments = VALID_BUDGET.copy()
    del arguments[argument]
    with pytest.raises(TypeError):
        check_output_budget(**arguments)


def test_check_output_budget_requires_keyword_arguments():
    with pytest.raises(TypeError):
        check_output_budget(*VALID_BUDGET.values())

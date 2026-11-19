from pathlib import PurePosixPath

import pytest

from lake_io.datasets import REAL_DATASETS, validate_real_dataset


EXPECTED_REAL_DATASETS = (
    "bronze_real",
    "bronze_stream",
    "silver_events",
    "quarantine_bronze_split",
    "quarantine_silver",
)


def test_real_allowlist_is_fixed_and_immutable():
    assert isinstance(REAL_DATASETS, frozenset)
    assert REAL_DATASETS == frozenset(EXPECTED_REAL_DATASETS)


@pytest.mark.parametrize("name", EXPECTED_REAL_DATASETS)
def test_validate_real_dataset_returns_original_string(name):
    name = name.encode().decode()
    assert validate_real_dataset(name) is name


@pytest.mark.parametrize(
    "name",
    [
        None,
        1,
        True,
        b"bronze_real",
        ["bronze_real"],
        {"bronze_real": True},
        PurePosixPath("bronze_real"),
        "",
        "raw",
        "bronze",
        "bronze_real_x",
        "bronze_streaming",
        "quarantine_silver_x",
        "BRONZE_REAL",
        " bronze_real",
        "bronze_real\n",
        "bronze/real",
        "../bronze_real",
        "/bronze_real",
        "bronze_real/event_date=2026-11-19",
        r"bronze_real\x",
        "fault_test",
        "fault_test__example__bronze",
        "fault_test__example__silver",
        "fault_test__example__quarantine",
        "fault_test__example__tmp",
        "fault_test__example__eval",
    ],
)
def test_validate_real_dataset_rejects_other_values(name):
    with pytest.raises(ValueError):
        validate_real_dataset(name)

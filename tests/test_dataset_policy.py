"""v10의 데이터셋 이름과 실행 모드별 쓰기 정책을 검증한다."""
from dataclasses import FrozenInstanceError
from pathlib import PurePosixPath

import pytest


BATCH = "0123456789abcdef" * 4
OTHER_BATCH = "f" * 64
LAYERS = ("bronze", "silver", "quarantine", "tmp", "eval")
REAL_NAMES = (
    "bronze_real", "bronze_stream", "silver_events", "quarantine_bronze_split", "quarantine_silver",
)
OWN_NAMES = tuple(f"fault_test__{BATCH}__{layer}" for layer in LAYERS)
OTHER_NAMES = tuple(f"fault_test__{OTHER_BATCH}__{layer}" for layer in LAYERS)


class StringSubclass(str):
    pass


BAD_BATCHES = (
    None, True, 7, BATCH.encode(), [BATCH], StringSubclass(BATCH), "",
    BATCH.upper(), "g" * 64, BATCH[:-1], BATCH + "0", BATCH + "\n",
)
BAD_NAMES = (
    None, True, [OWN_NAMES[0]], OWN_NAMES[0].encode(), StringSubclass(OWN_NAMES[0]),
    StringSubclass("bronze_real"), PurePosixPath("bronze_real"), "",
    "bronze_real_x", "raw", "ops", "../bronze_real", "bronze/real", "fault_test",
    f"fault_test__{BATCH.upper()}__bronze", f"fault_test__{BATCH[:-1]}__bronze",
    f"fault_test__{BATCH}__BRONZE", f"fault_test__{BATCH}__bronze_x",
    f"fault_test__{BATCH}__bronze\n", f"fault_test__{BATCH}__bronze/extra",
    f"fault_test__{BATCH}__bronze__tmp", f"fault_test__{BATCH}__",
    f"fault_test__{BATCH}__bronze\\extra", f"fault_test___{BATCH}__bronze",
)


@pytest.mark.parametrize(("layer", "name"), tuple(zip(LAYERS, OWN_NAMES)))
def test_fault_name_generator(layer, name):
    from lake_io.policy import fault_dataset

    assert fault_dataset(BATCH, layer) == name


@pytest.mark.parametrize("batch_id", BAD_BATCHES)
def test_fault_name_rejects_invalid_batch(batch_id):
    from lake_io.policy import fault_dataset

    with pytest.raises(ValueError, match="batch_id"):
        fault_dataset(batch_id, "bronze")


@pytest.mark.parametrize(
    "layer",
    [None, True, [], b"bronze", StringSubclass("bronze"), "Bronze", "bronze ", "", "raw", "../bronze"],
)
def test_fault_name_rejects_invalid_layer(layer):
    from lake_io.policy import fault_dataset

    with pytest.raises(ValueError, match="layer"):
        fault_dataset(BATCH, layer)


@pytest.mark.parametrize("name", REAL_NAMES + OWN_NAMES + OTHER_NAMES)
def test_read_accepts_each_registered_name_without_a_policy(name):
    from lake_io.policy import validate_dataset_name

    original = name.encode().decode()
    assert validate_dataset_name(original) is original


@pytest.mark.parametrize("name", BAD_NAMES)
def test_read_rejects_unregistered_names(name):
    from lake_io.policy import validate_dataset_name

    with pytest.raises(ValueError):
        validate_dataset_name(name)


@pytest.mark.parametrize("operation", ["staging", "publish", "cleanup"])
@pytest.mark.parametrize("mode", ["real", "fault_test", "maintenance"])
def test_write_matrix(mode, operation):
    from lake_io.policy import DatasetPolicy

    if mode == "real":
        policy = DatasetPolicy(mode)
        allowed = REAL_NAMES
    elif mode == "fault_test":
        policy = DatasetPolicy(mode, batch_id=BATCH)
        allowed = OWN_NAMES
    else:
        policy = DatasetPolicy(mode)
        allowed = REAL_NAMES + OWN_NAMES + OTHER_NAMES if operation == "cleanup" else ()

    # 등록된 모든 후보와 이름 경계를 비슷하게 꾸민 후보를 각 쓰기 연산에서 확인한다.
    for name in REAL_NAMES + OWN_NAMES + OTHER_NAMES + BAD_NAMES:
        if type(name) is str and name in allowed:
            original = name.encode().decode()
            assert policy.validate_write(operation, original) is original
        else:
            with pytest.raises(ValueError):
                policy.validate_write(operation, name)


def test_second_batch_cannot_write_first_batch():
    from lake_io.policy import DatasetPolicy

    policy = DatasetPolicy("fault_test", batch_id=OTHER_BATCH)
    assert policy.validate_write("publish", OTHER_NAMES[-1]) == OTHER_NAMES[-1]
    with pytest.raises(ValueError):
        policy.validate_write("publish", OWN_NAMES[-1])


@pytest.mark.parametrize(
    "operation",
    [None, True, [], b"publish", StringSubclass("publish"), "PUBLISH", "reading", "delete", "cleanup "],
)
def test_unknown_write_operations_are_rejected(operation):
    from lake_io.policy import DatasetPolicy

    with pytest.raises(ValueError, match="operation"):
        DatasetPolicy("real").validate_write(operation, "bronze_real")


def test_mode_is_required():
    from lake_io.policy import DatasetPolicy

    with pytest.raises(TypeError):
        DatasetPolicy()


@pytest.mark.parametrize("mode", [None, True, [], b"real", StringSubclass("real"), "REAL", "real ", "replay", ""])
def test_unknown_modes_are_rejected(mode):
    from lake_io.policy import DatasetPolicy

    with pytest.raises(ValueError, match="mode"):
        DatasetPolicy(mode)


@pytest.mark.parametrize("batch_id", BAD_BATCHES)
def test_fault_policy_rejects_invalid_batch(batch_id):
    from lake_io.policy import DatasetPolicy

    with pytest.raises(ValueError, match="batch_id"):
        DatasetPolicy("fault_test", batch_id=batch_id)


def test_fault_policy_requires_batch():
    from lake_io.policy import DatasetPolicy

    with pytest.raises(ValueError, match="batch_id"):
        DatasetPolicy("fault_test")


@pytest.mark.parametrize("mode", ["real", "maintenance"])
@pytest.mark.parametrize("batch_id", [BATCH, "", False, [], StringSubclass(BATCH)])
def test_other_policies_reject_a_batch(mode, batch_id):
    from lake_io.policy import DatasetPolicy

    with pytest.raises(ValueError, match="batch_id"):
        DatasetPolicy(mode, batch_id=batch_id)


@pytest.mark.parametrize(
    ("attribute", "value"),
    [("mode", "maintenance"), ("batch_id", OTHER_BATCH), ("_fault_names", frozenset(OTHER_NAMES))],
)
def test_policy_is_frozen(attribute, value):
    from lake_io.policy import DatasetPolicy

    policy = DatasetPolicy("fault_test", batch_id=BATCH)
    with pytest.raises(FrozenInstanceError):
        setattr(policy, attribute, value)
    with pytest.raises(FrozenInstanceError):
        delattr(policy, attribute)
    assert policy.validate_write("publish", OWN_NAMES[0]) == OWN_NAMES[0]
    with pytest.raises(ValueError):
        policy.validate_write("publish", OTHER_NAMES[0])

import hashlib

import pytest

from db_explorer import stage2_silver
from db_explorer.source_first_load import _write_silver
from db_explorer.stage2_source import FirstLoadArtifacts


@pytest.fixture
def observed_silver(tmp_path):
    def build(*payloads):
        rows = [(number, "private-key", payload) for number, payload in enumerate(payloads, 1)]
        _write_silver(tmp_path, [rows], lambda *_: None)
        database = tmp_path / "silver.sqlite"
        artifacts = FirstLoadArtifacts(
            bronze_catalog_name="source_first_load",
            bronze_catalog=tmp_path / "catalog.sqlite",
            bronze_warehouse=tmp_path / "warehouse",
            bronze_identifier=("bronze", "relation_1"),
            silver_database=database,
            silver_table="relation_1",
        )
        receipt = {
            "expected_sha256": hashlib.sha256(database.read_bytes()).hexdigest(),
            "expected_source_count": len(rows),
            "expected_bronze_count": len(rows),
            "expected_silver_count": len(rows),
        }

        def read(column="Observed at", **overrides):
            return stage2_silver.read_stage2_observed_timestamp(
                artifacts, column=column, **(receipt | overrides),
            )

        return read

    return build


def test_observed_timestamp_returns_only_latest_instant_in_utc(observed_silver):
    read = observed_silver(
        '{"Observed at":"2026-12-09T00:30:00+09:00","private":{"id":1}}',
        '{"Observed at":"2026-12-08T23:45:00.123456-03:30","private":[1,2]}',
        '{"Observed at":"2026-12-09T03:15:00.123455Z","private":"ignored"}',
        '{"Observed at":null,"private":"2099-01-01T00:00:00Z"}',
    )

    assert read() == "2026-12-09T03:15:00.123456+00:00"


@pytest.mark.parametrize("payloads", [(), ('{"Observed at":null}',)])
def test_observed_timestamp_returns_none_without_an_observation(observed_silver, payloads):
    assert observed_silver(*payloads)() is None


@pytest.mark.parametrize("payload", [
    '{"private":null}',
    '{"Observed at":123}',
    '{"Observed at":"2026-12-08"}',
    '{"Observed at":"2026-12-08T00:00:00"}',
    '{"Observed at":"2026-12-08x00:00:00Z"}',
    '{"Observed at":"2026-02-30T00:00:00Z"}',
    '{"Observed at":"2026-12-08T00:00:00+01:60"}',
    '{"Observed at":"2026-12-08T00:00:00.1234567Z"}',
    '{"Observed at":"0001-01-01T00:00:00+01:00"}',
])
def test_observed_timestamp_rejects_malformed_values(observed_silver, payload):
    read = observed_silver('{"Observed at":"2026-12-08T00:00:00Z"}', payload)

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_payload_invalid$"):
        read()


@pytest.mark.parametrize("column", ["", "a\x00b", False])
def test_observed_timestamp_rejects_invalid_projection(observed_silver, column):
    read = observed_silver()

    with pytest.raises(stage2_silver.Stage2SilverError, match="^silver_projection_invalid$"):
        read(column)


@pytest.mark.parametrize(("override", "code"), [
    ({"expected_sha256": "0" * 64}, "silver_sha256_mismatch"),
    ({"expected_bronze_count": 2}, "silver_expected_counts_invalid"),
    (dict.fromkeys(("expected_source_count", "expected_bronze_count", "expected_silver_count"), 2),
     "silver_count_mismatch"),
])
def test_observed_timestamp_enforces_receipt_and_row_count(observed_silver, override, code):
    read = observed_silver('{"Observed at":"2026-12-08T00:00:00Z"}')

    with pytest.raises(stage2_silver.Stage2SilverError, match=f"^{code}$"):
        read(**override)

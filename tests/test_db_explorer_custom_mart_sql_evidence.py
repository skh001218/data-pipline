from dataclasses import replace
from hashlib import sha256
import sqlite3

import pytest

from db_explorer.custom_mart_sql_evidence import CustomMartPublication, custom_mart_build_sql
from db_explorer.mart_build_sql import BuildSqlArtifacts, PublicationHead, build_sql_receipt


PRIMARY = (
    b"SELECT o.customer_id AS customer_id, SUM(o.amount_minor) AS revenue FROM orders AS o "
    b"JOIN order_tags AS t ON o.order_id = t.order_id WHERE o.status = 'paid' "
    b"GROUP BY o.customer_id;\r\n"
)
CROSS = b"SELECT customer_id AS customer_id, SUM(amount_minor) AS revenue FROM orders GROUP BY customer_id\n"
APPROVED_DIGEST = sha256(PRIMARY).hexdigest()


@pytest.fixture
def published():
    # A hypothetical ctl publisher's committed snapshot, independent of the
    # resolver that supplies artifacts to the adapter below.
    head = PublicationHead("batch", "orders", "customer_revenue", "g1", "v1", "custom", "l4/1")
    captured = BuildSqlArtifacts(b'{"approval":"fixture"}', "sqlite", "full", PRIMARY, cross_sql=CROSS)
    publication = CustomMartPublication(head, build_sql_receipt(head, captured), sha256(captured.config).hexdigest())
    return publication, captured


def _read(publication, artifacts, approved_digest=APPROVED_DIGEST):
    return custom_mart_build_sql(publication, artifacts=artifacts, registered_sql_sha256=approved_digest)


def _missing(reason):
    return {"status": "missing", "reason": reason}


def test_render_verified_custom_sql_without_running_it(published, monkeypatch):
    def fail_connect(*args, **kwargs):
        pytest.fail("SQL evidence tried to connect to SQLite")

    monkeypatch.setattr(sqlite3, "connect", fail_connect)
    publication, artifacts = published
    result = _read(publication, artifacts)

    assert result["status"] == "ok"
    assert result["kind"] == "approved_sql"
    assert result["published_generation"] == "g1"
    assert result["published_version"] == "v1"
    assert result["incremental"] is None
    assert "config" not in result
    full = result["full"]
    assert full["sql"].encode() == PRIMARY
    assert full["sql_sha256"] == APPROVED_DIGEST
    assert full["summary"] == {
        "sources": ["orders", "order_tags"],
        "joins": [{"scope": None, "type": "INNER", "relation": "order_tags",
                   "condition": "o.order_id = t.order_id"}],
        "conditions": [{"scope": None, "expression": "o.status = 'paid'"}],
        "group_by": [{"scope": None, "expression": "o.customer_id"}],
        "measures": [{"scope": None, "name": "revenue", "expression": "SUM(o.amount_minor)"}],
    }
    assert result["cross_validation"]["sql"].encode() == CROSS
    assert result["cross_validation"]["sql_sha256"] == sha256(CROSS).hexdigest()


def test_approval_bytes_without_publication_or_receipt_stay_hidden(published):
    publication, artifacts = published
    assert _read(None, artifacts) == _missing("unpublished")
    assert _read(replace(publication, receipt_sha256=None), artifacts) == _missing("execution_receipt_missing")
    assert _read(publication, None) == _missing("execution_receipt_missing")


@pytest.mark.parametrize("field", ["connection_id", "binding_id", "mart_id", "published_generation",
                                   "published_version", "adapter_revision"])
def test_receipt_cannot_be_replayed_at_another_ctl_head(published, field):
    publication, artifacts = published
    other = replace(publication, head=replace(publication.head, **{field: "other"}))
    assert _read(other, artifacts) == _missing("execution_receipt_mismatch")


def test_adapter_only_accepts_custom_publication_evidence(published):
    publication, artifacts = published
    operator = replace(publication, head=replace(publication.head, operation="aggregate"))
    assert _read(operator, artifacts) == _missing("invalid_execution_evidence")


@pytest.mark.parametrize("change", [
    {"full_sql": PRIMARY.rstrip()},
    {"cross_sql": CROSS.rstrip()},
    {"cross_sql": None},
    {"config": b"{}"},
])
def test_byte_tampering_cannot_be_hidden_by_a_missing_approval(published, change):
    publication, artifacts = published
    edited = replace(artifacts, **change)
    assert _read(publication, edited) == _missing("execution_receipt_mismatch")
    assert _read(publication, edited, None) == _missing("execution_receipt_mismatch")


def test_independent_registration_and_config_are_required(published):
    publication, artifacts = published
    assert _read(publication, artifacts, None) == _missing("approved_sql_digest_missing")
    assert _read(publication, artifacts, "0" * 64) == _missing("approved_sql_digest_mismatch")
    assert _read(replace(publication, config_sha256="0" * 64), artifacts) == _missing("config_digest_mismatch")

    # Even a valid receipt for changed primary bytes does not update approval.
    edited = replace(artifacts, full_sql=PRIMARY.rstrip())
    new_receipt = replace(publication, receipt_sha256=build_sql_receipt(publication.head, edited))
    assert _read(new_receipt, edited) == _missing("approved_sql_digest_mismatch")


def test_cross_validation_sql_is_optional_when_absent_at_publication(published):
    publication, artifacts = published
    captured = replace(artifacts, cross_sql=None)
    publication = replace(publication, receipt_sha256=build_sql_receipt(publication.head, captured))
    assert _read(publication, captured)["cross_validation"] is None
    assert _read(publication, artifacts) == _missing("execution_receipt_mismatch")

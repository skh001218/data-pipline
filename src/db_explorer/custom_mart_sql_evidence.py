"""Adapt an admitted custom mart publication to the F-36 build SQL view.

The only ctl publisher in this checkout, generalization.b5_batch_ctl, publishes
the B5 aggregate. nl_mart.approval pins, reviews and promotes custom SQL in
memory, and refresh_sql computes a synthetic sample. Its LocalMartStore publish
call belongs to the operator route and advances a local manifest. The explorer's
registered custom method artifacts establish approval only.

Custom F-36 needs a publisher that atomically commits the ctl.mart_registry
head, its matching quality-passed ctl.refresh_run, and a build_sql_receipt
digest covering the captured SQL and config for that version. Read that evidence
from the admitted ctl snapshot. For approval, reuse the mart method's source
config verification against ctl.source_registry.source_config_sha256 when the
registration is pinned to the same publication. Artifact providers supply
the captured bytes for verification.
"""

from dataclasses import dataclass

from .mart_build_sql import BuildSqlArtifacts, PublicationHead, published_build_sql


@dataclass(frozen=True)
class CustomMartPublication:
    """Current admitted ctl head and the digests pinned at its publication."""

    head: PublicationHead
    receipt_sha256: str | None
    config_sha256: str | None


def custom_mart_build_sql(
    publication: CustomMartPublication | None,
    *,
    registered_sql_sha256: str | None = None,
    artifacts: BuildSqlArtifacts | None = None,
) -> dict:
    """Render exact verified bytes using the shared build SQL contract.

    The registered digest comes from the approval record bound to this mart
    and publication config. The supplied artifacts come from the published
    version. The receipt also binds any captured cross-validation SQL. This
    adapter parses SQL for display without running it.
    """
    if publication is None:
        return {"status": "missing", "reason": "unpublished"}
    if (type(publication) is not CustomMartPublication or type(publication.head) is not PublicationHead
            or publication.head.operation != "custom"):
        return {"status": "missing", "reason": "invalid_execution_evidence"}

    result = published_build_sql(
        publication.head,
        receipt_sha256=publication.receipt_sha256,
        config_sha256=publication.config_sha256,
        approved_sql_sha256=registered_sql_sha256,
        artifacts=artifacts,
    )
    if registered_sql_sha256 is None and result.get("reason") == "approved_sql_digest_mismatch":
        return {"status": "missing", "reason": "approved_sql_digest_missing"}
    return result

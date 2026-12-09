"""Pin the current filming registry to the installer-approved target."""

from .local_publication import MartTarget
from .stage2_filming_gold import create_stage2_filming_gold_store
from .stage2_gold_store import Connect
from .stage2_publication_binding import PublicationEnrollment


def bind_stage2_filming_gold(
    enrollment: PublicationEnrollment,
    *,
    target: MartTarget,
    metric_id: str,
    connect_read: Connect,
    connect_write: Connect,
    category_column: str,
    metric_unit: str = "원",
):
    """Return the #455 Gateway opener without connecting during configuration."""
    expected = (enrollment, target, metric_id, category_column)
    store = create_stage2_filming_gold_store(
        enrollment, target=target, metric_id=metric_id, connect_read=connect_read,
        connect_write=connect_write, category_column=category_column, metric_unit=metric_unit,
    )

    def open_gold(
        enrollment: PublicationEnrollment, *, target: MartTarget, metric_id: str,
        category_column: str | None = None,
    ):
        if (enrollment, target, metric_id, category_column) != expected:
            raise ValueError("Stage 2 filming Gold binding changed.")
        return store

    return open_gold

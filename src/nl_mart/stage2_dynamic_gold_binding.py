"""Bind the create-on-approval service to one installer-owned Gold destination."""

from .local_publication import MartTarget
from .stage2_dynamic_gold import create_stage2_dynamic_gold_store
from .stage2_gold_store import Connect
from .stage2_publication_binding import PublicationEnrollment


def bind_stage2_dynamic_gold(
    expected_enrollment: PublicationEnrollment,
    *,
    target: MartTarget,
    metric_id: str,
    connect_read: Connect,
    connect_write: Connect,
    category_column: str | None = None,
    measure_names: tuple[str, ...] = (),
):
    """Build the ``open_gold`` port for the #455 Gateway adapter.

    The installer supplies every expected value from its trusted binding. No
    request text or adapter output can widen the installed source or shape.
    Even opening the store is connection-free; only its methods access Gold.
    """
    expected_target, expected_metric, expected_category = target, metric_id, category_column
    store = create_stage2_dynamic_gold_store(
        expected_enrollment, target=expected_target, metric_id=expected_metric,
        category_column=expected_category, measure_names=measure_names,
        connect_read=connect_read, connect_write=connect_write,
    )

    def open_gold(
        enrollment: PublicationEnrollment,
        *,
        target: MartTarget,
        metric_id: str,
        category_column: str | None = None,
    ):
        if (enrollment, target, metric_id, category_column) != (
            expected_enrollment, expected_target, expected_metric, expected_category,
        ):
            raise ValueError("Stage 2 dynamic Gold binding changed.")
        return store

    return open_gold

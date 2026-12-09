"""Installer binding rejects cross-source/shape requests without opening Gold."""

from dataclasses import replace
from unittest.mock import Mock

import pytest

from nl_mart.local_publication import MartTarget
from nl_mart.stage2_dynamic_gold_binding import bind_stage2_dynamic_gold
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource


def test_open_port_is_connection_free_and_exact():
    source = PublicationSource('src_example', 1, 'shop.orders', 'd' * 64)
    enrollment = PublicationEnrollment(source, 'gold_src_example')
    target = MartTarget(source.source_id, 'dm_sales')
    read, write = Mock(), Mock()
    open_gold = bind_stage2_dynamic_gold(
        enrollment, target=target, metric_id='dm_sales.total', category_column='segment',
        connect_read=read, connect_write=write,
    )
    store = open_gold(enrollment, target=target, metric_id='dm_sales.total', category_column='segment')
    assert store is open_gold(enrollment, target=target, metric_id='dm_sales.total', category_column='segment')
    for candidate_target, metric, category in (
        (MartTarget(source.source_id, 'other_mart'), 'dm_sales.total', 'segment'),
        (target, 'dm_sales.other', 'segment'), (target, 'dm_sales.total', 'region'),
    ):
        with pytest.raises(ValueError):
            open_gold(enrollment, target=candidate_target, metric_id=metric, category_column=category)
    with pytest.raises(ValueError):
        open_gold(replace(enrollment, source=replace(source, version=2)),
                  target=target, metric_id='dm_sales.total', category_column='segment')
    read.assert_not_called()
    write.assert_not_called()

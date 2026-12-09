"""One source registry supports multiple approved shapes, without adopting tables."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal

import psycopg
from psycopg import sql
import pytest

from nl_mart.local_publication import MartTarget
from nl_mart.stage2_dynamic_gold import create_stage2_dynamic_gold_store, provision_stage2_mart_registry
from nl_mart.stage2_gold_store import PublicationConflict
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource
from test_stage2_gold_store import postgres  # noqa: F401 - isolated fixture


def test_same_registry_handles_distinct_marts_and_concurrent_retries(postgres):
    admin, params = postgres
    source = PublicationSource('source-A', 1, 'sales.orders', 'a' * 64)
    enrollment = PublicationEnrollment(source, 'gold_source-A')
    schema = sql.Identifier(enrollment.gold_target)
    admin.execute(sql.SQL('CREATE SCHEMA {} AUTHORIZATION stage2_provisioner').format(schema))
    provision_stage2_mart_registry(enrollment, connect=lambda: psycopg.connect(**params, user='stage2_provisioner'))
    admin.execute(sql.SQL('GRANT USAGE, CREATE ON SCHEMA {} TO stage2_writer').format(schema))
    admin.execute(sql.SQL('GRANT USAGE ON SCHEMA {} TO stage2_reader').format(schema))
    registry = sql.Identifier(enrollment.gold_target, 'stage2_mart_registry')
    admin.execute(sql.SQL('GRANT SELECT, INSERT ON {} TO stage2_writer').format(registry))
    admin.execute(sql.SQL('GRANT SELECT ON {} TO stage2_reader').format(registry))
    admin.execute(sql.SQL('ALTER DEFAULT PRIVILEGES FOR ROLE stage2_writer IN SCHEMA {} '
                          'GRANT SELECT ON TABLES TO stage2_reader').format(schema))

    def bind(name, measures=()):
        target = MartTarget(source.source_id, name)
        return target, create_stage2_dynamic_gold_store(
            enrollment, target=target, metric_id=f'{name}.metric', measure_names=measures,
            connect_read=lambda: psycopg.connect(**params, user='stage2_reader'),
            connect_write=lambda: psycopg.connect(**params, user='stage2_writer'),
        )

    day = date(2026, 1, 1)
    totals, sums = bind('DailyTotal')
    counts, counted = bind('daily_count', ('order_count', 'buyer_count'))
    assert sums.read_committed(totals) is None
    assert counted.read_registered('daily_count.metric') is None

    def publish_total(_):
        return sums.publish_and_register(totals, [(day, Decimal('12.50'))],
                                         before_commit=lambda: True, idempotency_key='same-key')

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, duplicate = pool.map(publish_total, range(2))
    assert first == duplicate
    count_version = counted.publish_and_register(counts, [('2026-01-01', {'order_count': 3, 'buyer_count': 2})],
                                                 before_commit=lambda: True, idempotency_key='same-key')
    assert first.version == count_version.version == 1
    assert sums.read_rows(first, day, day) == [{'day': day, 'total': Decimal('12.50')}]
    assert counted.read_rows(count_version, day, day) == [{'day': day, 'order_count': 3, 'buyer_count': 2}]

    blocked, blocked_store = bind('preexisting')
    collision = sql.Identifier(enrollment.gold_target, blocked.name)
    admin.execute(sql.SQL('CREATE TABLE {} (marker text)').format(collision))
    admin.execute(sql.SQL('INSERT INTO {} VALUES (%s)').format(collision), ('untouched',))
    with pytest.raises(PublicationConflict, match='already occupies'):
        blocked_store.publish_and_register(blocked, [(day, 1)], before_commit=lambda: True, idempotency_key='blocked')
    assert admin.execute(sql.SQL('SELECT marker FROM {}').format(collision)).fetchall() == [('untouched',)]
    assert admin.execute(sql.SQL('SELECT count(*) FROM {}').format(registry)).fetchone() == (2,)

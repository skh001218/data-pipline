"""Check the pinned mappers through #153 with a cursor and transaction double."""
import json
from dataclasses import replace
from datetime import timezone
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest

from generalization.demo_bulk_offline import DemoBulkError, load_demo_batch
from generalization.demo_postgres_writer import (
    CoreDemoPostgresWriter, DemoOwnership, DemoObservation, DemoRelationObservation,
    plan_demo_creation,
)
from test_demo_bulk_offline import inputs

RUN = '0123456789abcdef0123456789abcdef'


class Cursor:
    # Simulate private transaction writes; commit is the only publication boundary.
    def __init__(self, *, fail=False, autocommit=False):
        self.connection = SimpleNamespace(
            autocommit=autocommit,
            info=SimpleNamespace(transaction_status=SimpleNamespace(name='INTRANS')),
            commit=self.commit, rollback=self.rollback,
        )
        self.pending: list[tuple[str, tuple[Any, ...]]] = []
        self.published: list[Any] = ['previous']
        self.attempted = 0
        self.commits = self.rollbacks = 0
        self.fail = fail

    def execute(self, sql, params):
        self.attempted += 1
        self.pending.append((sql, params))
        if self.fail and self.attempted == 2:
            raise RuntimeError('private driver details')

    def commit(self):
        self.commits += 1
        self.published.extend(self.pending)
        self.pending.clear()

    def rollback(self):
        self.rollbacks += 1
        self.pending.clear()


# These pins represent an independent run creation receipt, not catalog output.
PINS = DemoOwnership(RUN, 'isolated_demo', 101, 'demo_owner', ((11, 21), (12, 22), (13, 23)))


def witness(cursor):
    # Catalog double: no method here can execute DDL or change the transaction.
    return DemoObservation('isolated_demo', 101, 'demo_owner', 'demo_owner', tuple(
        DemoRelationObservation(plan.schema, schema_oid, 'demo_owner', plan.marker,
                                plan.table, table_oid, 'demo_owner', 'r', 'p', True, plan.columns)
        for plan, (schema_oid, table_oid) in zip(plan_demo_creation(RUN), PINS.object_oids, strict=True)
    ))


def activate(cursor, observe=witness):
    return CoreDemoPostgresWriter(cursor, RUN, ownership=PINS, observe=observe)


def test_core_writer_binds_three_sources_and_preserves_values(tmp_path):
    cursor = Cursor()
    args: dict[str, Any] = inputs(tmp_path)
    # A quote in a legitimate ID is passed as a value, not part of the SQL text.
    from hashlib import sha256
    from io import StringIO
    csv = args['rees46_stream'].getvalue().replace('00123', "item'quoted")
    args.update(rees46_stream=StringIO(csv), rees46_sha256=sha256(csv.encode()).hexdigest())
    plan = plan_demo_creation(RUN)
    assert [(p.schema, p.table) for p in plan] == [
        (f'elp_demo_{RUN}_rees46', 'app_events'),
        (f'elp_demo_{RUN}_nasa_http', 'access_log'),
        (f'elp_demo_{RUN}_online_retail_ii', 'order_items'),
    ]
    assert plan[0].columns[8] == ('price', 'numeric', True)
    observations = []

    def observe(target):
        assert target is cursor and not cursor.attempted
        observations.append(target)
        return witness(target)

    load_demo_batch(**args, writer=lambda: activate(cursor, observe))
    assert observations == [cursor]
    rees, nasa, retail, retail2 = cursor.published[1:]
    for (sql, params), source, table in zip((rees,nasa,retail,retail2),
            ('rees46','nasa_http','online_retail_ii','online_retail_ii'),
            ('app_events','access_log','order_items','order_items'), strict=True):
        assert sql.startswith(f'INSERT INTO "elp_demo_{RUN}_{source}"."{table}" (')
        assert sql.count('%s') == len(params)
        assert 'products' not in sql
    assert 'item' not in rees[0] and rees[1][4] == "item'quoted"
    assert rees[1][2].tzinfo is timezone.utc and rees[1][8] == Decimal('1.2300')
    assert json.loads(nasa[1][-2])['bytes'] == '123' and '::jsonb' in nasa[0]
    assert retail[1][-1] == Decimal('2.5499999999999998')
    assert cursor.commits == 1 and cursor.rollbacks == 0


def test_bad_target_fails_closed_and_write_failure_rolls_back(tmp_path):
    cursor = Cursor(fail=True)
    for bad in ('public', RUN + 'x'):
        with pytest.raises(DemoBulkError, match='^invalid_demo_run_id$'):
            CoreDemoPostgresWriter(cursor, bad)
    with pytest.raises(DemoBulkError, match='^demo_transaction_required$'):
        CoreDemoPostgresWriter(Cursor(autocommit=True), RUN)
    with pytest.raises(DemoBulkError, match='^demo_ownership_unconfirmed$'):
        CoreDemoPostgresWriter(cursor, RUN)
    with pytest.raises(DemoBulkError, match='^invalid_demo_ownership$'):
        CoreDemoPostgresWriter(cursor, RUN, ownership=replace(PINS, run_id='1' * 32), observe=witness)
    good = witness(cursor)
    first = good.relations[0]
    for wrong in (
        replace(good, database_oid=999),
        replace(good, database_owner='other'),
        replace(good, relations=(replace(first, schema_oid=999), *good.relations[1:])),
        replace(good, relations=(replace(first, schema_marker='other_run'), *good.relations[1:])),
        replace(good, relations=(replace(first, table_oid=999), *good.relations[1:])),
        replace(good, relations=(replace(first, columns=first.columns[:-1]), *good.relations[1:])),
    ):
        with pytest.raises(DemoBulkError, match='^demo_target_mismatch$'):
            activate(cursor, lambda _: wrong)
    assert cursor.attempted == cursor.commits == cursor.rollbacks == 0
    with pytest.raises(DemoBulkError, match='^unsupported_demo_tables$'):
        activate(cursor).write('nasa_http', {'access_log': [], 'orders': []})
    assert cursor.attempted == 0
    with pytest.raises(DemoBulkError, match='^write_refused$'):
        args: dict[str, Any] = inputs(tmp_path)
        load_demo_batch(**args, writer=lambda: activate(cursor))
    assert cursor.published == ['previous'] and not cursor.pending
    assert cursor.attempted == 2 and cursor.commits == 0 and cursor.rollbacks == 1

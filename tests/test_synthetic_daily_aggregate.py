"""Run exactly the generated SELECT against a bounded in-memory synthetic table."""
from copy import deepcopy
import sqlite3

import pytest

from generalization.cli import _load
from generalization.source_v2.daily_aggregate import generate_daily_aggregate
from test_elp_source_validate import _example

# Existing v2 keys only. The fixture-specific measure bindings are explicit in the generator.
SYNTHETIC = b"""
contract_version: 2
source_id: synthetic_daily_aggregate
connection: {kind: postgres, secret_ref: FIXTURE_UNUSED, read_from: replica_or_cdc}
tables:
  synthetic_aggregate_events:
    role: event_stream
    key: event_id
    time: event_ts_utc
    capture: cdc
    measures_from: {amount_minor: amount_minor}
definitions: {timezone_for_calendar: UTC}
marts:
  - name: daily_event_totals
    op: aggregate
    grains: [day]
    measures: [event_count, amount_minor_sum]
"""


def test_generated_sqlite_daily_count_and_sum():
    config = _load(SYNTHETIC)
    model = generate_daily_aggregate(config, 'daily_event_totals')
    assert model.dialect == 'sqlite' and model.execution_ready is False
    # Bind fixture values; the generated SELECT receives no interpolated values or caller-supplied identifiers.
    db = sqlite3.connect(':memory:')
    try:
        db.execute('create temp table synthetic_aggregate_events (event_id text primary key not null, '
                   'event_ts_utc text not null, amount_minor integer not null) strict')
        db.executemany('insert into temp.synthetic_aggregate_events values (?, ?, ?)', [
            ('a', '2026-01-01T00:00:00Z', 125), ('b', '2026-01-01T23:59:59Z', -25),
            ('c', '2026-01-02T00:00:00Z', 10),
        ])
        db.execute('pragma query_only = on')
        cursor = db.execute(model.sql)
        assert [column[0] for column in cursor.description] == ['event_day', 'event_count', 'amount_minor_sum']
        assert cursor.fetchall() == [('2026-01-01', 2, 100), ('2026-01-02', 1, 10)]
    finally:
        db.close()

    # Valid-looking configuration text cannot change SELECT expressions, grouping, or input relations.
    for table_field, value in [('time', 'other_time'), ('measures_from', {'amount_minor': 'amount_minor + 1'})]:
        changed = deepcopy(config)
        changed['tables']['synthetic_aggregate_events'][table_field] = value
        with pytest.raises(ValueError, match='^unsupported_synthetic_aggregate$'):
            generate_daily_aggregate(changed, 'daily_event_totals')
    with pytest.raises(ValueError, match='^unsupported_synthetic_aggregate$'):
        generate_daily_aggregate(_load(_example()), 'monthly_kpi_by_tier')

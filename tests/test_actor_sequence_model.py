"""Check generated predicate text against UTC fixture values without executing SQL."""
from datetime import datetime, timedelta, timezone
import operator
import re

import pytest

from generalization.cli import _load
from generalization.source_v2.actor_sequence import generate_actor_sequence
from test_elp_source_validate import _example


def test_v19_actor_sequence_model():
    cfg = _load(_example())
    model = generate_actor_sequence(cfg, 'view_to_paid_funnel')
    assert model.execution_ready is False
    sql = model.sql
    assert re.findall(r'\bfrom (\w+)', sql.split('\n', 1)[1]) == ['synthetic_common_events', 'events', 'starts', 'events', 'events']
    assert 'select distinct on (actor_id)' in sql
    assert 'event_id collate "C" as event_id' in sql
    assert "where action = 'view'\n    order by actor_id, event_ts_utc, event_id" in sql
    # Decode only the two fixed emitted predicates, not arbitrary SQL. Full-clause
    # matching prevents a missing actor restriction or changed ordering from passing.
    stages = re.findall(r"where e[.]actor_id = s[.]actor_id and e[.]action = '([^']+)'\n"
                        r'      and \(e[.]event_ts_utc, e[.]event_id\) (>) '
                        r'\(([sc])[.]event_ts_utc, \3[.]event_id\)\n'
                        r'    order by e[.]event_ts_utc, e[.]event_id limit 1', sql)
    assert [(stage, previous) for stage, _, previous in stages] == [('cart', 's'), ('order_paid', 'c')]
    zero = datetime(2026, 1, 1, tzinfo=timezone.utc)
    previous = {'s': (zero, '01'), 'c': (zero, '02')}

    def passes(stage, actor, action, at, event_id):
        step, comparison, prev = stages[stage]
        return actor == 'a' and action == step and {'>': operator.gt}[comparison]((at, event_id), previous[prev])

    assert passes(0, 'a', 'cart', zero, '02')
    assert not passes(0, 'a', 'cart', zero, '01')
    assert not passes(0, 'b', 'cart', zero, '02')
    assert not passes(1, 'b', 'order_paid', zero, '03')
    assert not passes(1, 'a', 'purchase', zero, '03')
    window = re.search(r"case when p[.]event_ts_utc is null then '([^']+)'\n"
                       r"            when p[.]event_ts_utc (<) s[.]event_ts_utc [+] interval '(\d+) hours' then '([^']+)'\n"
                       r"            when p[.]event_ts_utc (=) s[.]event_ts_utc [+] interval '(\d+) hours' then '([^']+)'\n"
                       r"            else '([^']+)' end as sequence_status", sql)
    assert window is not None
    missing, before, hours1, reached, equal, hours2, boundary, outside = window.groups()
    ops = {'<': operator.lt, '=': operator.eq}

    def status(paid_at):
        # The synthetic fixture emits order_paid only when paid_at is present.
        if paid_at is None or not passes(1, 'a', 'order_paid', paid_at, '03'):
            return missing
        if ops[before](paid_at, zero + timedelta(hours=int(hours1))):
            return reached
        if ops[equal](paid_at, zero + timedelta(hours=int(hours2))):
            return boundary
        return outside

    assert [status(t) for t in (None, zero, zero + timedelta(days=6), zero + timedelta(days=7),
                                zero + timedelta(days=8))] == [
        'not_reached', 'reached', 'reached', 'boundary_unconfirmed', 'outside_window']
    cfg['tables']['orders']['events_from']['order_paid'] = 'other_time'
    with pytest.raises(ValueError, match='^order_paid_declaration_unconfirmed$'):
        generate_actor_sequence(cfg, 'view_to_paid_funnel')
    cfg['marts'][1]['within']['days'] = 8
    with pytest.raises(ValueError, match='^unsupported_synthetic_sequence$'):
        generate_actor_sequence(cfg, 'view_to_paid_funnel')

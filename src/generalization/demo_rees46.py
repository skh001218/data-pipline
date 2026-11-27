"""Bind the retained G0 three-day context and exact comparison to a fresh demo.

No old launcher is loaded; callers own the transaction, scope and cleanup.
"""
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re

from psycopg import sql

from .existing_inputs import DAYS, SOURCE_FILE_ID
from .generate import OWNED_INPUTS
from lake_io.bronze_runs import reading_bronze_snapshot

MARTS = ('mart_daily_kpi', 'mart_funnel_reach', 'mart_funnel_ordered')
START, END = date(2019, 10, 1), date(2019, 10, 4)
_REGISTERED = ('SELECT n.nspname,c.relname,c.oid,c.relkind FROM pg_namespace n '
               'JOIN pg_class c ON c.relnamespace=n.oid WHERE n.nspname=ANY(%s) '
               "AND c.relkind IN ('r','p','v') ORDER BY 1,2")
_CAPTURE_SHA = 'dab2c24d79e22439bc7d1572b5e8bc8864b528c24104042fe737e2fb989863c3'


def _fresh(schema, suffix):
    # Never interpolate a shared namespace or adopt an arbitrary schema name.
    if not re.fullmatch(r't2_[0-9a-f]{32}_' + suffix, schema):
        raise ValueError('demo: invalid REES46 owned schema')


def _canonical(rows):
    # Keep duplicate rows and exact high-precision NUMERIC values at arbitrary order.
    def normalize(value):
        if isinstance(value, Decimal):
            text = format(value, 'f')
            if '.' in text:
                text = text.rstrip('0').rstrip('.')
            return {'__numeric__': '0' if text == '-0' else text}
        if isinstance(value, dict):
            return {key: normalize(v) for key, v in value.items()}
        if isinstance(value, list):
            return [normalize(v) for v in value]
        return value

    return sorted(json.dumps(normalize(json.loads(row, parse_float=Decimal, parse_int=Decimal)),
                             sort_keys=True, ensure_ascii=False, separators=(',', ':')) for row in rows)


class Rees46Reference:
    """Checked G0 evidence plus the read-only context used by the existing generator."""

    def __init__(self, backend, capture_path):
        body = Path(capture_path).read_bytes()
        if sha256(body).hexdigest() != _CAPTURE_SHA:
            raise ValueError('demo: retained REES46 comparison pin mismatch')
        self._capture = json.loads(body)
        self._backend = backend

    def _protected(self, cur):
        cur.execute(_REGISTERED, (['ops', 'core', 'marts'],))
        if [list(row) for row in cur.fetchall()] != self._capture['registered_relations']:
            raise ValueError('demo: retained REES46 relation identity changed')

    def prepare(self, *, connection, source_schema, reader_id):
        """Attach retained session context after the adapter copies the same silver partitions."""
        _fresh(source_schema, 'src')
        expected = {'event_date=' + day.isoformat(): count for day, count in DAYS}
        with reading_bronze_snapshot(self._backend, reader_id, SOURCE_FILE_ID, verify=False) as snapshot:
            actual = {o.partition: o.rows for o in snapshot.run.outputs
                      if o.dataset == 'bronze_real' and o.partition in expected}
            if snapshot.run.run_id != 'stage1-oct-full-001' or actual != expected:
                raise ValueError('demo: retained REES46 bronze identity mismatch')
            with connection.cursor() as cur:
                self._protected(cur)
                for name in OWNED_INPUTS:
                    owner = 'ops' if name == 'session_index' else 'core'
                    query = sql.SQL('SELECT * FROM {}').format(sql.Identifier(owner, name))
                    if name in ('fct_sessions', 'fct_orders', 'fct_order_items', 'session_index'):
                        query += sql.SQL(" WHERE session_start_date >= DATE '2019-10-01' AND session_start_date < DATE '2019-10-04'")
                    cur.execute(sql.SQL('CREATE VIEW {} AS ').format(sql.Identifier(source_schema, name)) + query)
                daily_tables = [sql.Identifier(source_schema, 'silver_d' + day.strftime('%Y%m%d')) for day, _ in DAYS]
                # Preserve the same post-window events of sessions started in the three-day selection.
                query = sql.SQL('CREATE OR REPLACE VIEW {} AS SELECT * FROM {} UNION ALL SELECT * FROM {} '
                                'UNION ALL SELECT * FROM {} UNION ALL SELECT NULL::text,e.event_type,e.product_id,'
                                'e.category_id,e.category_code,e.brand,NULL::text,e.price_at_event,e.user_id,'
                                'NULL::text,NULL::text,NULL::bigint,e.source_event_id,e.event_date,e.event_ts_utc,e.session_key,'
                                "e.data_origin,e.quality_flags FROM {} e WHERE e.event_date >= DATE '2019-10-04' "
                                'AND EXISTS (SELECT 1 FROM {} s WHERE s.session_key=e.session_key)').format(
                    sql.Identifier(source_schema, 'silver_existing'), *daily_tables,
                    sql.Identifier('core', 'fct_events'), sql.Identifier(source_schema, 'fct_sessions'))
                cur.execute(query)
                for day, _ in DAYS:
                    table = 'silver_d' + day.strftime('%Y%m%d')
                    cur.execute(sql.SQL('CREATE INDEX {} ON {} (session_key)').format(
                        sql.Identifier(table + '_session'), sql.Identifier(source_schema, table)))
                    cur.execute(sql.SQL('ANALYZE {}').format(sql.Identifier(source_schema, table)))
        return True

    def compare(self, *, read_connection, candidate_schema, marts):
        """Require current protected rows, captured baseline, and fresh marts to agree."""
        _fresh(candidate_schema, 'mart')
        if len(marts) != len(MARTS) or set(marts) != set(MARTS):
            raise ValueError('demo: unexpected REES46 mart set')
        with read_connection() as conn, conn.cursor() as cur:
            for name in MARTS:
                canonical = []
                for schema in ('marts', candidate_schema):
                    cur.execute(sql.SQL('SELECT to_jsonb(t)::text FROM {} t WHERE session_start_date >= %s '
                                        'AND session_start_date < %s').format(sql.Identifier(schema, name)), (START, END))
                    canonical.append(_canonical(row[0] for row in cur.fetchall()))
                original = _canonical(self._capture['baseline'][name]['rows'])
                if not original or canonical != [original, original]:
                    raise ValueError('demo: REES46 full-row comparison failed')
            self._protected(cur)
        return True

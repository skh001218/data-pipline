"""Bounded ClickHouse read and atomic final publication for the R5 close task."""

from datetime import date
import json
import re
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener

_DAY_MS = 86_400_000
_FINAL_BIT = 1 << 63
_EPOCH = date(1970, 1, 1)
_METRICS = {'events_1m': 60_000, 'revenue_1m': 60_000,
            'active_users_5m': 300_000, 'top_products_5m': 300_000}
_FIELDS = ('metric', 'window_start', 'window_end', 'dimension', 'revision', 'result',
           'status', 'updated_at', 'job_version')
_INSERT = 'INSERT INTO rt.window_revisions (' + ', '.join(_FIELDS) + ') FORMAT JSONEachRow\n'


class CloseStore:
    def __init__(self, endpoint, *, user):
        url = urlsplit(endpoint)
        if (url.scheme != 'http' or url.hostname != '127.0.0.1' or not url.port
                or url.username or url.password or url.path not in ('', '/') or url.query or url.fragment):
            raise ValueError('R5 close store requires an explicit local ClickHouse endpoint')
        if not re.fullmatch('[a-zA-Z_][a-zA-Z0-9_]{0,63}', user):
            raise ValueError('invalid ClickHouse account name')
        self.endpoint = f'http://127.0.0.1:{url.port}/'
        self.user = user
        self._open = build_opener(ProxyHandler({})).open

    def _request(self, sql, **params):
        url = self.endpoint + '?' + urlencode(params)
        req = Request(url, data=sql.encode('utf-8'), headers={'X-ClickHouse-User': self.user})
        with self._open(req, timeout=10) as response:
            content = response.read(16 * 1024 * 1024 + 1)
        if len(content) > 16 * 1024 * 1024:
            raise ValueError('R5 close response exceeds local safety limit')
        return content

    def read_day(self, day):
        lo = day_start_ms(day)
        sql = ('SELECT * FROM rt.window_revisions FINAL WHERE window_start >= {lo:UInt64} '
               'AND window_start < {hi:UInt64} ORDER BY metric, window_start, dimension '
               'SETTINGS max_execution_time=8, max_result_rows=25000, result_overflow_mode=\'throw\' FORMAT JSONEachRow')
        rows = [json.loads(line) for line in self._request(sql, param_lo=lo, param_hi=lo+_DAY_MS).splitlines()]
        for row in rows:
            for field in ('window_start', 'window_end', 'updated_at', 'revision'):
                row[field] = int(row[field])
            row['result'] = json.loads(row['result'])
        return rows

    def publish_day(self, day, rows):
        """Publish one checked candidate. Call under the B5 per-day execution lock."""
        prepared = prepare_final(day, rows)
        current = self.read_day(day)
        existing = [row for row in current if row['status'] == 'final']
        if existing:
            if sorted(existing, key=_key) != prepared or len(current) != len(existing):
                raise ValueError('published date differs; automatic overwrite is forbidden')
            return False
        if not {_key(row) for row in current}.issubset({_key(row) for row in prepared}):
            raise ValueError('final candidate does not cover the current provisional keys')
        if not prepared:
            return False
        # Single local MergeTree partition and one bounded INSERT. Disable streaming
        # async acknowledgement; a retry after an ambiguous response reads back FINAL.
        body = '\n'.join(json.dumps(dict(row, result=json.dumps(row['result'], ensure_ascii=False)),
                                    ensure_ascii=False) for row in prepared)
        if len(body.encode('utf-8')) > 8 * 1024 * 1024:
            raise ValueError('R5 candidate exceeds local single-insert size limit')
        if self._request(_INSERT + body + '\n', async_insert=0, wait_end_of_query=1).strip():
            raise RuntimeError('unexpected ClickHouse insert response')
        if self.read_day(day) != prepared:
            raise RuntimeError('ClickHouse final readback differs from published candidate')
        return True


def day_start_ms(day):
    if type(day) is not date or day < _EPOCH:
        raise ValueError('expected a UTC calendar date at or after the Unix epoch')
    return (day - _EPOCH).days * _DAY_MS


def _key(row):
    return row['metric'], row['window_start'], row['dimension']


def prepare_final(day, rows):
    lo = day_start_ms(day)
    prepared = []
    seen = set()
    for row in rows:
        if len(seen) >= 25_000 or set(row) != set(_FIELDS) or row['status'] != 'final':
            raise ValueError('invalid final candidate rows')
        metric, window, dim = key = _key(row)
        step = _METRICS.get(metric)
        if (not step or type(window) is not int or not lo <= window < lo + _DAY_MS or window % step
                or row['window_end'] != window + step or type(dim) is not str or key in seen):
            raise ValueError('invalid or duplicated final mart key')
        if (type(row['revision']) is not int or not 0 <= row['revision'] < _FINAL_BIT
                or type(row['updated_at']) is not int or not 0 <= row['updated_at'] < _FINAL_BIT
                or type(row['result']) is not dict or not isinstance(row['job_version'], str)
                or not row['job_version']):
            raise ValueError('invalid final revision or payload')
        seen.add(key)
        # Kafka partition offsets are signed long: a final revision must always
        # win over later or replayed provisional rows for the same closed key.
        prepared.append(dict(row, revision=_FINAL_BIT | row['revision']))
    return sorted(prepared, key=_key)

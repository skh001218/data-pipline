"""Independent acceptance oracle for the proposed Retail ranking contract.

This uses disposable synthetic rows, not the production query or publisher.
"""
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
import sqlite3
from zoneinfo import ZoneInfo


def test_retail_rank_oracle_signed_lines_local_month_and_other():
    rows = [
        ('2010-11-30T23:59:59+00:00', 'UK', 9999),
        ('2010-12-01T00:00:00+00:00', 'UK', 1200),
        ('2010-12-02T14:00:00+00:00', 'FR', 1000),
        ('2010-12-20T14:00:00+00:00', 'FR', -100),
        ('2010-12-31T23:59:59+00:00', 'UK', -300),
        ('2010-12-31T23:59:59+00:00', 'DE', 250),
        ('2011-01-01T00:00:00+00:00', 'US', 8000),
    ]
    python_values = defaultdict(Decimal)
    london = ZoneInfo('Europe/London')
    for at, country, cents in rows:
        local = datetime.fromisoformat(at).astimezone(london)
        if (local.year, local.month) == (2010, 12):
            python_values[country] += Decimal(cents) / 100
    independently_ranked = sorted(python_values.items(), key=lambda item: (-item[1], item[0]))
    with sqlite3.connect(':memory:') as db:
        # Integer minor units avoid introducing FLOAT rounding into the oracle.
        db.execute('CREATE TABLE lines(at TEXT, country TEXT, cents INTEGER)')
        db.executemany('INSERT INTO lines VALUES (?, ?, ?)', rows)
        assert datetime.fromisoformat(rows[1][0]).astimezone(london).utcoffset() == timedelta(0)
        direct = db.execute('SELECT country, sum(cents) FROM lines WHERE at >= ? AND at < ? '
                            'GROUP BY country ORDER BY sum(cents) DESC, country ASC',
                            ('2010-12-01T00:00:00+00:00', '2011-01-01T00:00:00+00:00')).fetchall()
    assert [(name, Decimal(cents) / 100) for name, cents in direct] == independently_ranked
    assert independently_ranked[:2] == [('FR', Decimal('9')), ('UK', Decimal('9'))]
    assert sum(x for _, x in independently_ranked[2:]) == Decimal('2.50')

"""Run the original synthetic rank query and its generated result check in SQLite."""
from contextlib import closing
import sqlite3

from generalization.cli import _load
from generalization.source_v2.object_rank import generate_object_rank
from test_elp_mart_plan_rank_generation import SYNTHETIC


def test_rank_check_reports_gap_and_limit_independently():
    model = generate_object_rank(_load(SYNTHETIC), 'top_objects')
    assert model.params == (2,)
    with closing(sqlite3.connect(':memory:')) as db:
        # Materialize the original generated query's rows, not a replacement ranking.
        db.execute('create temp table synthetic_rank_events (event_id text primary key, object_id text not null)')
        db.executemany('insert into temp.synthetic_rank_events values (?, ?)',
                       [('1', 'b'), ('2', 'a'), ('3', 'c'), ('4', 'c')])
        rows = db.execute(model.sql, model.params).fetchall()
        assert rows == [('c', 2, 1), ('a', 1, 2)]
        # A non-binary column default makes accidental collation inheritance detectable.
        db.execute('create temp table synthetic_rank_results '
                   '(object_id text collate nocase, event_count integer, object_rank)')

        def check(case, result_rows, expected):
            # Feed the generated check the same N binding as the ranking SQL.
            db.execute('delete from temp.synthetic_rank_results')
            db.executemany('insert into temp.synthetic_rank_results values (?, ?, ?)', result_rows)
            actual = db.execute(model.rank_check_sql, model.params).fetchall()
            assert actual == expected
            print(f'{case}: ids={[row[0] for row in result_rows]}, '
                  f'ranks={[row[2] for row in result_rows]}, violations={actual}')

        check('normal', rows, [])
        # Change only the second product ID, keeping rank and event count intact.
        check('duplicate_object_only', [rows[0], (rows[0][0], *rows[1][1:])], [('rank_duplicate_object_id',)])
        check('distinct_binary_keys', [rows[0], (rows[0][0].upper(), *rows[1][1:])], [])
        check('fewer_than_n', rows[:1], [])
        check('empty', [], [])
        check('gap_within_n', [rows[0], (*rows[1][:2], 3)], [('rank_not_contiguous',)])
        check('duplicate_within_n', [rows[0], (*rows[1][:2], 1)], [('rank_not_contiguous',)])
        check('continuous_above_n', [*rows, ('b', 1, 3)], [('rank_limit_exceeded',)])
